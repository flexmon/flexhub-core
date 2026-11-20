//! Synthetic statpush.mmlb data generator.
//!
//! Generates realistic test data matching the statpush.mmlb Kafka topic format:
//! - 10-second frequency per UT MAC address
//! - 5 RL queues + 5 FL queues per MAC
//! - Cumulative byte/packet counters that increase monotonically
//! - Consistent msid (MAC) and sdfId across epochs
//!
//! Usage:
//!   cargo run --bin gen-statpush -- --macs 10 --epochs 60 --output testdata/statpush
//!
//! This produces one JSON file per epoch (simulating Kafka messages arriving
//! in 10-second batches), ready to be fed into the FlexStream pipeline test harness.

use chrono::{TimeZone, Utc};
use rand::Rng;
use serde_json::{json, Value};
use std::io::Write;
use std::path::PathBuf;

/// A simulated user terminal (UT).
struct SimulatedUT {
    /// MAC address (msid)
    msid: String,
    /// Metadata fields (constant per UT)
    an_id: u32,
    beam_id: u32,
    satellite_id: u32,
    satellite: String,
    realm: String,
    smac_name: String,
    terminal_type: String,
    waveform: String,
    vno_id: String,
    /// RL queue counters (cumulative, 5 queues)
    rl_counters: Vec<QueueCounters>,
    /// FL queue counters (cumulative, 5 queues)
    fl_counters: Vec<QueueCounters>,
}

/// Cumulative counters for a single queue.
#[derive(Clone)]
struct QueueCounters {
    sdf_id: u32,
    cid: u32,
    sf_id: u32,
    raw_packets: u64,
    raw_bytes: u64,
    tx_packets: u64,
    tx_bytes: u64,
    rx_pdus: u64,
    drop_pdu_frags: u64,
    unfragmented_sdus: u64,
    sdu_fragments: u64,
    acc_bytes: u64,
    acc_pkts: u64,
    // RL-only latency counters
    total_latency_ms: u64,
    packets_upto_100ms: u64,
    packets_upto_200ms: u64,
    packets_upto_500ms: u64,
    packets_upto_1000ms: u64,
    packets_upto_2000ms: u64,
    packets_upto_5000ms: u64,
    packets_over_5000ms: u64,
}

impl QueueCounters {
    fn new(sdf_id: u32, cid: u32, sf_id: u32) -> Self {
        Self {
            sdf_id,
            cid,
            sf_id,
            raw_packets: 0,
            raw_bytes: 0,
            tx_packets: 0,
            tx_bytes: 0,
            rx_pdus: 0,
            drop_pdu_frags: 0,
            unfragmented_sdus: 0,
            sdu_fragments: 0,
            acc_bytes: 0,
            acc_pkts: 0,
            total_latency_ms: 0,
            packets_upto_100ms: 0,
            packets_upto_200ms: 0,
            packets_upto_500ms: 0,
            packets_upto_1000ms: 0,
            packets_upto_2000ms: 0,
            packets_upto_5000ms: 0,
            packets_over_5000ms: 0,
        }
    }

    /// Advance counters by random increments (simulating 10 seconds of traffic).
    fn tick(&mut self, rng: &mut impl Rng, is_rl: bool) {
        // Packet counts: 50-500 packets per 10s per queue
        let pkt_delta = rng.gen_range(50..500);
        // Byte counts: ~1000 bytes per packet average
        let byte_delta = pkt_delta * rng.gen_range(800..1500);

        self.raw_packets += pkt_delta;
        self.raw_bytes += byte_delta;
        self.tx_packets += pkt_delta - rng.gen_range(0..5); // slight drops
        self.tx_bytes += byte_delta - rng.gen_range(0..1000);
        self.rx_pdus += pkt_delta;
        self.drop_pdu_frags += rng.gen_range(0..3);
        self.unfragmented_sdus += pkt_delta / 2;
        self.sdu_fragments += pkt_delta / 2;
        self.acc_bytes += byte_delta;
        self.acc_pkts += pkt_delta;

        // RL queues also have latency stats
        if is_rl {
            let latency_pkts = pkt_delta;
            self.total_latency_ms += latency_pkts * rng.gen_range(10..200);
            // Distribute packets across latency buckets
            let p100 = latency_pkts * 70 / 100; // 70% under 100ms
            let p200 = latency_pkts * 15 / 100; // 15% 100-200ms
            let p500 = latency_pkts * 8 / 100;  // 8% 200-500ms
            let p1000 = latency_pkts * 4 / 100; // 4% 500-1000ms
            let p2000 = latency_pkts * 2 / 100; // 2% 1-2s
            let p5000 = latency_pkts * 1 / 100;  // ~1% 2-5s
            let pover = latency_pkts.saturating_sub(p100 + p200 + p500 + p1000 + p2000 + p5000);
            self.packets_upto_100ms += p100;
            self.packets_upto_200ms += p200;
            self.packets_upto_500ms += p500;
            self.packets_upto_1000ms += p1000;
            self.packets_upto_2000ms += p2000;
            self.packets_upto_5000ms += p5000;
            self.packets_over_5000ms += pover;
        }
    }

    /// Serialize as an rlQs entry (includes latencyStats).
    fn to_rl_json(&self) -> Value {
        json!({
            "cid": self.cid,
            "cidType": 1,
            "schedType": 0,
            "maxRate": 50000.0,
            "isAccounted": true,
            "sdfId": self.sdf_id,
            "rxPdus": self.rx_pdus,
            "rawPackets": self.raw_packets,
            "rawBytes": self.raw_bytes,
            "txPackets": self.tx_packets,
            "txBytes": self.tx_bytes,
            "dropPduFrags": self.drop_pdu_frags,
            "unfragmented_sdus": self.unfragmented_sdus,
            "sduFragments": self.sdu_fragments,
            "accBytes": self.acc_bytes,
            "accPkts": self.acc_pkts,
            "sfId": self.sf_id,
            "latencyStats": {
                "totalLatencyMs": self.total_latency_ms,
                "packetsUpTo100ms": self.packets_upto_100ms,
                "packetsUpTo200ms": self.packets_upto_200ms,
                "packetsUpTo500ms": self.packets_upto_500ms,
                "packetsUpTo1000ms": self.packets_upto_1000ms,
                "packetsUpTo2000ms": self.packets_upto_2000ms,
                "packetsUpTo5000ms": self.packets_upto_5000ms,
                "packetsOver5000ms": self.packets_over_5000ms,
            },
            "isHotspotFlow": false
        })
    }

    /// Serialize as an flQs entry (no latencyStats).
    fn to_fl_json(&self) -> Value {
        json!({
            "cid": self.cid,
            "cidType": 2,
            "schedType": 0,
            "maxRate": 100000.0,
            "isAccounted": true,
            "sdfId": self.sdf_id,
            "rxPdus": self.rx_pdus,
            "rawPackets": self.raw_packets,
            "rawBytes": self.raw_bytes,
            "rxPackets": self.tx_packets,
            "rxBytes": self.tx_bytes,
            "dropPduFrags": self.drop_pdu_frags,
            "unfragmented_sdus": self.unfragmented_sdus,
            "sduFragments": self.sdu_fragments,
            "accBytes": self.acc_bytes,
            "accPkts": self.acc_pkts,
            "sfId": self.sf_id,
            "isHotspotFlow": false
        })
    }
}

fn generate_mac(rng: &mut impl Rng) -> String {
    format!(
        "{:02X}:{:02X}:{:02X}:{:02X}:{:02X}:{:02X}",
        rng.gen_range(0x00..0xFF),
        rng.gen_range(0x00..0xFF),
        rng.gen_range(0x00..0xFF),
        rng.gen_range(0x00..0xFF),
        rng.gen_range(0x00..0xFF),
        rng.gen_range(0x00..0xFF),
    )
}

fn generate_smac_name(rng: &mut impl Rng) -> String {
    let regions = ["us-west", "us-east", "eu-west", "apac"];
    let region = regions[rng.gen_range(0..regions.len())];
    format!("smac-{}-{:03}", region, rng.gen_range(1..50))
}

fn generate_realm(rng: &mut impl Rng) -> String {
    let realms = [
        "exede.net",
        "residentialgw.exede.net",
        "example.com",
        "business.example.com",
    ];
    realms[rng.gen_range(0..realms.len())].to_string()
}

fn generate_terminal_type(rng: &mut impl Rng) -> String {
    let types = ["UT_CARRIER_RES", "UT_CARRIER_BUS", "UT_AERO", "UT_MARITIME"];
    types[rng.gen_range(0..types.len())].to_string()
}

fn generate_waveform(rng: &mut impl Rng) -> String {
    let wfs = ["DVB-S2", "DVB-S2X", "DOCSIS"];
    wfs[rng.gen_range(0..wfs.len())].to_string()
}

fn generate_satellite(rng: &mut impl Rng) -> (String, u32) {
    let sats = [
        ("VS-1", 101),
        ("VS-2", 102),
        ("VS-3", 103),
        ("WB-1", 201),
        ("WB-2", 202),
    ];
    let (name, id) = sats[rng.gen_range(0..sats.len())];
    (name.to_string(), id)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();

    // Parse CLI args
    let num_macs = parse_arg(&args, "--macs", 10);
    let num_epochs = parse_arg(&args, "--epochs", 60);
    let output_dir = parse_str_arg(&args, "--output", "testdata/statpush");

    // Epoch interval
    let epoch_interval_secs = 10;
    // Start time: 2026-03-10 12:00:00 UTC
    let start_ts = Utc.with_ymd_and_hms(2026, 3, 10, 12, 0, 0).unwrap();

    println!("╔═══════════════════════════════════════════════════════╗");
    println!("║     FlexStream Synthetic statpush.mmlb Generator     ║");
    println!("╠═══════════════════════════════════════════════════════╣");
    println!("║  MACs:       {:>6}                                  ║", num_macs);
    println!("║  Epochs:     {:>6}  ({} seconds)                  ║", num_epochs, num_epochs * epoch_interval_secs);
    println!("║  Interval:   {:>4}s                                   ║", epoch_interval_secs);
    println!("║  RL queues:  5 per MAC                                ║");
    println!("║  FL queues:  5 per MAC                                ║");
    println!(
        "║  Messages:   {:>6}  ({} MACs × {} epochs)           ║",
        num_macs * num_epochs,
        num_macs,
        num_epochs
    );
    println!(
        "║  Output:     {}",
        format!("{}/                                     ║", output_dir)
    );
    println!("╚═══════════════════════════════════════════════════════╝");
    println!();

    let mut rng = rand::thread_rng();

    // Create output directory
    let out_path = PathBuf::from(&output_dir);
    std::fs::create_dir_all(&out_path).expect("Failed to create output directory");

    // ─── Initialize UTs ───
    let mut uts: Vec<SimulatedUT> = (0..num_macs)
        .map(|_| {
            let (sat_name, sat_id) = generate_satellite(&mut rng);
            SimulatedUT {
                msid: generate_mac(&mut rng),
                an_id: rng.gen_range(1000..9999),
                beam_id: rng.gen_range(1..200),
                satellite_id: sat_id,
                satellite: sat_name,
                realm: generate_realm(&mut rng),
                smac_name: generate_smac_name(&mut rng),
                terminal_type: generate_terminal_type(&mut rng),
                waveform: generate_waveform(&mut rng),
                vno_id: format!("VNO-{}", rng.gen_range(1..20)),
                // 5 RL queues with sdfId 1-5
                rl_counters: (1..=5)
                    .map(|i| QueueCounters::new(i, 100 + i, 200 + i))
                    .collect(),
                // 5 FL queues with sdfId 1-5
                fl_counters: (1..=5)
                    .map(|i| QueueCounters::new(i, 100 + i, 200 + i))
                    .collect(),
            }
        })
        .collect();

    // Give each UT some initial counter values so deltas are non-zero from epoch 0
    for ut in &mut uts {
        for q in &mut ut.rl_counters {
            q.raw_packets = rng.gen_range(10000..100000);
            q.raw_bytes = q.raw_packets * rng.gen_range(800..1500);
            q.tx_packets = q.raw_packets - rng.gen_range(0..100);
            q.tx_bytes = q.raw_bytes - rng.gen_range(0..10000);
            q.rx_pdus = q.raw_packets;
            q.acc_bytes = q.raw_bytes;
            q.acc_pkts = q.raw_packets;
            q.total_latency_ms = q.raw_packets * rng.gen_range(10..100);
            q.packets_upto_100ms = q.raw_packets * 70 / 100;
            q.packets_upto_200ms = q.raw_packets * 15 / 100;
            q.packets_upto_500ms = q.raw_packets * 8 / 100;
        }
        for q in &mut ut.fl_counters {
            q.raw_packets = rng.gen_range(10000..100000);
            q.raw_bytes = q.raw_packets * rng.gen_range(800..1500);
            q.tx_packets = q.raw_packets - rng.gen_range(0..100);
            q.tx_bytes = q.raw_bytes - rng.gen_range(0..10000);
            q.rx_pdus = q.raw_packets;
            q.acc_bytes = q.raw_bytes;
            q.acc_pkts = q.raw_packets;
        }
    }

    // ─── Generate Epochs ───
    let mut total_messages = 0u64;
    let mut total_bytes = 0u64;

    for epoch in 0..num_epochs {
        let epoch_ts = start_ts + chrono::Duration::seconds((epoch * epoch_interval_secs) as i64);
        let epoch_unix = epoch_ts.timestamp();

        // Collect all messages for this epoch
        let mut epoch_messages: Vec<Value> = Vec::with_capacity(num_macs);

        for ut in &mut uts {
            // Advance all counters
            for q in &mut ut.rl_counters {
                q.tick(&mut rng, true);
            }
            for q in &mut ut.fl_counters {
                q.tick(&mut rng, false);
            }

            // Build the statpush message
            let rl_qs: Vec<Value> = ut.rl_counters.iter().map(|q| q.to_rl_json()).collect();
            let fl_qs: Vec<Value> = ut.fl_counters.iter().map(|q| q.to_fl_json()).collect();

            let data_blob = json!({
                "stats": {
                    "rlQs": rl_qs,
                    "flQs": fl_qs
                }
            });

            let message = json!({
                "msid": ut.msid,
                "statpushVersion": 3,
                "protocolVersion": "2.1",
                "timestamp": epoch_unix,
                "metadata": {
                    "an_id": ut.an_id.to_string(),
                    "beam_id": ut.beam_id.to_string(),
                    "bsid": format!("BS-{}", ut.beam_id),
                    "carrierd_id": "1",
                    "macd_id": "1",
                    "realm": ut.realm,
                    "satellite": ut.satellite,
                    "satellite_id": ut.satellite_id.to_string(),
                    "smac_fqdn": format!("{}.example.com", ut.smac_name),
                    "smac_name": ut.smac_name,
                    "terminal_type": ut.terminal_type,
                    "vasn": "VASN-001",
                    "vno_id": ut.vno_id,
                    "vwa_cluster_name": "cluster-01",
                    "vwa_node_name": "node-01",
                    "waveform": ut.waveform,
                },
                "data": serde_json::to_string(&data_blob).unwrap(),
            });

            epoch_messages.push(message);
            total_messages += 1;
        }

        // Write epoch file
        let filename = format!("epoch-{:06}-{}.json", epoch, epoch_unix);
        let filepath = out_path.join(&filename);
        let json_bytes = serde_json::to_vec_pretty(&epoch_messages).unwrap();
        total_bytes += json_bytes.len() as u64;
        std::fs::write(&filepath, &json_bytes).expect("Failed to write epoch file");

        if epoch % 10 == 0 || epoch == num_epochs - 1 {
            println!(
                "  epoch {:>4}/{} │ ts={} │ {} messages │ {} bytes",
                epoch + 1,
                num_epochs,
                epoch_ts.format("%H:%M:%S"),
                epoch_messages.len(),
                json_bytes.len(),
            );
        }
    }

    // ─── Summary ───
    println!();
    println!("✅ Generation complete!");
    println!("   Total messages: {}", total_messages);
    println!("   Total bytes:    {} ({:.1} MB)", total_bytes, total_bytes as f64 / 1_048_576.0);
    println!("   Output dir:     {}/", output_dir);
    println!();

    // Also write a summary file
    let summary = json!({
        "generator": "gen-statpush",
        "num_macs": num_macs,
        "num_epochs": num_epochs,
        "epoch_interval_secs": epoch_interval_secs,
        "rl_queues_per_mac": 5,
        "fl_queues_per_mac": 5,
        "start_ts": start_ts.to_rfc3339(),
        "end_ts": (start_ts + chrono::Duration::seconds((num_epochs * epoch_interval_secs) as i64)).to_rfc3339(),
        "total_messages": total_messages,
        "total_bytes": total_bytes,
        "macs": uts.iter().map(|ut| &ut.msid).collect::<Vec<_>>(),
    });
    let summary_path = out_path.join("_summary.json");
    std::fs::write(summary_path, serde_json::to_string_pretty(&summary).unwrap()).unwrap();

    // Also write a single "all-messages.jsonl" for easy pipeline testing
    let jsonl_path = out_path.join("all-messages.jsonl");
    let mut jsonl_file = std::fs::File::create(&jsonl_path).unwrap();
    println!("   Writing all-messages.jsonl for pipeline testing...");

    // Re-run generation for JSONL (one message per line, all epochs interleaved)
    // Reset counters by re-reading epoch files
    for epoch in 0..num_epochs {
        let epoch_ts = start_ts + chrono::Duration::seconds((epoch * epoch_interval_secs) as i64);
        let epoch_unix = epoch_ts.timestamp();
        let filename = format!("epoch-{:06}-{}.json", epoch, epoch_unix);
        let filepath = out_path.join(&filename);
        let content = std::fs::read_to_string(&filepath).unwrap();
        let messages: Vec<Value> = serde_json::from_str(&content).unwrap();
        for msg in messages {
            let line = serde_json::to_string(&msg).unwrap();
            writeln!(jsonl_file, "{}", line).unwrap();
        }
    }

    println!("   Written: {}", jsonl_path.display());
    println!();
    println!("🚀 Ready for FlexStream pipeline testing:");
    println!("   cargo run --bin gen-statpush -- --macs 10 --epochs 60");
    println!("   cargo test --test pipeline_test");
}

fn parse_arg(args: &[String], flag: &str, default: usize) -> usize {
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn parse_str_arg<'a>(args: &'a [String], flag: &str, default: &'a str) -> &'a str {
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .map(|v| v.as_str())
        .unwrap_or(default)
}
