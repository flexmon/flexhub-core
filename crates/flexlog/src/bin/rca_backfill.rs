use anyhow::Result;
use clap::Parser;
use flexlog::config::FlexLogConfig;
use flexlog::rca::daemon::run_rca_backfill;
use std::fs;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: String,
    
    #[arg(long)]
    start: String,
    
    #[arg(long)]
    end: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let config_content = fs::read_to_string(&args.config)?;
    let config: FlexLogConfig = serde_json::from_str(&config_content)?;


    let start_ts = chrono::DateTime::parse_from_rfc3339(&args.start)
        .expect("Invalid start date, use RFC3339 (e.g. 2026-04-12T18:55:00Z)")
        .timestamp();
        
    let end_ts = chrono::DateTime::parse_from_rfc3339(&args.end)
        .expect("Invalid end date, use RFC3339")
        .timestamp();

    // Align to 60s
    let start_epoch = start_ts / 60 * 60;
    let end_epoch = end_ts / 60 * 60;

    run_rca_backfill(config, start_epoch, end_epoch).await;

    Ok(())
}
