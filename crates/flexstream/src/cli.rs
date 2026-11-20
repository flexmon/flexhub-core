//! FlexStream CLI entrypoint, exposed as a library function.
//!
//! The open-core `flexstream` binary (`main.rs`) is a thin wrapper around
//! [`run`]. Overlay/plugin binaries call [`run`] too, after registering any
//! custom stages via [`crate::engine::stage::register_stage_factory`], so their
//! stage `type:` values are recognized when the pipeline config is parsed:
//!
//! ```ignore
//! #[tokio::main(flavor = "multi_thread")]
//! async fn main() -> anyhow::Result<()> {
//!     my_overlay::register_stages();   // register_stage_factory(...) calls
//!     flexstream::cli::run().await
//! }
//! ```

use crate::{config, engine};

use clap::Parser;
use tracing::{error, info};

/// FlexStream CLI
#[derive(Parser, Debug)]
#[command(name = "flexstream", version, about = "Kafka → *Flex streaming engine")]
pub struct Cli {
    /// Path to pipeline YAML config
    #[arg(short, long)]
    pub config: String,

    /// Dry-run: validate config and print compiled transform plan without connecting
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,

    /// Override auth/bootstrap environment
    #[arg(long)]
    pub env: Option<String>,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long, default_value = "info")]
    pub log_level: String,
}

/// Parse CLI args, initialize logging, load the pipeline config, and run the
/// engine to completion.
///
/// Custom stages must be registered *before* calling this — the pipeline config
/// is parsed inside, and unknown `type:` values that are not registered fall
/// through to the builtin stage set and fail with "unknown variant".
pub async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();
    run_with(cli).await
}

/// Same as [`run`] but with an already-parsed [`Cli`] — useful when the caller
/// wants to construct or override arguments programmatically.
pub async fn run_with(cli: Cli) -> anyhow::Result<()> {
    // Non-blocking writer — offloads log I/O to a background thread.
    // The _guard must be held for the lifetime of the program to ensure
    // all buffered logs are flushed on shutdown.
    let (non_blocking, _guard) = tracing_appender::non_blocking(std::io::stderr());

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&cli.log_level)),
        )
        .with_writer(non_blocking)
        .with_ansi(false)
        .init();

    // The compiled-in number is the ENGINE version — this workspace's. A
    // downstream distribution that packages this crate has its own release
    // numbering, which the compiler never sees (the merged build workspace
    // roots here), so the image build passes it in through the environment.
    // Log both when there are two; a packaged build's image tag names the
    // product version, and nothing else would tell you the engine version.
    match std::env::var("FLEXHUB_PRODUCT_VERSION") {
        Ok(p) if !p.trim().is_empty() => {
            info!("FlexStream v{} (product {})", env!("CARGO_PKG_VERSION"), p)
        }
        _ => info!("FlexStream v{}", env!("CARGO_PKG_VERSION")),
    }

    // Load pipeline config — supports local path or gs:// URI
    let config_yaml = if cli.config.starts_with("gs://") {
        info!(uri = %cli.config, "Fetching pipeline config from GCS");
        fetch_gcs_config(&cli.config).await?
    } else {
        std::fs::read_to_string(&cli.config)?
    };
    let pipeline_config: config::pipeline::PipelineConfig = serde_yaml::from_str(&config_yaml)?;
    pipeline_config.validate()?;
    info!(pipeline = %pipeline_config.name, version = pipeline_config.version, "Loaded pipeline config");

    if cli.dry_run {
        info!("=== DRY RUN — Compiled Transform Plan ===");
        config::pipeline::print_transform_plan(&pipeline_config);
        info!("=== Config valid. Exiting dry-run. ===");
        return Ok(());
    }

    // Resolve auth credentials
    let auth_config = pipeline_config.auth.resolve_credentials().await?;
    info!(username = %auth_config.username, "Credentials resolved");

    // Build and run the pipeline engine
    match engine::pipeline::run(pipeline_config, auth_config).await {
        Ok(()) => {
            info!("Pipeline shutdown cleanly");
            Ok(())
        }
        Err(e) => {
            error!(error = %e, "Pipeline failed");
            Err(e)
        }
    }
}

/// Fetch a pipeline YAML config from GCS using Application Default Credentials.
async fn fetch_gcs_config(gs_uri: &str) -> anyhow::Result<String> {
    // Parse gs://bucket/path/to/file.yaml
    let stripped = gs_uri.strip_prefix("gs://").unwrap();
    let (bucket, object) = stripped
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("Invalid GCS URI: {}", gs_uri))?;

    // Get GCP access token via ADC
    let auth = gcp_auth::provider()
        .await
        .map_err(|e| anyhow::anyhow!("GCP auth failed: {}", e))?;
    let token = auth
        .token(&["https://www.googleapis.com/auth/devstorage.read_only"])
        .await
        .map_err(|e| anyhow::anyhow!("Failed to get GCS token: {}", e))?;

    // Fetch from GCS JSON API
    let encoded_object = object.replace('/', "%2F");
    let url = format!(
        "https://storage.googleapis.com/storage/v1/b/{}/o/{}?alt=media",
        bucket, encoded_object,
    );

    let client = reqwest::Client::new();
    let resp = client.get(&url).bearer_auth(token.as_str()).send().await?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("GCS fetch failed ({status}): {body}");
    }

    let yaml = resp.text().await?;
    info!(uri = %gs_uri, bytes = yaml.len(), "Downloaded pipeline config from GCS");
    Ok(yaml)
}
