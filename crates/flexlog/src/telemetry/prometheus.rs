use anyhow::{Context, Result};
use tracing::{info, warn};
use reqwest::Client;

pub async fn query_prometheus(query: &str) -> Result<String> {
    info!("Agentic Verification executing PromQL query against GMP: {}", query);
    
    // Authenticate with Google Cloud using default credentials
    let auth = gcp_auth::provider().await.context("Failed to init GCP auth")?;
    let token = auth
        .token(&["https://www.googleapis.com/auth/cloud-platform"])
        .await
        .context("Failed to get GCP token")?;

    let project_id = std::env::var("GEMINI_PROJECT_ID")
        .unwrap_or_else(|_| "".to_string());

    let url = format!(
        "https://monitoring.googleapis.com/v1/projects/{}/location/global/prometheus/api/v1/query",
        project_id
    );

    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?;

    let resp = client
        .get(&url)
        .header("Authorization", format!("Bearer {}", token.as_str()))
        .query(&[("query", query)])
        .send()
        .await?;

    let status = resp.status();
    let text = resp.text().await?;

    if !status.is_success() {
        warn!("Prometheus GMP query failed with status {}: {}", status, text);
        anyhow::bail!("Prometheus GMP API error {}: {}", status, text);
    }

    Ok(text)
}
