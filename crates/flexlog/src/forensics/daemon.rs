//! Network Forensics Agent Daemon Loop
//!
//! Asynchronously polls GCS for regional incident manifests (`incidents-w{epoch}.json`),
//! filters for infrastructure/network tier incidents (OSI L1–L4), and runs the
//! SRE ReAct Investigator subprocess to diagnose causal chains.

use anyhow::Result;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::ObjectStore;
use object_store::path::Path as ObjPath;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::watch;
use tokio::time::{sleep, Duration};
use tracing::{error, info};

#[derive(Debug, Serialize, Deserialize)]
struct ForensicsCheckpoint {
    pub last_processed_epoch: i64,
}

#[derive(Debug, Deserialize)]
struct IncidentManifestEntry {
    pub incident_id: String,
    pub timestamp_ns: i64,
    pub spark_host: String,
    pub spark_error: String,
    pub severity: i32,
    pub osi_layers_implicated: Vec<i32>,
    pub affected_tier: String,
}

pub async fn run_forensics_mode(config: crate::config::RcaConfig, mut shutdown: watch::Receiver<bool>) {
    let zone_id = config.zone_id.clone()
        .or_else(|| std::env::var("ZONE_ID").ok())
        .unwrap_or_else(|| config.pipeline.clone());

    info!("{}", "=".repeat(60));
    info!("Network Forensics Agent — Autonomous SRE Investigator (Rust)");
    info!("  Bucket:     gs://{}/{}", config.gcs_bucket, config.gcs_prefix);
    info!("  Pipeline:   {}", config.pipeline);
    info!("  Zone ID:    {}", zone_id);
    info!("  Poll every: {}s", config.poll_interval_secs.max(10));
    info!("{}", "=".repeat(60));

    // Initialize GCS client
    let store: Arc<dyn ObjectStore> = match GoogleCloudStorageBuilder::new()
        .with_bucket_name(&config.gcs_bucket)
        .build()
    {
        Ok(s) => Arc::new(s),
        Err(e) => {
            error!("Failed to initialize object_store for GCS: {}", e);
            std::process::exit(1);
        }
    };

    let incidents_prefix = format!("{}/incidents", config.gcs_prefix);
    let checkpoint_path = ObjPath::from(format!("{}/forensics-checkpoint.json", config.gcs_prefix));

    // Load checkpoint
    let mut last_epoch = load_checkpoint(store.as_ref(), &checkpoint_path).await.unwrap_or(0);
    info!("Starting SRE Forensics Agent from checkpoint epoch: {}", last_epoch);

    let poll_interval = Duration::from_secs(config.poll_interval_secs.max(10));

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!("Forensics Agent received shutdown signal.");
                    break;
                }
            }
            _ = sleep(poll_interval) => {}
        }

        // List manifest files from GCS
        let prefix_path = ObjPath::from(incidents_prefix.clone());
        let list = store.list(Some(&prefix_path));
        use futures::TryStreamExt;
        let objects = list.try_collect::<Vec<_>>().await.unwrap_or_default();

        let mut available_epochs = Vec::new();
        for meta in objects {
            let location = meta.location.as_ref();
            if let Some(filename) = location.split('/').last() {
                if filename.starts_with("incidents-w") && filename.ends_with(".json") {
                    // Extract epoch timestamp: incidents-w1775690760.json
                    let ts_part = &filename["incidents-w".len()..filename.len() - ".json".len()];
                    if let Ok(epoch_ts) = ts_part.parse::<i64>() {
                        if epoch_ts > last_epoch {
                            available_epochs.push(epoch_ts);
                        }
                    }
                }
            }
        }

        // Process new epochs sequentially
        available_epochs.sort();
        for epoch_ts in available_epochs {
            info!("SRE Forensics Agent: Processing manifest epoch {}", epoch_ts);

            let manifest_key = ObjPath::from(format!("{}/incidents/incidents-w{}.json", config.gcs_prefix, epoch_ts));
            let manifest_data = match store.get(&manifest_key).await {
                Ok(res) => match res.bytes().await {
                    Ok(b) => b,
                    Err(e) => {
                        error!("Failed to read manifest bytes at epoch {}: {}", epoch_ts, e);
                        continue;
                    }
                },
                Err(e) => {
                    error!("Failed to fetch manifest at epoch {}: {}", epoch_ts, e);
                    continue;
                }
            };

            let manifest: Vec<IncidentManifestEntry> = match serde_json::from_slice(&manifest_data) {
                Ok(m) => m,
                Err(e) => {
                    error!("Failed to parse incident manifest at epoch {}: {}", epoch_ts, e);
                    continue;
                }
            };

            for incident in manifest {
                // Filter for network / infra tier (OSI Layer 1-4)
                let is_infra_incident = incident.osi_layers_implicated.iter().any(|&l| l >= 1 && l <= 4);

                if !is_infra_incident {
                    info!(
                        "Skipping Layer 5-7 incident {} (Host: {}, Error: {}) — handled by standard log correlation.",
                        incident.incident_id, incident.spark_host, incident.spark_error
                    );
                    continue;
                }

                info!(
                    "🔍 SRE Investigator: Triggering Network Forensics loop for incident {} (Host: {}, Severity: {}, Layers: {:?})",
                    incident.incident_id, incident.spark_host, incident.severity, incident.osi_layers_implicated
                );

                // Invoke Python forensics investigator subprocess
                let bucket_arg = config.gcs_bucket.clone();
                let prefix_arg = config.gcs_prefix.clone();
                let incident_id = incident.incident_id.clone();
                let spark_host = incident.spark_host.clone();
                let spark_error = incident.spark_error.clone();

                tokio::spawn(async move {
                    let mut cmd = std::process::Command::new("python3");
                    cmd.arg("scripts/forensics_investigator.py")
                        .arg("--incident-id").arg(&incident_id)
                        .arg("--spark-host").arg(&spark_host)
                        .arg("--spark-error").arg(&spark_error)
                        .arg("--epoch").arg(epoch_ts.to_string())
                        .arg("--bucket").arg(&bucket_arg)
                        .arg("--prefix").arg(&prefix_arg);

                    info!("Spawning Forensics Subprocess: {:?}", cmd);
                    match cmd.output() {
                        Ok(output) => {
                            if output.status.success() {
                                info!("Forensics analysis succeeded for incident {}:\n{}", incident_id, String::from_utf8_lossy(&output.stdout));
                            } else {
                                error!(
                                    "Forensics subprocess failed for incident {} (status {}):\n{}",
                                    incident_id, output.status, String::from_utf8_lossy(&output.stderr)
                                );
                            }
                        }
                        Err(e) => {
                            error!("Failed to launch forensics subprocess for incident {}: {}", incident_id, e);
                        }
                    }
                });
            }

            // Save checkpoint progress
            last_epoch = epoch_ts;
            if let Err(e) = save_checkpoint(store.as_ref(), &checkpoint_path, last_epoch).await {
                error!("Failed to save forensics checkpoint progress: {}", e);
            } else {
                info!("Forensics checkpoint epoch successfully updated: {}", last_epoch);
            }
        }
    }
}

async fn load_checkpoint(store: &dyn ObjectStore, path: &ObjPath) -> Option<i64> {
    match store.get(path).await {
        Ok(res) => match res.bytes().await {
            Ok(bytes) => {
                let cp: Result<ForensicsCheckpoint, _> = serde_json::from_slice(&bytes);
                cp.ok().map(|c| c.last_processed_epoch)
            }
            Err(_) => None,
        },
        Err(_) => None,
    }
}

async fn save_checkpoint(store: &dyn ObjectStore, path: &ObjPath, epoch_ts: i64) -> Result<()> {
    let cp = ForensicsCheckpoint { last_processed_epoch: epoch_ts };
    let bytes = bytes::Bytes::from(serde_json::to_vec(&cp).unwrap());
    store.put(path, bytes.into()).await?;
    Ok(())
}
