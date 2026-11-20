//! FlexLog Agent — AI-native log collection agent.
//!
//! Thin entrypoint: all logic lives in [`flexlog::agent::run_agent`]. Deployment
//! overlays that need extra startup wiring (e.g. registering a topology-hydrator
//! factory) can provide their own binary that calls `run_agent` after wiring.

#[tokio::main]
async fn main() {
    flexlog::agent::run_agent().await;
}
