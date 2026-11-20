//! RCA Agent — Autonomous Root Cause Analysis engine.
//!
//! Polls GCS for FlexLog SHD3 shards, detects semantic anomalies,
//! computes in-process vector similarity, and dispatches incidents.
//!
//! This is the Rust port of `rca-agent/app/autonomous_rca.py`.
//! Zero FlexDB dependency — operates directly on GCS shard storage.

pub mod correlation;
pub mod anomaly;
pub mod profiler;
pub mod suppression;
pub mod epoch;
pub mod gemini;
pub mod dispatch;
pub mod daemon;
pub mod incident_publish;
pub mod graph_cluster;
pub mod bayesian;
pub mod data_quality;

// Migrated from flex-rca
pub mod topology;
pub mod math;
pub mod gemini_evaluator;

#[cfg(test)]
mod hive_mind_scoring_test;

#[cfg(test)]
mod hive_mind_partitioning_test;

pub use daemon::run_rca_mode;
pub use daemon::run_rca_backfill;
