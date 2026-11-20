//! Engine orchestrator module.

pub mod aggregator;
pub mod auto_tuner;
pub mod dimension;
pub mod dimension_factory;
pub mod join;
pub mod merge;
pub mod pipeline;
pub mod post_agg;
pub mod stage;
pub mod stage_factory;
pub mod stages;
pub mod stream_join; // 06/25/2026 stream join
pub mod temporal_join;
pub mod window;
