//! DataFusion table providers for *Flex formats.

#[cfg(feature = "server")]
pub mod mfb_provider;
#[cfg(feature = "server")]
pub mod h3f_provider;
#[cfg(feature = "server")]
pub mod gfb_provider;
#[cfg(feature = "server")]
pub mod dgf_provider;
pub mod epoch_pruning;
#[cfg(feature = "server")]
pub mod flex_scan;
#[cfg(feature = "server")]
pub mod flex_provider;
#[cfg(feature = "server")]
pub mod shard_pipeline;
#[cfg(feature = "server")]
pub mod schema_compat;
