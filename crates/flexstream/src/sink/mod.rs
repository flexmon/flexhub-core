//! Sink layer — GCS output, *Flex encoding/decoding, Kafka loopback, manifest, BQ Storage API.

pub mod bq_writer;
pub mod flex_decoder;
pub mod flex_encoder;
pub mod gcs_writer;
pub mod kafka_producer;
pub mod manifest;
pub mod factory;
pub mod bq_sink;
pub mod kafka_sink;
pub mod flex_format_sink;
