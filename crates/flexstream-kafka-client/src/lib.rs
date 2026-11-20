//! Vendor-neutral Kafka client for the Flex ecosystem.
//!
//! Provides a two-level config merge (connection-wide base + per-role overlay),
//! native Kafka property passthrough, OIDC token management, and rdkafka
//! consumer/producer builders with TLS verification on by default.
//!
//! Vendor-specific logic (endpoint discovery, managed secret stores, token fetch)
//! is supplied at runtime through the [`auth::provider`] registration seams, so it
//! never lives in this crate or the open core.

pub mod auth;
pub mod config;
pub mod consumer;
pub mod producer;

pub use config::{KafkaConnectionConfig, KafkaConsumerConfig, KafkaProducerConfig, KafkaTuningConfig};
pub use consumer::build_consumer_config;
pub use producer::build_producer_config;
pub use auth::oauth::{CachedToken, OAuthContext, spawn_token_refresh_task, jwt_exp_remaining_secs};
pub use auth::provider::{
    build_future_producer, build_future_producer_from, build_stream_consumer,
    build_stream_consumer_from, kafka_auth_provider, register_kafka_auth_provider,
    register_secret_resolver, secret_resolver, EnvKafkaAuthProvider, EnvSecretResolver,
    KafkaAuthProvider, KafkaConnection, KafkaRole, KafkaTarget, OAuthSetup, SecretResolver,
    TokenRefresher,
};
