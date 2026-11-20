//! Runtime registration seams for Kafka authentication and secret resolution.
//!
//! The core streaming/log crates never hardcode a specific identity provider or
//! secret store. Instead they call through two traits whose implementations are
//! registered at process startup:
//!
//!   - [`KafkaAuthProvider`] — resolves bootstrap servers, connection security,
//!     and (optionally) OAUTHBEARER tokens for a connection target.
//!   - [`SecretResolver`] — resolves a named secret (credentials, keys, webhooks).
//!
//! Each seam has an `OnceLock`-based registry (`register_*`) and a generic default
//! used when nothing is registered, so the open core runs standalone: secrets come
//! from environment variables and Kafka uses env-configured bootstrap/SASL with no
//! token auth. A vendor integration registers richer implementations (e.g. OIDC
//! token fetch + a managed secret store) before handing control to the entrypoint.
//!
//! This mirrors the flexstream custom-stage and flexlog topology-hydrator seams.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use anyhow::anyhow;
use async_trait::async_trait;
use futures::future::BoxFuture;
use rdkafka::consumer::StreamConsumer;
use rdkafka::producer::FutureProducer;

use crate::auth::oauth::{OAuthContext, spawn_token_refresh_task};
use crate::config::{KafkaConnectionConfig, KafkaConsumerConfig, KafkaProducerConfig};
use crate::consumer::build_consumer_config;
use crate::producer::build_producer_config;

// ══════════════════════════════════════════════════════════════════════════
// SecretResolver
// ══════════════════════════════════════════════════════════════════════════

/// Resolves a named secret to its value.
///
/// The `name` is opaque to the core: the default [`EnvSecretResolver`] treats it
/// as an environment-variable name; a managed-secret-store implementation treats
/// it as a resource path.
#[async_trait]
pub trait SecretResolver: Send + Sync {
    async fn get_secret(&self, name: &str) -> anyhow::Result<String>;
}

/// Default resolver: reads the secret from the environment variable named `name`.
pub struct EnvSecretResolver;

#[async_trait]
impl SecretResolver for EnvSecretResolver {
    async fn get_secret(&self, name: &str) -> anyhow::Result<String> {
        std::env::var(name).map_err(|_| anyhow!("environment variable '{name}' not set"))
    }
}

static SECRET_RESOLVER: OnceLock<Arc<dyn SecretResolver>> = OnceLock::new();

/// Register the process-wide secret resolver. First registration wins; call once
/// at startup before the core entrypoint.
pub fn register_secret_resolver(resolver: Arc<dyn SecretResolver>) {
    let _ = SECRET_RESOLVER.set(resolver);
}

/// The registered secret resolver, or the default env-var resolver if none was set.
pub fn secret_resolver() -> Arc<dyn SecretResolver> {
    SECRET_RESOLVER
        .get()
        .cloned()
        .unwrap_or_else(|| Arc::new(EnvSecretResolver))
}

// ══════════════════════════════════════════════════════════════════════════
// KafkaAuthProvider
// ══════════════════════════════════════════════════════════════════════════

/// The role a connection plays, so a provider can vary bootstrap/auth per use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaRole {
    Source,
    Sink,
    Loopback,
}

/// What the core knows about a connection target. The provider interprets the
/// opaque `env` string and the optional logical identifiers.
#[derive(Debug, Clone, Default)]
pub struct KafkaTarget {
    pub role: Option<KafkaRole>,
    /// Opaque environment string from pipeline config (provider-interpreted).
    pub env: String,
    /// Logical source identifier (e.g. a stream id) for discovery.
    pub stream_id: Option<String>,
    /// Sink / loopback topic name.
    pub topic: Option<String>,
    /// Optional SASL/service username resolved by the core (from pipeline auth
    /// config). A token-minting provider may use it as the OAuth principal; the
    /// generic provider ignores it in favor of its own env vars.
    pub username: Option<String>,
    /// Optional SASL/service password resolved by the core via the
    /// [`SecretResolver`] seam. Interpreted by the provider (e.g. to mint a JWT).
    pub password: Option<String>,
}

/// Async closure fetching a refreshed `(token, expires_in_secs)` pair.
pub type TokenRefresher =
    Arc<dyn Fn() -> BoxFuture<'static, anyhow::Result<(String, u64)>> + Send + Sync>;

/// OAUTHBEARER setup returned by token-auth providers.
pub struct OAuthSetup {
    pub principal: String,
    pub initial_token: String,
    pub expires_in_secs: u64,
    pub refresher: TokenRefresher,
}

/// A fully resolved Kafka connection descriptor.
///
/// The provider performs any discovery (REST lookups, secret fetches, token
/// minting) in [`KafkaAuthProvider::resolve`] and returns everything the core
/// needs to open a connection and decode/encode records in one bundle.
pub struct KafkaConnection {
    /// Comma-separated `host:port` list.
    pub bootstrap_servers: String,
    /// Security/TLS/SASL knobs. Its `bootstrap_servers` field is set to match.
    pub connection_config: KafkaConnectionConfig,
    /// Confluent-compatible schema-registry URL, if the target uses Avro.
    pub schema_registry_url: Option<String>,
    /// OAUTHBEARER token setup, or `None` for plain-SASL / no-auth targets.
    pub oauth: Option<OAuthSetup>,
    /// Pre-resolved Avro value-schema JSON (a discovery optimization). When
    /// `None`, the core resolves the schema from the registry by subject.
    pub value_schema_json: Option<String>,
}

impl KafkaConnection {
    /// Build the rdkafka [`OAuthContext`], wiring the token-refresh task when
    /// OAUTHBEARER setup is present. Consumes the `oauth` field; a token-less
    /// connection yields a placeholder context (its OAUTHBEARER callback simply
    /// never fires for non-OAUTH security protocols), keeping the context type
    /// uniform so there is no downstream type churn.
    pub fn build_context(&mut self) -> OAuthContext {
        match self.oauth.take() {
            Some(setup) => {
                let (ctx, cached) =
                    OAuthContext::new(&setup.initial_token, setup.expires_in_secs, &setup.principal);
                let refresher = setup.refresher;
                spawn_token_refresh_task(cached, setup.expires_in_secs, move || refresher());
                ctx
            }
            None => {
                let (ctx, _cached) = OAuthContext::new("", 0, "");
                ctx
            }
        }
    }
}

/// Resolves Kafka connection details, discovery, and authentication for a target.
#[async_trait]
pub trait KafkaAuthProvider: Send + Sync {
    /// Resolve everything needed to open a Kafka connection to `target`:
    /// bootstrap servers, security/TLS/SASL config, schema-registry URL,
    /// OAUTHBEARER setup, and (optionally) a pre-fetched value schema. May
    /// perform network discovery, secret fetches, and token minting.
    async fn resolve(&self, target: &KafkaTarget) -> anyhow::Result<KafkaConnection>;
}

/// Default provider: bootstrap + optional SASL user/pass from environment, no
/// OAUTH, no discovery. Yields a working generic Kafka path out of the box.
///
/// Environment variables:
///   - `KAFKA_BOOTSTRAP_SERVERS`   (required)
///   - `KAFKA_SECURITY_PROTOCOL`   (default `PLAINTEXT`)
///   - `KAFKA_SASL_MECHANISM`      (optional, e.g. `PLAIN`)
///   - `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` (optional)
///   - `KAFKA_TLS_VERIFY`          (default `true`; set `false` to disable)
///   - `KAFKA_SCHEMA_REGISTRY_URL` (optional; enables Avro decode/encode)
pub struct EnvKafkaAuthProvider;

#[async_trait]
impl KafkaAuthProvider for EnvKafkaAuthProvider {
    async fn resolve(&self, _target: &KafkaTarget) -> anyhow::Result<KafkaConnection> {
        let bootstrap = std::env::var("KAFKA_BOOTSTRAP_SERVERS").map_err(|_| {
            anyhow!(
                "KAFKA_BOOTSTRAP_SERVERS not set; register a KafkaAuthProvider \
                 or set the KAFKA_* environment variables"
            )
        })?;

        let security_protocol =
            std::env::var("KAFKA_SECURITY_PROTOCOL").unwrap_or_else(|_| "PLAINTEXT".into());
        let sasl_mechanism = std::env::var("KAFKA_SASL_MECHANISM").ok();
        let tls_verify = std::env::var("KAFKA_TLS_VERIFY")
            .map(|v| v != "false")
            .unwrap_or(true);

        let mut extra = HashMap::new();
        if let Ok(user) = std::env::var("KAFKA_SASL_USERNAME") {
            extra.insert("sasl.username".to_string(), user);
        }
        if let Ok(pass) = std::env::var("KAFKA_SASL_PASSWORD") {
            extra.insert("sasl.password".to_string(), pass);
        }

        let connection_config = KafkaConnectionConfig {
            bootstrap_servers: bootstrap.clone(),
            security_protocol,
            sasl_mechanism,
            tls_verify,
            extra,
            ..Default::default()
        };

        Ok(KafkaConnection {
            bootstrap_servers: bootstrap,
            connection_config,
            schema_registry_url: std::env::var("KAFKA_SCHEMA_REGISTRY_URL").ok(),
            oauth: None,
            value_schema_json: None,
        })
    }
}

static KAFKA_AUTH: OnceLock<Arc<dyn KafkaAuthProvider>> = OnceLock::new();

/// Register the process-wide Kafka auth provider. First registration wins.
pub fn register_kafka_auth_provider(provider: Arc<dyn KafkaAuthProvider>) {
    let _ = KAFKA_AUTH.set(provider);
}

/// The registered Kafka auth provider, or the default env provider if none was set.
pub fn kafka_auth_provider() -> Arc<dyn KafkaAuthProvider> {
    KAFKA_AUTH
        .get()
        .cloned()
        .unwrap_or_else(|| Arc::new(EnvKafkaAuthProvider))
}

// ══════════════════════════════════════════════════════════════════════════
// Connection helpers — keep the rdkafka context plumbing here
// ══════════════════════════════════════════════════════════════════════════

/// Build a `StreamConsumer` from an already-resolved [`KafkaConnection`].
///
/// Callers that also need discovery outputs (schema-registry URL, value schema)
/// should call [`KafkaAuthProvider::resolve`] once, use those fields, then hand
/// the connection here. Consumes the connection's `oauth` setup.
pub fn build_stream_consumer_from(
    conn: &mut KafkaConnection,
    consumer_cfg: &KafkaConsumerConfig,
) -> anyhow::Result<StreamConsumer<OAuthContext>> {
    let ctx = conn.build_context();
    let cfg = build_consumer_config(&conn.connection_config, consumer_cfg);
    let consumer: StreamConsumer<OAuthContext> = cfg.create_with_context(ctx)?;
    Ok(consumer)
}

/// Build a `FutureProducer` from an already-resolved [`KafkaConnection`].
pub fn build_future_producer_from(
    conn: &mut KafkaConnection,
    producer_cfg: &KafkaProducerConfig,
) -> anyhow::Result<FutureProducer<OAuthContext>> {
    let ctx = conn.build_context();
    let cfg = build_producer_config(&conn.connection_config, producer_cfg);
    let producer: FutureProducer<OAuthContext> = cfg.create_with_context(ctx)?;
    Ok(producer)
}

/// Resolve a target via the provider and build a `StreamConsumer` in one step.
///
/// Convenience for call sites that need only a consumer (no separate schema
/// discovery). For Avro sources, prefer `resolve` + [`build_stream_consumer_from`].
pub async fn build_stream_consumer(
    provider: &dyn KafkaAuthProvider,
    target: &KafkaTarget,
    consumer_cfg: &KafkaConsumerConfig,
) -> anyhow::Result<StreamConsumer<OAuthContext>> {
    let mut conn = provider.resolve(target).await?;
    build_stream_consumer_from(&mut conn, consumer_cfg)
}

/// Resolve a target via the provider and build a `FutureProducer` in one step.
pub async fn build_future_producer(
    provider: &dyn KafkaAuthProvider,
    target: &KafkaTarget,
    producer_cfg: &KafkaProducerConfig,
) -> anyhow::Result<FutureProducer<OAuthContext>> {
    let mut conn = provider.resolve(target).await?;
    build_future_producer_from(&mut conn, producer_cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn default_secret_resolver_reads_env() {
        // SAFETY: single-threaded test; unique var name.
        std::env::set_var("FLEX_TEST_SECRET_XYZ", "s3cr3t");
        let r = secret_resolver();
        assert_eq!(r.get_secret("FLEX_TEST_SECRET_XYZ").await.unwrap(), "s3cr3t");
        std::env::remove_var("FLEX_TEST_SECRET_XYZ");
    }

    #[tokio::test]
    async fn default_secret_resolver_missing_errors() {
        let r = secret_resolver();
        assert!(r.get_secret("FLEX_DEFINITELY_UNSET_VAR_QQ").await.is_err());
    }

    // Combined rather than split: both cases mutate the same process-global
    // KAFKA_BOOTSTRAP_SERVERS var, and the test harness runs tests in parallel
    // threads, so two separate tests race on set_var/remove_var — one test's
    // cleanup can fire between the other's set_var and its resolve() call.
    // One test means one var lifetime, no race.
    #[tokio::test]
    async fn env_kafka_provider_resolve_from_env() {
        std::env::set_var("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        let p = EnvKafkaAuthProvider;
        let t = KafkaTarget::default();
        let conn = p.resolve(&t).await.unwrap();
        assert_eq!(conn.bootstrap_servers, "localhost:9092");
        assert_eq!(conn.connection_config.bootstrap_servers, "localhost:9092");
        assert!(conn.oauth.is_none());
        assert!(conn.value_schema_json.is_none());
        std::env::remove_var("KAFKA_BOOTSTRAP_SERVERS");
    }

    #[test]
    fn default_provider_when_unregistered() {
        // Without registration the accessor still returns a usable provider.
        let _p = kafka_auth_provider();
        let _r = secret_resolver();
    }
}
