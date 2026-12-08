//! OIDC token management for rdkafka's OAUTHBEARER callback flow.
//!
//! The fetch logic (which URL to call, which credentials to use) is intentionally
//! NOT here — it is supplied by the registered `KafkaAuthProvider`. This module
//! provides only:
//!   - `CachedToken`       — thread-safe token cache
//!   - `OAuthContext`      — rdkafka ClientContext that serves the cached token
//!   - `spawn_token_refresh_task` — background OS thread that calls a user-supplied
//!                                  fetch function before the token expires
//!   - `jwt_exp_remaining_secs`  — decode the `exp` claim from a JWT

use std::sync::{Arc, RwLock};
use std::time::Instant;
use base64::prelude::*;
use rdkafka::client::{ClientContext, OAuthToken};
use rdkafka::consumer::ConsumerContext;
use rdkafka::producer::ProducerContext;
use rdkafka::message::DeliveryResult;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use tracing::{info, warn, error};

/// A JWT token and the monotonic instant at which it expires.
#[derive(Clone)]
pub struct CachedToken {
    pub jwt: String,
    pub expires_at: Instant,
}

/// rdkafka `ClientContext` that serves a cached JWT to the OAUTHBEARER callback.
///
/// The token is refreshed by [`spawn_token_refresh_task`], which writes new
/// tokens into the shared `Arc<RwLock<CachedToken>>`. The sync callback
/// `generate_oauth_token` reads from the cache without blocking.
pub struct OAuthContext {
    cached: Arc<RwLock<CachedToken>>,
    principal: String,
}

impl OAuthContext {
    /// Create a new context with an initial token and return the shared cache handle.
    ///
    /// Pass the returned `Arc<RwLock<CachedToken>>` to [`spawn_token_refresh_task`]
    /// so the refresh task can update the same cache.
    pub fn new(
        initial_jwt: &str,
        expires_in_secs: u64,
        principal: &str,
    ) -> (Self, Arc<RwLock<CachedToken>>) {
        let cached = Arc::new(RwLock::new(CachedToken {
            jwt: initial_jwt.to_string(),
            expires_at: Instant::now() + std::time::Duration::from_secs(expires_in_secs),
        }));
        info!(
            principal,
            jwt_len = initial_jwt.len(),
            expires_in_secs,
            "OAuthContext created"
        );
        let ctx = Self { cached: Arc::clone(&cached), principal: principal.to_string() };
        (ctx, cached)
    }

    /// Create a context that shares an existing cache (e.g. producer sharing consumer's cache).
    pub fn with_shared_cache(cached: Arc<RwLock<CachedToken>>, principal: &str) -> Self {
        Self { cached, principal: principal.to_string() }
    }
}

impl ClientContext for OAuthContext {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn generate_oauth_token(
        &self,
        _oauthbearer_config: Option<&str>,
    ) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        let cached = self.cached.read().map_err(|e| format!("token cache lock poisoned: {e}"))?;

        let remaining_secs = cached.expires_at.saturating_duration_since(Instant::now()).as_secs();
        if remaining_secs < 60 {
            warn!(remaining_secs, "Token nearly expired in generate_oauth_token — refresh may be delayed");
        }

        let lifetime_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            + (remaining_secs as i64 * 1000);

        info!(
            principal = %self.principal,
            jwt_len = cached.jwt.len(),
            remaining_secs,
            "generate_oauth_token — serving cached token"
        );

        Ok(OAuthToken {
            token: cached.jwt.clone(),
            principal_name: self.principal.clone(),
            lifetime_ms,
        })
    }

    /// librdkafka global errors. rdkafka's default logs every one at `error`, but a
    /// single broker dropping its connections (a rolling broker restart, an idle
    /// reaper) is retried by librdkafka itself and needs no action, so those log at
    /// `warn`. Anything else — and every broker being down at once — stays `error`.
    fn error(&self, error: KafkaError, reason: &str) {
        if global_error_is_transient(&error) {
            warn!(principal = %self.principal, "librdkafka (transient, retried): {error}: {reason}");
        } else {
            error!(principal = %self.principal, "librdkafka: {error}: {reason}");
        }
    }
}

/// A librdkafka global error librdkafka recovers from on its own by reconnecting.
fn global_error_is_transient(error: &KafkaError) -> bool {
    matches!(
        error,
        KafkaError::Global(RDKafkaErrorCode::BrokerTransportFailure)
    )
}

impl ConsumerContext for OAuthContext {}
impl ProducerContext for OAuthContext {
    type DeliveryOpaque = ();
    fn delivery(&self, _: &DeliveryResult<'_>, _: Self::DeliveryOpaque) {}
}

/// Decode the `exp` Unix timestamp from a JWT and return remaining seconds.
///
/// OIDC servers sometimes return a cached JWT whose `exp` is already shorter
/// than the `expires_in` field in the OAuth response. Use this instead of
/// `expires_in` to keep the cache aligned with what the broker will accept.
pub fn jwt_exp_remaining_secs(jwt: &str) -> Option<u64> {
    let payload_b64 = jwt.splitn(3, '.').nth(1)?;
    let decoded = BASE64_URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    let exp = claims.get("exp")?.as_u64()?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    Some(exp.saturating_sub(now))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_transport_failure_is_transient() {
        assert!(global_error_is_transient(&KafkaError::Global(RDKafkaErrorCode::BrokerTransportFailure)));
    }

    #[test]
    fn all_brokers_down_and_auth_errors_stay_errors() {
        assert!(!global_error_is_transient(&KafkaError::Global(RDKafkaErrorCode::AllBrokersDown)));
        assert!(!global_error_is_transient(&KafkaError::Global(RDKafkaErrorCode::Authentication)));
        assert!(!global_error_is_transient(&KafkaError::Global(RDKafkaErrorCode::SaslAuthenticationFailed)));
        assert!(!global_error_is_transient(&KafkaError::Global(RDKafkaErrorCode::Fatal)));
    }

    fn make_jwt(exp_secs_from_now: i64) -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let exp = now + exp_secs_from_now;
        let payload = format!(r#"{{"sub":"test","exp":{}}}"#, exp);
        let header_b64 = BASE64_URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#);
        let payload_b64 = BASE64_URL_SAFE_NO_PAD.encode(payload.as_bytes());
        format!("{}.{}.fakesig", header_b64, payload_b64)
    }

    #[test]
    fn jwt_exp_future_returns_positive() {
        let jwt = make_jwt(3600);
        let remaining = jwt_exp_remaining_secs(&jwt).expect("should parse");
        // Allow ±5s tolerance for test execution time
        assert!(remaining > 3595 && remaining <= 3600, "remaining={remaining}");
    }

    #[test]
    fn jwt_exp_already_expired_returns_zero() {
        let jwt = make_jwt(-100); // expired 100s ago
        let remaining = jwt_exp_remaining_secs(&jwt).expect("should parse");
        assert_eq!(remaining, 0, "saturating_sub should yield 0 for expired token");
    }

    #[test]
    fn jwt_exp_malformed_returns_none() {
        assert_eq!(jwt_exp_remaining_secs("not.a.jwt"), None);
        assert_eq!(jwt_exp_remaining_secs(""), None);
        assert_eq!(jwt_exp_remaining_secs("only_one_part"), None);
    }

    #[test]
    fn jwt_exp_bad_payload_base64_returns_none() {
        assert_eq!(jwt_exp_remaining_secs("header.!!!invalid_base64!!!.sig"), None);
    }

    #[test]
    fn jwt_exp_missing_exp_claim_returns_none() {
        let payload = BASE64_URL_SAFE_NO_PAD.encode(r#"{"sub":"no-exp-field"}"#.as_bytes());
        let jwt = format!("header.{}.sig", payload);
        assert_eq!(jwt_exp_remaining_secs(&jwt), None);
    }

    #[test]
    fn oauth_context_new_returns_shared_cache() {
        let jwt = make_jwt(3600);
        let (_ctx, cache) = OAuthContext::new(&jwt, 3600, "test-principal");
        let guard = cache.read().unwrap();
        assert_eq!(guard.jwt, jwt);
    }

    #[test]
    fn oauth_context_with_shared_cache_reads_same_token() {
        let jwt = make_jwt(3600);
        let (_ctx1, cache) = OAuthContext::new(&jwt, 3600, "principal-a");
        let ctx2 = OAuthContext::with_shared_cache(Arc::clone(&cache), "principal-b");
        let guard = ctx2.cached.read().unwrap();
        assert_eq!(guard.jwt, jwt);
    }
}

/// Spawn a dedicated OS thread that refreshes the JWT before it expires.
///
/// `fetch_token` is a user-supplied async closure that returns `(jwt, expires_in_secs)`.
/// It is called on its own single-threaded Tokio runtime so it is immune to saturation
/// of the main runtime's worker threads during heavy Arrow batch processing.
///
/// The initial sleep uses the JWT's actual `exp` claim, not the OIDC-reported
/// `expires_in`, to avoid scheduling the first refresh after the token has already died.
pub fn spawn_token_refresh_task<F, Fut>(
    cached: Arc<RwLock<CachedToken>>,
    initial_expires_in_secs: u64,
    fetch_token: F,
) -> std::thread::JoinHandle<()>
where
    F: Fn() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = anyhow::Result<(String, u64)>> + Send + 'static,
{
    const REFRESH_MARGIN_SECS: u64 = 3600;
    const RETRY_INTERVAL_SECS: u64 = 30;

    // Use the JWT's actual exp rather than OIDC-reported expires_in for the first sleep.
    let initial_true_remaining = cached.read()
        .ok()
        .and_then(|g| jwt_exp_remaining_secs(&g.jwt))
        .unwrap_or(initial_expires_in_secs);

    std::thread::Builder::new()
        .name("token-refresh".to_string())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("token refresh runtime");
            rt.block_on(async move {
                let mut next_refresh_secs =
                    initial_true_remaining.saturating_sub(REFRESH_MARGIN_SECS);
                let mut consecutive_failures: u32 = 0;
                info!(
                    refresh_in_secs = next_refresh_secs,
                    margin_secs = REFRESH_MARGIN_SECS,
                    initial_true_remaining_secs = initial_true_remaining,
                    "Token refresh task started"
                );

                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(next_refresh_secs)).await;
                    info!("Refreshing Kafka OIDC token...");

                    match fetch_token().await {
                        Ok((new_jwt, new_expires_in)) => {
                            consecutive_failures = 0;
                            match cached.write() {
                                Ok(mut guard) => {
                                    let true_remaining = jwt_exp_remaining_secs(&new_jwt)
                                        .unwrap_or(new_expires_in);
                                    guard.jwt = new_jwt.clone();
                                    guard.expires_at = Instant::now()
                                        + std::time::Duration::from_secs(true_remaining);
                                    info!(
                                        jwt_len = new_jwt.len(),
                                        reported_expires_in = new_expires_in,
                                        jwt_exp_remaining = true_remaining,
                                        "JWT token refreshed"
                                    );
                                    next_refresh_secs =
                                        true_remaining.saturating_sub(REFRESH_MARGIN_SECS);
                                }
                                Err(e) => {
                                    error!(error = %e, "Token cache lock poisoned");
                                    next_refresh_secs = RETRY_INTERVAL_SECS;
                                }
                            }
                        }
                        Err(e) => {
                            consecutive_failures += 1;
                            error!(error = %e, consecutive_failures, "JWT refresh failed — retrying");
                            next_refresh_secs = RETRY_INTERVAL_SECS;
                        }
                    }
                }
            });
        })
        .expect("failed to spawn token refresh thread")
}
