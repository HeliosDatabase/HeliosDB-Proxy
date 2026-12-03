//! OAuth Token Introspection
//!
//! Validates OAuth 2.0 access tokens using RFC 7662 token introspection over
//! hardened async `reqwest` (no redirects, bounded 1 MiB response body, custom
//! CA bundle support, `https://` required off-loopback) and caches verified
//! active responses under domain-separated SHA-256 digests clamped to `exp`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;

use super::cache::{clamp_ttl_to_exp, credential_digest, BoundedCache};
use super::config::{Identity, OAuthConfig};

/// OAuth errors
#[derive(Debug, Error)]
pub enum OAuthError {
    #[error("Token introspection failed: {0}")]
    IntrospectionFailed(String),

    #[error("Token is not active")]
    TokenNotActive,

    #[error("Token expired")]
    TokenExpired,

    #[error("Invalid token scope")]
    InvalidScope,

    #[error("Network error: {0}")]
    NetworkError(String),

    #[error("Invalid response: {0}")]
    InvalidResponse(String),

    #[error("Configuration error: {0}")]
    ConfigurationError(String),

    /// Kept for SemVer compatibility with `v3.1.0` (`TokenExchange` methods).
    #[error("Not supported: {0}")]
    NotSupported(String),
}

/// Default number of introspection responses cached in [`OAuthClient`].
pub const DEFAULT_OAUTH_CACHE_ENTRIES: usize = 10_000;

/// Default timeout for [`OAuthClient`] HTTP requests when none is specified.
pub const DEFAULT_OAUTH_TIMEOUT: Duration = Duration::from_secs(5);

/// Default cap on an introspection response body (1 MiB).
pub const DEFAULT_INTROSPECTION_MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// POST `token` to the RFC 7662 introspection endpoint of `cfg` with HTTP Basic
/// client authentication and return the parsed JSON object.
pub async fn introspect_token(
    client: &reqwest::Client,
    cfg: &OAuthConfig,
    token: &str,
    max_response_bytes: usize,
) -> Result<serde_json::Map<String, serde_json::Value>, OAuthError> {
    super::provider_http::validate_provider_url(&cfg.introspection_url, "introspection_url")
        .map_err(OAuthError::ConfigurationError)?;
    let response = client
        .post(&cfg.introspection_url)
        .basic_auth(&cfg.client_id, Some(&cfg.client_secret))
        .header(reqwest::header::ACCEPT, "application/json")
        .form(&[("token", token), ("token_type_hint", "access_token")])
        .send()
        .await
        .map_err(|e| OAuthError::NetworkError(format!("introspection request: {e}")))?;
    if !response.status().is_success() {
        return Err(OAuthError::NetworkError(format!(
            "introspection endpoint returned HTTP {}",
            response.status()
        )));
    }
    let body = super::provider_http::read_bounded_body(response, max_response_bytes)
        .await
        .map_err(|e| OAuthError::InvalidResponse(format!("introspection response: {e}")))?;
    serde_json::from_slice(&body).map_err(|e| {
        OAuthError::InvalidResponse(format!("introspection response is not a JSON object: {e}"))
    })
}

/// OAuth client for RFC 7662 token introspection.
pub struct OAuthClient {
    config: OAuthConfig,
    cache: Arc<BoundedCache<IntrospectionResponse>>,
    http: Option<(reqwest::Client, usize)>,
}

fn deserialize_aud_first_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrVec {
        Single(String),
        Multi(Vec<String>),
    }
    let opt = Option::<StringOrVec>::deserialize(deserializer)?;
    Ok(match opt {
        None => None,
        Some(StringOrVec::Single(s)) => Some(s),
        Some(StringOrVec::Multi(list)) => list.into_iter().next(),
    })
}

/// Token introspection response (SemVer-compatible with `v3.1.0`).
#[derive(Debug, Clone, serde::Deserialize)]
pub struct IntrospectionResponse {
    /// Whether the token is active
    pub active: bool,

    /// Token scopes
    #[serde(default)]
    pub scope: Option<String>,

    /// Client ID
    #[serde(default)]
    pub client_id: Option<String>,

    /// Username
    #[serde(default)]
    pub username: Option<String>,

    /// Token type
    #[serde(default)]
    pub token_type: Option<String>,

    /// Expiration time (Unix timestamp)
    #[serde(default)]
    pub exp: Option<i64>,

    /// Issued at time (Unix timestamp)
    #[serde(default)]
    pub iat: Option<i64>,

    /// Not before time (Unix timestamp)
    #[serde(default)]
    pub nbf: Option<i64>,

    /// Subject
    #[serde(default)]
    pub sub: Option<String>,

    /// Audience (accepts string or array; full array is also preserved in `extra["aud_list"]`)
    #[serde(default, deserialize_with = "deserialize_aud_first_string")]
    pub aud: Option<String>,

    /// Issuer
    #[serde(default)]
    pub iss: Option<String>,

    /// JWT ID
    #[serde(default)]
    pub jti: Option<String>,

    /// Additional claims
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

impl IntrospectionResponse {
    /// Convert to [`Identity`].
    pub fn to_identity(&self) -> Identity {
        let roles = self.scopes();

        Identity {
            user_id: self
                .sub
                .clone()
                .or_else(|| self.username.clone())
                .unwrap_or_else(|| "unknown".to_string()),
            name: self.username.clone(),
            email: self
                .extra
                .get("email")
                .and_then(|v| v.as_str())
                .map(String::from),
            roles,
            groups: self
                .extra
                .get("groups")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            tenant_id: self
                .extra
                .get("tenant_id")
                .and_then(|v| v.as_str())
                .map(String::from),
            claims: self.extra.clone(),
            auth_method: "oauth".to_string(),
            authenticated_at: chrono::Utc::now(),
        }
    }

    /// Check if token is active and within `[nbf, exp]`.
    pub fn is_valid(&self) -> bool {
        if !self.active {
            return false;
        }
        let now = chrono::Utc::now().timestamp();
        if let Some(exp) = self.exp {
            if now > exp {
                return false;
            }
        }
        if let Some(nbf) = self.nbf {
            if now < nbf {
                return false;
            }
        }
        true
    }

    /// Get scopes as a list.
    pub fn scopes(&self) -> Vec<String> {
        self.scope
            .as_ref()
            .map(|s| s.split_whitespace().map(String::from).collect())
            .unwrap_or_default()
    }

    /// Check if token has a specific scope.
    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes().iter().any(|s| s == scope)
    }

    fn matches_audience(&self, expected: &str) -> bool {
        if self.aud.as_deref() == Some(expected) {
            return true;
        }
        self.extra
            .get("aud_list")
            .and_then(|v| v.as_array())
            .is_some_and(|arr| arr.iter().any(|item| item.as_str() == Some(expected)))
    }
}

impl OAuthClient {
    /// Create a new OAuth client.
    pub fn new(config: OAuthConfig) -> Self {
        let http = super::provider_http::build_http_client(DEFAULT_OAUTH_TIMEOUT, None)
            .ok()
            .map(|client| (client, DEFAULT_INTROSPECTION_MAX_RESPONSE_BYTES));
        Self {
            config,
            cache: Arc::new(BoundedCache::new(DEFAULT_OAUTH_CACHE_ENTRIES)),
            http,
        }
    }

    /// Supply a custom `reqwest::Client` and response-body byte cap.
    pub fn with_http_client(mut self, client: reqwest::Client, max_response_bytes: usize) -> Self {
        self.http = Some((client, max_response_bytes));
        self
    }

    fn cache_key(token: &str) -> [u8; 32] {
        credential_digest(b"oauth-client", &[token.as_bytes()])
    }

    /// Introspect a token against the configured RFC 7662 endpoint.
    pub async fn introspect(&self, token: &str) -> Result<IntrospectionResponse, OAuthError> {
        let key = Self::cache_key(token);
        if let Some(cached) = self.cache.get(&key) {
            if cached.is_valid() {
                return Ok(cached);
            }
        }

        let response = self.do_introspect(token).await?;
        if !response.active {
            return Err(OAuthError::TokenNotActive);
        }
        if !response.is_valid() {
            return Err(OAuthError::TokenExpired);
        }
        if !self.config.issuer.is_empty() && response.iss.as_deref() != Some(&self.config.issuer) {
            return Err(OAuthError::IntrospectionFailed(
                "the token was issued by another issuer".to_string(),
            ));
        }
        if let Some(expected) = &self.config.audience {
            if !response.matches_audience(expected) {
                return Err(OAuthError::IntrospectionFailed(
                    "the token is for another audience".to_string(),
                ));
            }
        }

        let ttl = clamp_ttl_to_exp(self.config.cache_ttl, response.exp);
        self.cache.insert(key, response.clone(), ttl);
        Ok(response)
    }

    async fn do_introspect(&self, token: &str) -> Result<IntrospectionResponse, OAuthError> {
        let (client, max_bytes) = self.http.as_ref().ok_or_else(|| {
            OAuthError::ConfigurationError("no HTTP client could be built".to_string())
        })?;
        let mut body = introspect_token(client, &self.config, token, *max_bytes).await?;
        if let Some(aud_arr) = body.get("aud").filter(|v| v.is_array()).cloned() {
            body.insert("aud_list".to_string(), aud_arr);
        }
        serde_json::from_value(serde_json::Value::Object(body))
            .map_err(|e| OAuthError::InvalidResponse(e.to_string()))
    }

    /// Validate a token and return [`Identity`].
    pub async fn validate_to_identity(&self, token: &str) -> Result<Identity, OAuthError> {
        let response = self.introspect(token).await?;
        for scope in &self.config.required_scopes {
            if !response.has_scope(scope) {
                return Err(OAuthError::InvalidScope);
            }
        }
        Ok(response.to_identity())
    }

    /// Invalidate a cached token (clears cache).
    pub fn invalidate_token(&self, _token: &str) {
        self.cache.clear();
    }

    /// Clear the token cache.
    pub fn clear_cache(&self) {
        self.cache.clear();
    }

    /// Get cache statistics.
    pub fn cache_size(&self) -> usize {
        self.cache.len()
    }

    /// Get introspection URL.
    pub fn introspection_url(&self) -> &str {
        &self.config.introspection_url
    }

    /// Get issuer.
    pub fn issuer(&self) -> &str {
        &self.config.issuer
    }
}

/// OAuth token exchange (kept SemVer-compatible with `v3.1.0`).
pub struct TokenExchange {
    config: OAuthConfig,
}

impl TokenExchange {
    /// Create a new token exchange.
    pub fn new(config: OAuthConfig) -> Self {
        Self { config }
    }

    /// Always returns [`OAuthError::NotSupported`] (proxy validates tokens, never mints them).
    pub async fn exchange_code(
        &self,
        _code: &str,
        _redirect_uri: &str,
    ) -> Result<TokenResponse, OAuthError> {
        Err(self.token_endpoint_unsupported("authorization code exchange"))
    }

    /// Always returns [`OAuthError::NotSupported`].
    pub async fn refresh_token(&self, _refresh_token: &str) -> Result<TokenResponse, OAuthError> {
        Err(self.token_endpoint_unsupported("access token refresh"))
    }

    fn token_endpoint_unsupported(&self, operation: &str) -> OAuthError {
        OAuthError::NotSupported(format!(
            "OAuth {operation} at the token endpoint ({}) is not supported in this release",
            self.config.token_url.as_deref().unwrap_or("not configured")
        ))
    }

    /// Build an OAuth 2.0 authorization URL.
    pub fn authorization_url(&self, state: &str, scopes: &[&str]) -> String {
        let scope = percent_encode(&scopes.join(" "));
        let state = percent_encode(state);
        let client_id = percent_encode(&self.config.client_id);
        format!(
            "{}?response_type=code&client_id={}&state={}&scope={}",
            self.config.authorization_url.as_deref().unwrap_or(""),
            client_id,
            state,
            scope,
        )
    }
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

/// Token response from OAuth server.
#[derive(Clone, serde::Deserialize)]
pub struct TokenResponse {
    /// Access token
    pub access_token: String,

    /// Token type (usually "Bearer")
    pub token_type: String,

    /// Expires in seconds
    pub expires_in: Option<u64>,

    /// Refresh token
    pub refresh_token: Option<String>,

    /// Granted scopes
    pub scope: Option<String>,

    /// ID token (for OpenID Connect)
    pub id_token: Option<String>,
}

impl std::fmt::Debug for TokenResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenResponse")
            .field("access_token", &"<redacted>")
            .field("token_type", &self.token_type)
            .field("expires_in", &self.expires_in)
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("scope", &self.scope)
            .field("id_token", &self.id_token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

#[cfg(test)]
pub(crate) mod test_server {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Loopback RFC 7662 introspection mock server returning `response_json`.
    pub(crate) async fn introspection_endpoint(
        response_json: &'static str,
    ) -> (
        String,
        Arc<AtomicUsize>,
        Arc<parking_lot::Mutex<Vec<String>>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let hits_bg = hits.clone();
        let seen_bg = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                hits_bg.fetch_add(1, Ordering::SeqCst);
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                seen_bg
                    .lock()
                    .push(String::from_utf8_lossy(&buf[..n]).into_owned());
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_json.len(),
                    response_json
                );
                let _ = stream.write_all(reply.as_bytes()).await;
            }
        });
        (format!("http://{addr}/introspect"), hits, seen)
    }

    /// Loopback address with no listener (closed port) for testing `57P03` / `503`.
    pub(crate) async fn dead_endpoint() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{addr}/introspect")
    }
}

#[cfg(test)]
mod tests {
    use super::test_server::*;
    use super::*;
    use std::sync::atomic::Ordering;

    #[tokio::test]
    async fn oauth_client_introspects_caches_by_digest_and_checks_scopes_and_audience() {
        let (url, hits, seen) = introspection_endpoint(
            r#"{"active":true,"sub":"alice","scope":"db read","aud":["other","helios"],"iss":"https://idp.example"}"#,
        )
        .await;
        let mut cfg = OAuthConfig::new(url, "client-1", "secret-1");
        cfg.required_scopes = vec!["db".to_string()];
        cfg.issuer = "https://idp.example".to_string();
        cfg.audience = Some("helios".to_string());
        let client = OAuthClient::new(cfg);

        let id = client.validate_to_identity("tok-abc").await.unwrap();
        assert_eq!(id.user_id, "alice");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(seen.lock()[0].contains("token=tok-abc"));

        // Cached hit does not call endpoint again.
        let id2 = client.validate_to_identity("tok-abc").await.unwrap();
        assert_eq!(id2.user_id, "alice");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn token_exchange_remains_not_supported_and_redacts_debug() {
        let ex = TokenExchange::new(OAuthConfig::default());
        assert!(matches!(
            ex.exchange_code("c", "https://cb").await,
            Err(OAuthError::NotSupported(_))
        ));
        let tr = TokenResponse {
            access_token: "super-secret-at".into(),
            token_type: "Bearer".into(),
            expires_in: Some(60),
            refresh_token: Some("super-secret-rt".into()),
            scope: None,
            id_token: Some("super-secret-id".into()),
        };
        let dbg = format!("{tr:?}");
        assert!(!dbg.contains("super-secret"));
    }
}
