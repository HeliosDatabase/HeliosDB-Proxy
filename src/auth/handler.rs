//! Authentication Handler
//!
//! Coordinates authentication across JWT, OAuth 2.0 RFC 7662 introspection,
//! file-backed/in-memory SHA-256 API keys, and LDAP search-then-bind.
//! Verified JWT, OAuth, and LDAP results are cached under domain-separated
//! SHA-256 digests (never raw tokens or passwords) and clamped to `exp`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use thiserror::Error;

use super::api_keys::{constant_time_eq, ApiKeyStore};
use super::cache::{clamp_ttl_to_exp, credential_digest, BoundedCache};
use super::config::{
    claim_strings, lookup_claim, numeric_date, ApiKeyConfig, AuthConfig, AuthMethod, Identity,
    JwtConfig, LdapConfig, OAuthConfig,
};
use super::jwt::{JwtError, JwtValidator, DEFAULT_JWKS_MIN_REFRESH_INTERVAL};

/// Authentication errors
#[derive(Debug, Error)]
pub enum AuthError {
    #[error("Authentication required")]
    AuthenticationRequired,

    #[error("Invalid credentials")]
    InvalidCredentials,

    #[error("Token expired")]
    TokenExpired,

    #[error("Insufficient permissions: {0}")]
    InsufficientPermissions(String),

    #[error("Rate limited: retry after {0} seconds")]
    RateLimited(u64),

    #[error("Authentication provider unavailable: {0}")]
    ProviderUnavailable(String),

    #[error("Invalid authentication method: {0}")]
    InvalidMethod(String),

    #[error("JWT error: {0}")]
    Jwt(#[from] JwtError),

    #[error("OAuth error: {0}")]
    OAuth(String),

    #[error("LDAP error: {0}")]
    Ldap(String),

    #[error("API key error: {0}")]
    ApiKey(String),

    #[error("Session error: {0}")]
    Session(String),

    #[error("Configuration error: {0}")]
    Configuration(String),
}

impl AuthError {
    /// True when the error reflects an upstream IdP / directory / key-source
    /// outage rather than a bad client credential.
    pub fn is_provider_failure(&self) -> bool {
        matches!(
            self,
            Self::ProviderUnavailable(_)
                | Self::OAuth(_)
                | Self::Ldap(_)
                | Self::Configuration(_)
                | Self::Jwt(JwtError::JwksFetchFailed(_))
        )
    }
}

/// Authentication request context
#[derive(Clone)]
pub struct AuthRequest {
    /// HTTP headers
    pub headers: HashMap<String, String>,

    /// Username (from connection)
    pub username: Option<String>,

    /// Password (from connection)
    pub password: Option<String>,

    /// Client IP address
    pub client_ip: Option<std::net::IpAddr>,

    /// Database being accessed
    pub database: Option<String>,

    /// Request timestamp
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

impl std::fmt::Debug for AuthRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut header_names: Vec<&String> = self.headers.keys().collect();
        header_names.sort();
        f.debug_struct("AuthRequest")
            .field("headers", &header_names)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("client_ip", &self.client_ip)
            .field("database", &self.database)
            .field("timestamp", &self.timestamp)
            .finish()
    }
}

impl AuthRequest {
    /// Create a new authentication request
    pub fn new() -> Self {
        Self {
            headers: HashMap::new(),
            username: None,
            password: None,
            client_ip: None,
            database: None,
            timestamp: chrono::Utc::now(),
        }
    }

    /// Set username
    pub fn with_username(mut self, username: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self
    }

    /// Set password
    pub fn with_password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    /// Set client IP
    pub fn with_client_ip(mut self, ip: std::net::IpAddr) -> Self {
        self.client_ip = Some(ip);
        self
    }

    /// Set database
    pub fn with_database(mut self, database: impl Into<String>) -> Self {
        self.database = Some(database.into());
        self
    }

    /// Add header
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }

    /// Present `token` as an `Authorization: Bearer` credential.
    pub fn with_bearer(self, token: &str) -> Self {
        self.with_header("Authorization", format!("Bearer {token}"))
    }

    /// Get Authorization header (case-insensitive lookup).
    pub fn authorization_header(&self) -> Option<&str> {
        self.headers
            .get("authorization")
            .or_else(|| self.headers.get("Authorization"))
            .or_else(|| {
                self.headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                    .map(|(_, v)| v)
            })
            .map(|s| s.as_str())
    }

    /// Get Bearer token from Authorization header (RFC 6750 case-insensitive scheme).
    pub fn bearer_token(&self) -> Option<&str> {
        let header = self.authorization_header()?.trim();
        let (scheme, rest) = header.split_once(' ')?;
        if scheme.eq_ignore_ascii_case("bearer") {
            let tok = rest.trim();
            (!tok.is_empty()).then_some(tok)
        } else {
            None
        }
    }

    /// Get API key from header (case-insensitive lookup).
    pub fn api_key(&self, header_name: &str) -> Option<&str> {
        self.headers
            .get(header_name)
            .or_else(|| self.headers.get(&header_name.to_ascii_lowercase()))
            .or_else(|| {
                self.headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(header_name))
                    .map(|(_, v)| v)
            })
            .map(|s| s.as_str())
    }
}

impl Default for AuthRequest {
    fn default() -> Self {
        Self::new()
    }
}

/// Authentication result
#[derive(Clone)]
pub struct AuthResult {
    /// Authenticated identity
    pub identity: Identity,

    /// Session token (if created)
    pub session_token: Option<String>,

    /// Token expiration time
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,

    /// Additional metadata
    pub metadata: HashMap<String, String>,
}

impl std::fmt::Debug for AuthResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthResult")
            .field("identity", &self.identity)
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_at", &self.expires_at)
            .field("metadata", &self.metadata)
            .finish()
    }
}

impl AuthResult {
    /// Create a new authentication result
    pub fn new(identity: Identity) -> Self {
        Self {
            identity,
            session_token: None,
            expires_at: None,
            metadata: HashMap::new(),
        }
    }

    /// Set session token
    pub fn with_session_token(mut self, token: String) -> Self {
        self.session_token = Some(token);
        self
    }

    /// Set expiration
    pub fn with_expiration(mut self, expires_at: chrono::DateTime<chrono::Utc>) -> Self {
        self.expires_at = Some(expires_at);
        self
    }

    /// Add metadata
    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }
}

const DEFAULT_CACHE_MAX_ENTRIES: usize = 1000;
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(60);

/// Main authentication handler
pub struct AuthenticationHandler {
    config: AuthConfig,
    jwt_validator: Option<JwtValidator>,
    oauth_enabled: bool,
    ldap_enabled: bool,
    api_keys: Arc<RwLock<ApiKeyRegistry>>,
    api_key_store: Option<Arc<ApiKeyStore>>,
    rate_limiter: Arc<RwLock<RateLimiterState>>,
    auth_cache: Arc<BoundedCache<AuthResult>>,
    cache_max_entries: usize,
    cache_ttl: Duration,
    http: Option<(reqwest::Client, usize)>,
    tenant_claim: Option<String>,
    #[cfg(feature = "ldap-auth")]
    ldap_tenant_attribute: Option<String>,
    #[cfg(feature = "ldap-auth")]
    ldap_tls: Option<Arc<rustls::ClientConfig>>,
}

#[derive(Debug, Clone)]
struct ApiKeyEntry {
    key_hash: [u8; 32],
    identity: Identity,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    active: bool,
}

#[derive(Default)]
struct ApiKeyRegistry {
    entries: HashMap<String, ApiKeyEntry>,
    by_digest: HashMap<[u8; 32], String>,
}

struct RateLimiterState {
    by_ip: HashMap<std::net::IpAddr, RateLimitBucket>,
    by_user: HashMap<String, RateLimitBucket>,
    last_cleanup: Instant,
}

struct RateLimitBucket {
    count: u32,
    window_start: Instant,
}

impl RateLimitBucket {
    fn new() -> Self {
        Self {
            count: 0,
            window_start: Instant::now(),
        }
    }

    fn increment(&mut self, window: Duration) -> u32 {
        if self.window_start.elapsed() > window {
            self.count = 1;
            self.window_start = Instant::now();
        } else {
            self.count += 1;
        }
        self.count
    }
}

fn sha256(data: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(data).into()
}

struct HandlerExtras {
    cache_max_entries: usize,
    cache_ttl: Duration,
    http: Option<(reqwest::Client, usize)>,
    api_key_store: Option<Arc<ApiKeyStore>>,
    tenant_claim: Option<String>,
    jwt_groups_claim: Option<String>,
    jwt_jwks_min_refresh: Duration,
    jwt_max_age: Option<Duration>,
    #[cfg(feature = "ldap-auth")]
    ldap_tenant_attribute: Option<String>,
    #[cfg(feature = "ldap-auth")]
    ldap_tls: Option<Arc<rustls::ClientConfig>>,
}

impl Default for HandlerExtras {
    fn default() -> Self {
        Self {
            cache_max_entries: DEFAULT_CACHE_MAX_ENTRIES,
            cache_ttl: DEFAULT_CACHE_TTL,
            http: None,
            api_key_store: None,
            tenant_claim: Some("tenant_id".to_string()),
            jwt_groups_claim: Some("groups".to_string()),
            jwt_jwks_min_refresh: DEFAULT_JWKS_MIN_REFRESH_INTERVAL,
            jwt_max_age: None,
            #[cfg(feature = "ldap-auth")]
            ldap_tenant_attribute: None,
            #[cfg(feature = "ldap-auth")]
            ldap_tls: None,
        }
    }
}

impl AuthenticationHandler {
    /// Create a new authentication handler
    pub fn new(config: AuthConfig) -> Self {
        Self::with_extras(config, HandlerExtras::default())
    }

    fn with_extras(config: AuthConfig, extras: HandlerExtras) -> Self {
        let jwt_validator = config.jwt.as_ref().map(|jwt_config| {
            let validator = JwtValidator::new(jwt_config.clone())
                .with_groups_claim(extras.jwt_groups_claim.clone())
                .with_tenant_claim(extras.tenant_claim.clone())
                .with_jwks_min_refresh_interval(extras.jwt_jwks_min_refresh)
                .with_max_age(extras.jwt_max_age);
            match &extras.http {
                Some((client, max)) => validator.with_http_client(client.clone(), *max),
                None => validator,
            }
        });

        let oauth_enabled = config.oauth.is_some();
        let ldap_enabled = config.ldap.is_some();

        Self {
            config,
            jwt_validator,
            oauth_enabled,
            ldap_enabled,
            api_keys: Arc::new(RwLock::new(ApiKeyRegistry::default())),
            api_key_store: extras.api_key_store,
            rate_limiter: Arc::new(RwLock::new(RateLimiterState {
                by_ip: HashMap::new(),
                by_user: HashMap::new(),
                last_cleanup: Instant::now(),
            })),
            auth_cache: Arc::new(BoundedCache::new(extras.cache_max_entries)),
            cache_max_entries: extras.cache_max_entries,
            cache_ttl: extras.cache_ttl,
            http: extras.http,
            tenant_claim: extras.tenant_claim,
            #[cfg(feature = "ldap-auth")]
            ldap_tenant_attribute: extras.ldap_tenant_attribute,
            #[cfg(feature = "ldap-auth")]
            ldap_tls: extras.ldap_tls,
        }
    }

    /// Create a builder for the handler
    pub fn builder() -> AuthenticationHandlerBuilder {
        AuthenticationHandlerBuilder::new()
    }

    /// Authenticate a request
    pub async fn authenticate(&self, request: &AuthRequest) -> Result<AuthResult, AuthError> {
        self.authenticate_with_cache_info(request)
            .await
            .map(|(res, _)| res)
    }

    /// Authenticate a request and report whether the verified identity was served
    /// from the credential digest cache (`true` = cache hit).
    pub async fn authenticate_with_cache_info(
        &self,
        request: &AuthRequest,
    ) -> Result<(AuthResult, bool), AuthError> {
        if !self.config.enabled {
            return Ok((AuthResult::new(Identity::anonymous()), false));
        }

        self.check_rate_limit(request)?;

        for method in &self.config.auth_methods {
            match self.try_authenticate(request, method).await {
                Ok(result) => return Ok(result),
                Err(AuthError::AuthenticationRequired) => continue,
                Err(e) => return Err(e),
            }
        }

        Err(AuthError::AuthenticationRequired)
    }

    async fn try_authenticate(
        &self,
        request: &AuthRequest,
        method: &AuthMethod,
    ) -> Result<(AuthResult, bool), AuthError> {
        match method {
            AuthMethod::Jwt => self.authenticate_jwt(request).await,
            AuthMethod::OAuth => self.authenticate_oauth(request).await,
            AuthMethod::Ldap => self.authenticate_ldap(request).await,
            AuthMethod::ApiKey => self.authenticate_api_key(request).await.map(|r| (r, false)),
            AuthMethod::Basic => self.authenticate_basic(request).await.map(|r| (r, false)),
            AuthMethod::Trust
            | AuthMethod::AgentToken
            | AuthMethod::Session
            | AuthMethod::Anonymous => self.authenticate_trust(request).map(|r| (r, false)),
        }
    }

    fn cache_get(&self, key: &[u8; 32]) -> Option<AuthResult> {
        if self.cache_ttl.is_zero() {
            return None;
        }
        self.auth_cache.get(key)
    }

    fn cache_put(&self, key: [u8; 32], result: &AuthResult) {
        let exp = result.expires_at.map(|dt| dt.timestamp());
        let ttl = clamp_ttl_to_exp(self.cache_ttl, exp);
        self.auth_cache.insert(key, result.clone(), ttl);
    }

    async fn authenticate_jwt(
        &self,
        request: &AuthRequest,
    ) -> Result<(AuthResult, bool), AuthError> {
        let validator = self
            .jwt_validator
            .as_ref()
            .ok_or_else(|| AuthError::Configuration("JWT not configured".to_string()))?;

        let token = request
            .bearer_token()
            .ok_or(AuthError::AuthenticationRequired)?;

        let key = credential_digest(b"jwt", &[token.as_bytes()]);
        if let Some(cached) = self.cache_get(&key) {
            return Ok((cached, true));
        }

        // Startup race protection: if the key set is still empty when the very
        // first request arrives (either before `spawn_jwks_refresher` ticks or
        // while its initial fetch is in flight), synchronize on `refresh_gate`
        // before attempting verification so the first request never spuriously
        // fails with `57P03`.
        if !validator.has_keys() && !validator.jwks_url().is_empty() {
            validator.refresh_jwks_on_miss().await?;
        }

        let identity = match validator.validate_to_identity(token) {
            Err(JwtError::KeyNotFound(_)) if !validator.jwks_url().is_empty() => {
                validator.refresh_jwks_on_miss().await?;
                validator.validate_to_identity(token)
            }
            other => other,
        };
        let identity = match identity {
            Err(JwtError::KeyNotFound(_)) if !validator.has_keys() => {
                return Err(AuthError::Jwt(JwtError::JwksFetchFailed(
                    "no signing keys are loaded".to_string(),
                )));
            }
            other => other?,
        };
        let expires_at = identity
            .claims
            .get("exp")
            .and_then(numeric_date)
            .and_then(|exp| chrono::DateTime::from_timestamp(exp, 0));
        let mut result = AuthResult::new(identity);
        if let Some(at) = expires_at {
            result = result.with_expiration(at);
        }

        self.cache_put(key, &result);
        Ok((result, false))
    }

    async fn authenticate_oauth(
        &self,
        request: &AuthRequest,
    ) -> Result<(AuthResult, bool), AuthError> {
        if !self.oauth_enabled {
            return Err(AuthError::Configuration("OAuth not configured".to_string()));
        }

        let token = request
            .bearer_token()
            .ok_or(AuthError::AuthenticationRequired)?;

        let key = credential_digest(b"oauth", &[token.as_bytes()]);
        if let Some(cached) = self.cache_get(&key) {
            return Ok((cached, true));
        }

        let cfg = self
            .config
            .oauth
            .as_ref()
            .ok_or_else(|| AuthError::Configuration("OAuth not configured".to_string()))?;

        let body = self.oauth_introspect(cfg, token).await?;

        if body.get("active").and_then(|v| v.as_bool()) != Some(true) {
            return Err(AuthError::InvalidCredentials);
        }

        let now = chrono::Utc::now().timestamp();
        let exp = body.get("exp").and_then(numeric_date);
        if exp.is_some_and(|exp| now > exp) {
            return Err(AuthError::TokenExpired);
        }
        if body
            .get("nbf")
            .and_then(numeric_date)
            .is_some_and(|nbf| now < nbf)
        {
            return Err(AuthError::InvalidCredentials);
        }

        if !cfg.issuer.is_empty()
            && body.get("iss").and_then(|v| v.as_str()) != Some(cfg.issuer.as_str())
        {
            return Err(AuthError::InvalidCredentials);
        }

        if let Some(expected) = &cfg.audience {
            let ok = match body.get("aud") {
                Some(serde_json::Value::String(s)) => s == expected,
                Some(serde_json::Value::Array(a)) => {
                    a.iter().any(|v| v.as_str() == Some(expected.as_str()))
                }
                _ => false,
            };
            if !ok {
                return Err(AuthError::InvalidCredentials);
            }
        }

        let scopes: Vec<String> = body
            .get("scope")
            .and_then(|v| v.as_str())
            .map(|s| s.split_whitespace().map(String::from).collect())
            .unwrap_or_default();
        for required in &cfg.required_scopes {
            if !scopes.contains(required) {
                return Err(AuthError::InsufficientPermissions(format!(
                    "missing required scope: {required}"
                )));
            }
        }

        let subject = body
            .get("sub")
            .and_then(|v| v.as_str())
            .or_else(|| body.get("username").and_then(|v| v.as_str()))
            .filter(|s| !s.is_empty())
            .map(String::from)
            .ok_or_else(|| {
                AuthError::OAuth("introspection response missing sub/username".to_string())
            })?;

        let claims_map: HashMap<String, serde_json::Value> = body.into_iter().collect();
        let mut identity = Identity::new(subject, "oauth");
        identity.name = claims_map
            .get("username")
            .and_then(|v| v.as_str())
            .map(String::from);
        identity.email = claims_map
            .get("email")
            .and_then(|v| v.as_str())
            .map(String::from);
        identity.groups = claims_map
            .get("groups")
            .map(claim_strings)
            .unwrap_or_default();
        identity.tenant_id = self
            .tenant_claim
            .as_deref()
            .and_then(|name| lookup_claim(&claims_map, name))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(String::from);
        identity.roles = scopes;
        identity.claims = claims_map;

        let mut result = AuthResult::new(identity);
        if let Some(exp) = exp.and_then(|e| chrono::DateTime::from_timestamp(e, 0)) {
            result = result.with_expiration(exp);
        }

        self.cache_put(key, &result);
        Ok((result, false))
    }

    async fn oauth_introspect(
        &self,
        cfg: &OAuthConfig,
        token: &str,
    ) -> Result<serde_json::Map<String, serde_json::Value>, AuthError> {
        let (client, max_bytes) = match &self.http {
            Some((client, max)) => (client.clone(), *max),
            None => (
                super::provider_http::build_http_client(super::oauth::DEFAULT_OAUTH_TIMEOUT, None)
                    .map_err(AuthError::ProviderUnavailable)?,
                super::oauth::DEFAULT_INTROSPECTION_MAX_RESPONSE_BYTES,
            ),
        };
        super::oauth::introspect_token(&client, cfg, token, max_bytes)
            .await
            .map_err(|e| match e {
                super::oauth::OAuthError::ConfigurationError(msg) => AuthError::Configuration(msg),
                other => AuthError::ProviderUnavailable(other.to_string()),
            })
    }

    async fn authenticate_ldap(
        &self,
        request: &AuthRequest,
    ) -> Result<(AuthResult, bool), AuthError> {
        if !self.ldap_enabled {
            return Err(AuthError::Configuration("LDAP not configured".to_string()));
        }

        let username = request
            .username
            .as_ref()
            .ok_or(AuthError::AuthenticationRequired)?;
        let password = request
            .password
            .as_ref()
            .ok_or(AuthError::AuthenticationRequired)?;

        #[cfg(feature = "ldap-auth")]
        {
            if password.is_empty() || username.is_empty() {
                return Err(AuthError::InvalidCredentials);
            }
            let key = credential_digest(b"ldap", &[username.as_bytes(), password.as_bytes()]);
            if let Some(cached) = self.cache_get(&key) {
                return Ok((cached, true));
            }
            let cfg = self
                .config
                .ldap
                .as_ref()
                .ok_or_else(|| AuthError::Configuration("LDAP not configured".to_string()))?;
            let entry = self.ldap_search_and_bind(cfg, username, password).await?;
            let mut identity = Identity::new(username.clone(), "ldap");
            identity.groups = entry.groups;
            identity.tenant_id = entry.tenant;
            identity
                .claims
                .insert("dn".to_string(), serde_json::Value::String(entry.dn));
            let result = AuthResult::new(identity);
            self.cache_put(key, &result);
            Ok((result, false))
        }

        #[cfg(not(feature = "ldap-auth"))]
        {
            let _ = (username, password);
            Err(AuthError::Configuration(
                "LDAP bind not implemented (build with the `ldap-auth` feature)".to_string(),
            ))
        }
    }

    #[cfg(feature = "ldap-auth")]
    async fn ldap_search_and_bind(
        &self,
        cfg: &LdapConfig,
        username: &str,
        password: &str,
    ) -> Result<LdapEntry, AuthError> {
        use ldap3::{LdapConnAsync, LdapConnSettings, Scope, SearchEntry, SearchOptions};

        static LDAP_TLS_PROVIDER: std::sync::Once = std::sync::Once::new();
        LDAP_TLS_PROVIDER.call_once(|| {
            let _ = rustls::crypto::CryptoProvider::install_default(
                std::sync::Arc::try_unwrap(crate::backend::tls::ring_provider())
                    .unwrap_or_else(|arc| (*arc).clone()),
            );
        });

        let mut settings = LdapConnSettings::new()
            .set_starttls(cfg.starttls)
            .set_conn_timeout(cfg.timeout);
        if let Some(tls) = &self.ldap_tls {
            settings = settings.set_config(tls.clone());
        }

        let (conn, mut ldap) = LdapConnAsync::with_settings(settings.clone(), &cfg.server_url)
            .await
            .map_err(|e| AuthError::Ldap(format!("connect {}: {e}", cfg.server_url)))?;
        ldap3::drive!(conn);

        if !cfg.bind_dn.is_empty() {
            ldap.with_timeout(cfg.timeout)
                .simple_bind(&cfg.bind_dn, &cfg.bind_password)
                .await
                .map_err(|e| AuthError::Ldap(format!("service bind: {e}")))?
                .success()
                .map_err(|e| AuthError::Ldap(format!("service bind rejected: {e}")))?;
        }

        let filter = cfg
            .user_filter
            .replace("{0}", &ldap3::ldap_escape(username));
        let mut attributes = vec![cfg.group_attribute.as_str()];
        if let Some(tenant) = self.ldap_tenant_attribute.as_deref() {
            attributes.push(tenant);
        }
        let ldap3::SearchResult(entries, outcome) = ldap
            .with_search_options(SearchOptions::new().sizelimit(2))
            .with_timeout(cfg.timeout)
            .search(&cfg.user_search_base, Scope::Subtree, &filter, attributes)
            .await
            .map_err(|e| AuthError::Ldap(format!("search: {e}")))?;
        let _ = ldap.unbind().await;

        if outcome.rc == 4 || entries.len() > 1 {
            tracing::warn!(
                user = %username,
                "LDAP user filter matched more than one entry; refusing ambiguous identity"
            );
            return Err(AuthError::InvalidCredentials);
        }
        if outcome.rc != 0 {
            return Err(AuthError::Ldap(format!("search failed: {outcome}")));
        }
        let entry = match entries.into_iter().next() {
            Some(e) => SearchEntry::construct(e),
            None => return Err(AuthError::InvalidCredentials),
        };
        if entry.dn.is_empty() {
            return Err(AuthError::InvalidCredentials);
        }
        let groups = entry
            .attrs
            .get(&cfg.group_attribute)
            .cloned()
            .unwrap_or_default();
        let tenant = self
            .ldap_tenant_attribute
            .as_deref()
            .and_then(|name| entry.attrs.get(name))
            .and_then(|values| values.first())
            .filter(|v| !v.is_empty())
            .cloned();

        let (conn2, mut ldap2) = LdapConnAsync::with_settings(settings, &cfg.server_url)
            .await
            .map_err(|e| AuthError::Ldap(format!("connect (user bind): {e}")))?;
        ldap3::drive!(conn2);
        let bind = ldap2
            .with_timeout(cfg.timeout)
            .simple_bind(&entry.dn, password)
            .await
            .map_err(|e| AuthError::Ldap(format!("user bind: {e}")))?;
        let _ = ldap2.unbind().await;
        match bind.rc {
            0 => Ok(LdapEntry {
                dn: entry.dn,
                groups,
                tenant,
            }),
            48 | 49 | 53 => Err(AuthError::InvalidCredentials),
            _ => Err(AuthError::Ldap(format!("user bind: {bind}"))),
        }
    }

    async fn authenticate_api_key(&self, request: &AuthRequest) -> Result<AuthResult, AuthError> {
        let api_key_config = self
            .config
            .api_keys
            .as_ref()
            .ok_or_else(|| AuthError::Configuration("API keys not configured".to_string()))?;

        let header_name = &api_key_config.header_name;
        let key = request
            .api_key(header_name)
            .ok_or(AuthError::AuthenticationRequired)?;
        if key.is_empty() {
            return Err(AuthError::InvalidCredentials);
        }

        if let Some(store) = &self.api_key_store {
            let record = store.verify(key).ok_or(AuthError::InvalidCredentials)?;
            let mut identity = Identity::new(record.user.clone(), "api_key");
            identity.tenant_id = record.tenant.clone();
            identity.claims.insert(
                "key_id".to_string(),
                serde_json::Value::String(record.key_id),
            );
            return Ok(AuthResult::new(identity));
        }

        let digest = sha256(key.as_bytes());
        let registry = self.api_keys.read();
        let entry = registry
            .by_digest
            .get(&digest)
            .and_then(|id| registry.entries.get(id))
            .filter(|e| constant_time_eq(&e.key_hash, &digest) && e.active)
            .ok_or(AuthError::InvalidCredentials)?;

        if let Some(expires_at) = entry.expires_at {
            if chrono::Utc::now() > expires_at {
                return Err(AuthError::TokenExpired);
            }
        }

        Ok(AuthResult::new(entry.identity.clone()))
    }

    async fn authenticate_basic(&self, request: &AuthRequest) -> Result<AuthResult, AuthError> {
        let auth_header = request
            .authorization_header()
            .ok_or(AuthError::AuthenticationRequired)?;

        let (scheme, encoded) = auth_header
            .trim()
            .split_once(' ')
            .ok_or(AuthError::AuthenticationRequired)?;
        if !scheme.eq_ignore_ascii_case("basic") {
            return Err(AuthError::AuthenticationRequired);
        }

        let decoded = base64_decode(encoded.trim()).map_err(|_| AuthError::InvalidCredentials)?;
        let credentials = String::from_utf8(decoded).map_err(|_| AuthError::InvalidCredentials)?;
        let Some((_username, _password)) = credentials.split_once(':') else {
            return Err(AuthError::InvalidCredentials);
        };

        // Fail closed when no password store is attached.
        Err(AuthError::InvalidCredentials)
    }

    fn authenticate_trust(&self, request: &AuthRequest) -> Result<AuthResult, AuthError> {
        let username = request
            .username
            .as_deref()
            .unwrap_or("anonymous")
            .to_string();

        let identity = Identity {
            user_id: username.clone(),
            name: Some(username),
            email: None,
            roles: vec!["trusted".to_string()],
            groups: Vec::new(),
            tenant_id: None,
            claims: HashMap::new(),
            auth_method: "trust".to_string(),
            authenticated_at: chrono::Utc::now(),
        };

        Ok(AuthResult::new(identity))
    }

    fn check_rate_limit(&self, request: &AuthRequest) -> Result<(), AuthError> {
        let config = &self.config.rate_limit;
        if !config.enabled {
            return Ok(());
        }

        let mut limiter = self.rate_limiter.write();
        let window = Duration::from_secs(config.window_seconds);

        if limiter.last_cleanup.elapsed() > Duration::from_secs(60) {
            limiter
                .by_ip
                .retain(|_, b| b.window_start.elapsed() < window);
            limiter
                .by_user
                .retain(|_, b| b.window_start.elapsed() < window);
            limiter.last_cleanup = Instant::now();
        }

        if let Some(ip) = request.client_ip {
            let bucket = limiter.by_ip.entry(ip).or_insert_with(RateLimitBucket::new);
            let count = bucket.increment(window);
            if count > config.max_requests_per_ip {
                let retry_after = window
                    .as_secs()
                    .saturating_sub(bucket.window_start.elapsed().as_secs());
                return Err(AuthError::RateLimited(retry_after));
            }
        }

        if let Some(username) = &request.username {
            let bucket = limiter
                .by_user
                .entry(username.clone())
                .or_insert_with(RateLimitBucket::new);
            let count = bucket.increment(window);
            if count > config.max_requests_per_user {
                let retry_after = window
                    .as_secs()
                    .saturating_sub(bucket.window_start.elapsed().as_secs());
                return Err(AuthError::RateLimited(retry_after));
            }
        }

        Ok(())
    }

    /// Register an API key in memory (stored by SHA-256 digest only).
    pub fn register_api_key(
        &self,
        key_id: String,
        key_value: String,
        identity: Identity,
        expires_at: Option<chrono::DateTime<chrono::Utc>>,
        _scopes: Vec<String>,
    ) {
        let digest = sha256(key_value.as_bytes());
        let entry = ApiKeyEntry {
            key_hash: digest,
            identity,
            expires_at,
            active: true,
        };
        let mut registry = self.api_keys.write();
        if let Some(previous) = registry.entries.insert(key_id.clone(), entry) {
            registry.by_digest.remove(&previous.key_hash);
        }
        registry.by_digest.insert(digest, key_id);
    }

    /// Revoke an in-memory API key by ID.
    pub fn revoke_api_key(&self, key_id: &str) -> bool {
        if let Some(entry) = self.api_keys.write().entries.get_mut(key_id) {
            entry.active = false;
            true
        } else {
            false
        }
    }

    /// Refresh JWKS if due.
    pub async fn refresh_jwks_if_needed(&self) -> Result<(), AuthError> {
        if let Some(validator) = &self.jwt_validator {
            validator.refresh_jwks_if_due().await?;
        }
        Ok(())
    }

    /// Access the underlying JWT validator when configured.
    pub fn jwt_validator(&self) -> Option<&JwtValidator> {
        self.jwt_validator.as_ref()
    }

    /// Access the file-backed API key store when configured.
    pub fn api_key_store(&self) -> Option<&Arc<ApiKeyStore>> {
        self.api_key_store.as_ref()
    }

    /// Configured authentication methods in evaluation order.
    pub fn methods(&self) -> &[AuthMethod] {
        &self.config.auth_methods
    }

    /// Whether the handler's built-in rate limiter is enabled.
    pub fn rate_limit_enabled(&self) -> bool {
        self.config.rate_limit.enabled
    }

    /// Clear authentication digest cache.
    pub fn clear_cache(&self) {
        self.auth_cache.clear();
    }

    /// Get cache statistics.
    pub fn cache_stats(&self) -> CacheStats {
        CacheStats {
            entries: self.auth_cache.len(),
            max_size: self.cache_max_entries,
            ttl_seconds: self.cache_ttl.as_secs(),
        }
    }

    /// Check if authentication is enabled.
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }
}

#[cfg(feature = "ldap-auth")]
struct LdapEntry {
    dn: String,
    groups: Vec<String>,
    tenant: Option<String>,
}

/// Cache statistics
#[derive(Debug, Clone)]
pub struct CacheStats {
    /// Number of cached entries
    pub entries: usize,

    /// Maximum cache size
    pub max_size: usize,

    /// TTL in seconds
    pub ttl_seconds: u64,
}

/// Builder for [`AuthenticationHandler`].
pub struct AuthenticationHandlerBuilder {
    config: AuthConfig,
    extras: HandlerExtras,
}

impl AuthenticationHandlerBuilder {
    pub fn new() -> Self {
        Self {
            config: AuthConfig::default(),
            extras: HandlerExtras::default(),
        }
    }

    pub fn enabled(mut self, enabled: bool) -> Self {
        self.config.enabled = enabled;
        self
    }

    pub fn with_jwt(mut self, config: JwtConfig) -> Self {
        self.config.jwt = Some(config);
        self.config.auth_methods.push(AuthMethod::Jwt);
        self
    }

    pub fn with_oauth(mut self, config: OAuthConfig) -> Self {
        self.config.oauth = Some(config);
        self.config.auth_methods.push(AuthMethod::OAuth);
        self
    }

    pub fn with_ldap(mut self, config: LdapConfig) -> Self {
        self.config.ldap = Some(config);
        self.config.auth_methods.push(AuthMethod::Ldap);
        self
    }

    pub fn with_api_keys(mut self, config: ApiKeyConfig) -> Self {
        self.config.api_keys = Some(config);
        self.config.auth_methods.push(AuthMethod::ApiKey);
        self
    }

    pub fn api_key_store(mut self, store: Arc<ApiKeyStore>) -> Self {
        self.extras.api_key_store = Some(store);
        self
    }

    pub fn with_basic_auth(mut self) -> Self {
        self.config.auth_methods.push(AuthMethod::Basic);
        self
    }

    pub fn with_trust_auth(mut self) -> Self {
        self.config.auth_methods.push(AuthMethod::Trust);
        self
    }

    pub fn default_role(mut self, role: impl Into<String>) -> Self {
        self.config.default_role = Some(role.into());
        self
    }

    pub fn rate_limit(mut self, enabled: bool) -> Self {
        self.config.rate_limit.enabled = enabled;
        self
    }

    pub fn cache(mut self, max_entries: usize, ttl: Duration) -> Self {
        self.extras.cache_max_entries = max_entries;
        self.extras.cache_ttl = ttl;
        self
    }

    pub fn http_client(mut self, client: reqwest::Client, max_response_bytes: usize) -> Self {
        self.extras.http = Some((client, max_response_bytes));
        self
    }

    pub fn tenant_claim(mut self, claim: Option<String>) -> Self {
        self.extras.tenant_claim = claim;
        self
    }

    pub fn jwt_groups_claim(mut self, claim: Option<String>) -> Self {
        self.extras.jwt_groups_claim = claim;
        self
    }

    pub fn jwt_jwks_min_refresh(mut self, interval: Duration) -> Self {
        self.extras.jwt_jwks_min_refresh = interval;
        self
    }

    pub fn jwt_max_age(mut self, max_age: Option<Duration>) -> Self {
        self.extras.jwt_max_age = max_age;
        self
    }

    #[cfg(feature = "ldap-auth")]
    pub fn ldap_tenant_attribute(mut self, attr: Option<String>) -> Self {
        self.extras.ldap_tenant_attribute = attr;
        self
    }

    #[cfg(feature = "ldap-auth")]
    pub fn ldap_tls_config(mut self, config: Arc<rustls::ClientConfig>) -> Self {
        self.extras.ldap_tls = Some(config);
        self
    }

    pub fn build(self) -> AuthenticationHandler {
        AuthenticationHandler::with_extras(self.config, self.extras)
    }
}

impl Default for AuthenticationHandlerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

fn base64_decode(input: &str) -> Result<Vec<u8>, base64::DecodeError> {
    use base64::{engine::general_purpose::STANDARD, Engine};
    STANDARD.decode(input)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::jwt::test_keys;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn jwks_startup_race_first_request_fetches_keys_and_caches_by_digest() {
        let (ed_key, ed_jwk) = test_keys::ed25519_pair("k-initial");
        let jwks_body = format!(
            r#"{{"keys":[{{"kty":"OKP","crv":"Ed25519","kid":"k-initial","alg":"EdDSA","use":"sig","x":"{}"}}]}}"#,
            ed_jwk.x.unwrap()
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let fetches = Arc::new(AtomicUsize::new(0));
        let fetches_bg = fetches.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                fetches_bg.fetch_add(1, Ordering::SeqCst);
                let mut req = [0u8; 1024];
                let _ = s.read(&mut req).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    jwks_body.len(),
                    jwks_body
                );
                let _ = s.write_all(resp.as_bytes()).await;
            }
        });

        let mut jwt_cfg = JwtConfig::new(format!("http://{addr}/jwks.json"));
        jwt_cfg.allowed_algorithms = vec!["EdDSA".to_string()];
        let handler = AuthenticationHandler::builder()
            .enabled(true)
            .rate_limit(false)
            .with_jwt(jwt_cfg)
            .build();

        // Validator starts with 0 keys; first request must await JWKS fetch under refresh_gate.
        assert!(!handler.jwt_validator().unwrap().has_keys());
        let tok = test_keys::ed_token(&ed_key, Some("k-initial"), &test_keys::claims(""));
        let req = AuthRequest::new().with_bearer(&tok);

        let (res1, hit1) = handler.authenticate_with_cache_info(&req).await.unwrap();
        assert!(!hit1);
        assert_eq!(res1.identity.user_id, "alice");
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        // Subsequent request hits digest cache.
        let (res2, hit2) = handler.authenticate_with_cache_info(&req).await.unwrap();
        assert!(hit2);
        assert_eq!(res2.identity.user_id, "alice");
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        // Background refresh_jwks_if_needed sees fresh keys and does not double-fetch.
        handler.refresh_jwks_if_needed().await.unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
    }

    #[cfg(feature = "ldap-auth")]
    #[tokio::test]
    async fn ldap_empty_password_is_rejected_before_network_dial() {
        let dead = crate::auth::oauth::test_server::dead_endpoint()
            .await
            .replace("http://", "ldap://")
            .replace("/introspect", "");
        let ldap = LdapConfig {
            server_url: dead,
            ..Default::default()
        };
        let handler = AuthenticationHandler::builder()
            .enabled(true)
            .rate_limit(false)
            .with_ldap(ldap)
            .build();
        let err = handler
            .authenticate(&AuthRequest::new().with_username("alice").with_password(""))
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::InvalidCredentials));
    }
}
