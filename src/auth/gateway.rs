//! Zero-trust authentication gateway (`[auth] mode = "jwt" | "oauth" |
//! "api_key" | "ldap" | "cert"`).
//!
//! Shared across both the PostgreSQL wire listener and HTTP/GraphQL/MCP
//! gateways (`use_proxy_auth = true`). Verifies the client credential, maps the
//! verified [`Identity`] to a backend PostgreSQL role via `[[auth.role_map]]`
//! (`mapped` or `requested` selection), resolves or verifies the tenant
//! (`off`, `verify`, or `from_claim`), looks up the role's backend password in
//! `[auth] auth_file`, and supports live `SIGHUP` reloads of `auth_file`,
//! `api_keys.file`, `role_map`, static JWT keys, and TLS/loopback flags.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;

use super::api_keys::ApiKeyStore;
use super::config::{claim_matches, ApiKeyConfig, Identity, JwtConfig, OAuthConfig};
use super::handler::{AuthRequest, AuthenticationHandler};
use super::jwt::JwtAlgorithm;
use crate::auth_scram::AuthFile;
use crate::config::{
    AuthMode, CertIdentity, ProxyConfig, RoleMapRule, RoleSelection, TenantBinding,
};
use crate::server::AuthProxyMetrics;

const API_KEY_HEADER: &str = "X-API-Key";

/// Outcome when a connection or HTTP gateway request is denied by [`AuthGateway`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayRefusal {
    /// Invalid or missing credential (`28P01` on PG-wire, `401` on HTTP).
    Rejected(String),
    /// Upstream IdP / directory / JWKS source unavailable (`57P03` on PG-wire, `503` on HTTP).
    Unavailable(String),
    /// Verified principal forbidden by role mapping, mTLS identity, or tenant binding (`28000` on PG-wire, `403` on HTTP).
    Refused(String),
}

impl std::fmt::Display for GatewayRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(why) => write!(f, "credential rejected: {why}"),
            Self::Unavailable(why) => write!(f, "identity provider unavailable: {why}"),
            Self::Refused(why) => write!(f, "login refused: {why}"),
        }
    }
}

/// Verified HTTP/GraphQL/MCP gateway login produced by [`AuthGateway::authenticate_http`].
#[derive(Clone)]
pub struct HttpAuthGrant {
    pub identity: Arc<Identity>,
    pub role: String,
    pub password: String,
    /// Verified tenant ID (`Some` when `from_claim`, or when `verify`/`off` with a header).
    pub tenant: Option<String>,
    pub cache_hit: bool,
}

impl std::fmt::Debug for HttpAuthGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpAuthGrant")
            .field("user_id", &self.identity.user_id)
            .field("role", &self.role)
            .field("password", &"<redacted>")
            .field("tenant", &self.tenant)
            .field("cache_hit", &self.cache_hit)
            .finish()
    }
}

/// Refused HTTP/GraphQL/MCP gateway login with optional extracted principal for anomaly tracking.
#[derive(Debug, Clone)]
pub struct HttpAuthFailure {
    pub refusal: GatewayRefusal,
    pub attempted_user: Option<String>,
}

/// Result of a live `SIGHUP` reload on [`AuthGateway`].
#[derive(Debug, Default)]
pub struct AuthReloadOutcome {
    pub auth_file_reloaded: bool,
    pub api_keys_reloaded: Option<usize>,
    pub jwt_keys_reloaded: bool,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone)]
struct Glob(Vec<char>);

impl Glob {
    fn matches(&self, text: &str) -> bool {
        let pattern = &self.0;
        let text: Vec<char> = text.chars().collect();
        let (mut p, mut t) = (0usize, 0usize);
        let mut star: Option<(usize, usize)> = None;
        while t < text.len() {
            if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
                p += 1;
                t += 1;
            } else if p < pattern.len() && pattern[p] == '*' {
                star = Some((p, t));
                p += 1;
            } else if let Some((sp, st)) = star {
                p = sp + 1;
                t = st + 1;
                star = Some((sp, st + 1));
            } else {
                return false;
            }
        }
        pattern[p..].iter().all(|c| *c == '*')
    }
}

#[derive(Debug, Clone)]
struct RoleRule {
    role: String,
    group: Option<String>,
    claim: Option<(String, String)>,
    scope: Option<String>,
    email_domain: Option<String>,
    tenant: Option<String>,
    user: Option<Glob>,
}

impl RoleRule {
    fn from_toml(rule: &RoleMapRule) -> Self {
        Self {
            role: rule.role.clone(),
            group: rule.group.clone(),
            claim: rule.claim.clone().zip(rule.value.clone()),
            scope: rule.scope.clone(),
            email_domain: rule.email_domain.clone(),
            tenant: rule.tenant.clone(),
            user: rule.user.as_deref().map(|g| Glob(g.chars().collect())),
        }
    }

    fn matches(&self, identity: &Identity, scopes: &[String]) -> bool {
        if let Some(group) = &self.group {
            if !identity.in_group(group) {
                return false;
            }
        }
        if let Some((claim, value)) = &self.claim {
            if !identity
                .claim(claim)
                .is_some_and(|v| claim_matches(v, value))
            {
                return false;
            }
        }
        if let Some(scope) = &self.scope {
            if !scopes.iter().any(|s| s == scope) {
                return false;
            }
        }
        if let Some(domain) = &self.email_domain {
            if !identity
                .email_domain()
                .is_some_and(|d| d.eq_ignore_ascii_case(domain))
            {
                return false;
            }
        }
        if let Some(tenant) = &self.tenant {
            if identity.tenant_id.as_deref() != Some(tenant.as_str()) {
                return false;
            }
        }
        if let Some(user) = &self.user {
            if !user.matches(&identity.user_id) {
                return false;
            }
        }
        true
    }
}

/// Ordered `[[auth.role_map]]` matcher + `default_role` + `role_selection`.
#[derive(Debug, Clone)]
pub struct RoleMatcher {
    rules: Vec<RoleRule>,
    default_role: Option<String>,
    selection: RoleSelection,
}

impl RoleMatcher {
    pub fn from_config(auth: &crate::config::AuthConfig) -> Self {
        Self {
            rules: auth.role_map.iter().map(RoleRule::from_toml).collect(),
            default_role: auth.default_role.clone(),
            selection: auth.role_selection,
        }
    }

    pub fn roles(&self) -> impl Iterator<Item = &str> {
        self.rules
            .iter()
            .map(|r| r.role.as_str())
            .chain(self.default_role.as_deref())
    }

    pub fn granted(&self, identity: &Identity) -> Vec<&str> {
        let scopes = identity.scopes();
        let mut granted: Vec<&str> = self
            .rules
            .iter()
            .filter(|r| r.matches(identity, &scopes))
            .map(|r| r.role.as_str())
            .collect();
        if granted.is_empty() {
            granted.extend(self.default_role.as_deref());
        }
        granted
    }

    pub fn select(&self, identity: &Identity, startup_user: &str) -> Result<String, String> {
        match self.selection {
            RoleSelection::Mapped => {
                let scopes = identity.scopes();
                self.rules
                    .iter()
                    .find(|r| r.matches(identity, &scopes))
                    .map(|r| r.role.clone())
                    .or_else(|| self.default_role.clone())
                    .ok_or_else(|| {
                        "no role_map rule matches and no default_role is set".to_string()
                    })
            }
            RoleSelection::Requested => {
                let granted = self.granted(identity);
                if !startup_user.is_empty() && granted.contains(&startup_user) {
                    Ok(startup_user.to_string())
                } else {
                    Err(format!(
                        "role {startup_user:?} is not among the roles granted to this identity ({})",
                        granted.join(", ")
                    ))
                }
            }
        }
    }
}

enum JwtKeySource {
    File(String, Vec<u8>),
    Secret(String),
}

fn read_secret(path: &str, key: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{key}: reading {path}: {e}"))?;
    let secret = text.trim_end_matches(['\n', '\r']).to_string();
    if secret.is_empty() {
        return Err(format!("{key}: {path} is empty"));
    }
    Ok(secret)
}

fn read_file(path: &str, key: &str) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|e| format!("{key}: reading {path}: {e}"))
}

/// Zero-trust authentication gateway shared by PG-wire and HTTP/GraphQL/MCP gateways.
pub struct AuthGateway {
    mode: AuthMode,
    handler: Option<AuthenticationHandler>,
    backend: RwLock<Arc<AuthFile>>,
    roles: RwLock<Arc<RoleMatcher>>,
    tenant_binding: TenantBinding,
    require_tls: AtomicBool,
    allow_loopback_plaintext: AtomicBool,
    max_credential_bytes: usize,
    provider_timeout: Duration,
    cert_identity: CertIdentity,
    jwks_refresh: Option<Duration>,
    metrics: Arc<AuthProxyMetrics>,
}

impl std::fmt::Debug for AuthGateway {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthGateway")
            .field("mode", &self.mode)
            .field("roles", &*self.roles.read())
            .field("tenant_binding", &self.tenant_binding)
            .field("require_tls", &self.requires_tls())
            .field(
                "allow_loopback_plaintext",
                &self.allows_loopback_plaintext(),
            )
            .field("max_credential_bytes", &self.max_credential_bytes)
            .field("provider_timeout", &self.provider_timeout)
            .field("cert_identity", &self.cert_identity)
            .field("jwks_refresh", &self.jwks_refresh)
            .finish_non_exhaustive()
    }
}

impl AuthGateway {
    /// Build `AuthGateway` for `[auth] mode = "jwt" | "oauth" | "api_key" | "ldap" | "cert"`.
    /// Returns `Ok(None)` for `passthrough` and `scram`.
    pub fn from_config(config: &ProxyConfig) -> Result<Option<Self>, String> {
        Self::from_config_with_metrics(config, Arc::new(AuthProxyMetrics::default()))
    }

    /// Build `AuthGateway` wired to a shared [`AuthProxyMetrics`] instance.
    pub fn from_config_with_metrics(
        config: &ProxyConfig,
        metrics: Arc<AuthProxyMetrics>,
    ) -> Result<Option<Self>, String> {
        let auth = &config.auth;
        if !auth.mode.is_identity() {
            return Ok(None);
        }
        if !auth.mode.compiled() {
            return Err(format!(
                "auth.mode = {:?} needs the `{}` cargo feature",
                auth.mode.as_str(),
                auth.mode.required_feature().unwrap_or("auth-proxy")
            ));
        }
        let (backend, roles) = Self::load_backend_and_roles(auth)?;
        let provider_timeout = Duration::from_millis(auth.provider_timeout_ms);
        let mut builder = AuthenticationHandler::builder()
            .enabled(true)
            .rate_limit(false)
            .cache(
                auth.cache_max_entries,
                Duration::from_secs(auth.cache_ttl_secs),
            )
            .tenant_claim(auth.tenant_claim.clone());

        let mut jwks_refresh = None;
        let mut jwt_keys: Option<JwtKeySource> = None;
        let handler = match auth.mode {
            AuthMode::Jwt => {
                let jwt = auth
                    .jwt
                    .as_ref()
                    .ok_or("auth.mode = \"jwt\" requires [auth.jwt]")?;
                let jwt_cfg = JwtConfig {
                    jwks_url: jwt.jwks_url.clone().unwrap_or_default(),
                    jwks_refresh_interval: Duration::from_secs(jwt.jwks_refresh_secs),
                    allowed_issuers: jwt.issuers.iter().cloned().collect(),
                    required_audience: jwt.audience.clone(),
                    clock_skew: Duration::from_secs(jwt.clock_skew_secs),
                    user_id_claim: jwt.user_claim.clone(),
                    roles_claim: Some(jwt.roles_claim.clone()).filter(|c| !c.is_empty()),
                    allowed_algorithms: jwt.algorithms.clone(),
                };
                builder = builder
                    .jwt_groups_claim(Some(jwt.groups_claim.clone()).filter(|c| !c.is_empty()))
                    .jwt_jwks_min_refresh(Duration::from_secs(jwt.jwks_min_refresh_secs))
                    .jwt_max_age(
                        (jwt.max_age_secs > 0).then(|| Duration::from_secs(jwt.max_age_secs)),
                    );

                if jwt.jwks_url.is_some() {
                    let client = super::provider_http::build_http_client(
                        provider_timeout,
                        jwt.ca_path.as_deref(),
                    )
                    .map_err(|e| format!("auth.jwt: {e}"))?;
                    builder = builder.http_client(client, auth.provider_max_response_bytes);
                    jwks_refresh = Some(Duration::from_secs(jwt.jwks_refresh_secs));
                }
                if let Some(file) = jwt.jwks_file.clone() {
                    let document = read_file(&file, "auth.jwt.jwks_file")?;
                    jwt_keys = Some(JwtKeySource::File(file, document));
                } else if let Some(file) = jwt.hs256_secret_file.clone() {
                    let secret = Self::load_validated_hmac_secret(&file, &jwt.algorithms)?;
                    jwt_keys = Some(JwtKeySource::Secret(secret));
                }
                builder.with_jwt(jwt_cfg).build()
            }
            AuthMode::Oauth => {
                let oauth = auth
                    .oauth
                    .as_ref()
                    .ok_or("auth.mode = \"oauth\" requires [auth.oauth]")?;
                let secret_file = oauth
                    .client_secret_file
                    .as_deref()
                    .ok_or("auth.oauth.client_secret_file is required")?;
                let client_secret = read_secret(secret_file, "auth.oauth.client_secret_file")?;
                let client = super::provider_http::build_http_client(
                    provider_timeout,
                    oauth.ca_path.as_deref(),
                )
                .map_err(|e| format!("auth.oauth: {e}"))?;
                builder
                    .http_client(client, auth.provider_max_response_bytes)
                    .with_oauth(OAuthConfig {
                        introspection_url: oauth.introspection_url.clone(),
                        client_id: oauth.client_id.clone(),
                        client_secret,
                        issuer: oauth.issuer.clone().unwrap_or_default(),
                        audience: oauth.audience.clone(),
                        required_scopes: oauth.required_scopes.clone(),
                        cache_ttl: Duration::from_secs(auth.cache_ttl_secs),
                        ..Default::default()
                    })
                    .build()
            }
            AuthMode::ApiKey => {
                let api_keys = auth
                    .api_keys
                    .as_ref()
                    .ok_or("auth.mode = \"api_key\" requires [auth.api_keys]")?;
                let store = ApiKeyStore::load(&api_keys.file)
                    .map_err(|e| format!("auth.api_keys.file: {e}"))?;
                builder
                    .api_key_store(Arc::new(store))
                    .with_api_keys(ApiKeyConfig {
                        header_name: API_KEY_HEADER.to_string(),
                        ..Default::default()
                    })
                    .build()
            }
            AuthMode::Ldap => Self::ldap_handler(auth, builder, provider_timeout)?,
            AuthMode::Cert => {
                return Ok(Some(Self {
                    mode: auth.mode,
                    handler: None,
                    backend: RwLock::new(Arc::new(backend)),
                    roles: RwLock::new(Arc::new(roles)),
                    tenant_binding: auth.tenant_binding,
                    require_tls: AtomicBool::new(true),
                    allow_loopback_plaintext: AtomicBool::new(false),
                    max_credential_bytes: auth.max_credential_bytes,
                    provider_timeout,
                    cert_identity: auth.cert.as_ref().map(|c| c.identity).unwrap_or_default(),
                    jwks_refresh: None,
                    metrics,
                }));
            }
            AuthMode::Passthrough | AuthMode::Scram => return Ok(None),
        };

        if let (Some(source), Some(validator)) = (jwt_keys, handler.jwt_validator()) {
            match source {
                JwtKeySource::File(file, document) => {
                    validator
                        .load_jwks_json(&document)
                        .map_err(|e| format!("auth.jwt.jwks_file {file}: {e}"))?;
                }
                JwtKeySource::Secret(secret) => validator.set_hmac_secret(None, secret.as_bytes()),
            }
        }

        Ok(Some(Self {
            mode: auth.mode,
            handler: Some(handler),
            backend: RwLock::new(Arc::new(backend)),
            roles: RwLock::new(Arc::new(roles)),
            tenant_binding: auth.tenant_binding,
            require_tls: AtomicBool::new(auth.require_tls),
            allow_loopback_plaintext: AtomicBool::new(auth.allow_loopback_plaintext),
            max_credential_bytes: auth.max_credential_bytes,
            provider_timeout,
            cert_identity: CertIdentity::default(),
            jwks_refresh,
            metrics,
        }))
    }

    fn load_backend_and_roles(
        auth: &crate::config::AuthConfig,
    ) -> Result<(AuthFile, RoleMatcher), String> {
        let path = auth.auth_file.as_deref().ok_or_else(|| {
            format!(
                "auth.mode = {:?} requires auth_file (the backend roles' passwords)",
                auth.mode.as_str()
            )
        })?;
        let backend = AuthFile::load(path).map_err(|e| format!("auth.auth_file: {e}"))?;
        let roles = RoleMatcher::from_config(auth);
        for role in roles.roles() {
            if backend.password(role).is_none() {
                return Err(format!(
                    "auth: role {role:?} has no plaintext password in auth_file {path} (the proxy logs in to the backend as it)"
                ));
            }
        }
        Ok((backend, roles))
    }

    fn load_validated_hmac_secret(file: &str, algorithms: &[String]) -> Result<String, String> {
        let secret = read_secret(file, "auth.jwt.hs256_secret_file")?;
        for name in algorithms {
            let needed = JwtAlgorithm::from_name(name)
                .and_then(JwtAlgorithm::min_hmac_key_bytes)
                .unwrap_or(0);
            if secret.len() < needed {
                return Err(format!(
                    "auth.jwt.hs256_secret_file: {name} needs a secret of at least {needed} bytes (RFC 7518 §3.2); {file} holds {}",
                    secret.len()
                ));
            }
        }
        Ok(secret)
    }

    #[cfg(feature = "ldap-auth")]
    fn ldap_handler(
        auth: &crate::config::AuthConfig,
        builder: super::handler::AuthenticationHandlerBuilder,
        provider_timeout: Duration,
    ) -> Result<AuthenticationHandler, String> {
        let ldap = auth
            .ldap
            .as_ref()
            .ok_or("auth.mode = \"ldap\" requires [auth.ldap]")?;
        let bind_password = ldap
            .bind_password_file
            .as_deref()
            .map(|p| read_secret(p, "auth.ldap.bind_password_file"))
            .transpose()?
            .unwrap_or_default();
        let mut builder = builder.ldap_tenant_attribute(auth.tenant_claim.clone());
        if let Some(ca_path) = ldap.ca_path.as_deref() {
            builder = builder.ldap_tls_config(Arc::new(ldap_tls_config(ca_path)?));
        }
        Ok(builder
            .with_ldap(super::config::LdapConfig {
                server_url: ldap.server_url.clone(),
                bind_dn: ldap.bind_dn.clone().unwrap_or_default(),
                bind_password,
                user_search_base: ldap.user_search_base.clone(),
                user_filter: ldap.user_filter.clone(),
                group_search_base: None,
                group_attribute: ldap.group_attribute.clone(),
                timeout: provider_timeout,
                starttls: ldap.starttls,
            })
            .build())
    }

    #[cfg(not(feature = "ldap-auth"))]
    fn ldap_handler(
        _auth: &crate::config::AuthConfig,
        _builder: super::handler::AuthenticationHandlerBuilder,
        _provider_timeout: Duration,
    ) -> Result<AuthenticationHandler, String> {
        Err("auth.mode = \"ldap\" needs the `ldap-auth` cargo feature".to_string())
    }

    pub fn mode(&self) -> AuthMode {
        self.mode
    }

    pub fn tenant_binding(&self) -> TenantBinding {
        self.tenant_binding
    }

    pub fn requires_tls(&self) -> bool {
        self.require_tls.load(Ordering::Relaxed)
    }

    pub fn allows_loopback_plaintext(&self) -> bool {
        self.allow_loopback_plaintext.load(Ordering::Relaxed)
    }

    /// True when a plaintext TCP client from `peer_ip` may present credentials.
    /// `cert` mode always requires mTLS regardless of peer IP.
    pub fn allows_plaintext_peer(&self, peer_ip: IpAddr) -> bool {
        if self.mode == AuthMode::Cert {
            return false;
        }
        !self.requires_tls() || (self.allows_loopback_plaintext() && peer_ip.is_loopback())
    }

    pub fn max_credential_bytes(&self) -> usize {
        self.max_credential_bytes
    }

    pub fn handler(&self) -> Option<&AuthenticationHandler> {
        self.handler.as_ref()
    }

    pub fn metrics(&self) -> &Arc<AuthProxyMetrics> {
        &self.metrics
    }

    /// Verify a PG-wire credential (`jwt`, `oauth`, `api_key`, or `ldap`),
    /// incrementing `cache_hits` when served from the digest cache.
    pub async fn verify_credential(
        &self,
        startup_user: &str,
        secret: &str,
    ) -> Result<Identity, GatewayRefusal> {
        let (identity, cache_hit) = self.verify_credential_inner(startup_user, secret).await?;
        if cache_hit {
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
        }
        Ok(identity)
    }

    async fn verify_credential_inner(
        &self,
        startup_user: &str,
        secret: &str,
    ) -> Result<(Identity, bool), GatewayRefusal> {
        let handler = self
            .handler
            .as_ref()
            .ok_or_else(|| GatewayRefusal::Unavailable("no credential handler".to_string()))?;
        if secret.is_empty() {
            return Err(GatewayRefusal::Rejected("empty credential".to_string()));
        }
        let request = match self.mode {
            AuthMode::Jwt | AuthMode::Oauth => AuthRequest::new().with_bearer(secret),
            AuthMode::ApiKey => AuthRequest::new().with_header(API_KEY_HEADER, secret),
            AuthMode::Ldap => {
                if startup_user.is_empty() {
                    return Err(GatewayRefusal::Rejected(
                        "the startup packet names no user".to_string(),
                    ));
                }
                AuthRequest::new()
                    .with_username(startup_user)
                    .with_password(secret)
            }
            other => {
                return Err(GatewayRefusal::Unavailable(format!(
                    "mode {:?} does not take a credential",
                    other.as_str()
                )))
            }
        };
        match tokio::time::timeout(
            self.provider_timeout,
            handler.authenticate_with_cache_info(&request),
        )
        .await
        {
            Err(_) => Err(GatewayRefusal::Unavailable(format!(
                "no answer within provider_timeout_ms = {}",
                self.provider_timeout.as_millis()
            ))),
            Ok(Ok((result, cache_hit))) => Ok((result.identity, cache_hit)),
            Ok(Err(e)) if e.is_provider_failure() => {
                Err(GatewayRefusal::Unavailable(e.to_string()))
            }
            Ok(Err(e)) => Err(GatewayRefusal::Rejected(e.to_string())),
        }
    }

    /// Authenticate an HTTP/GraphQL/MCP gateway request (`use_proxy_auth = true`),
    /// mapping credentials (`Authorization: Bearer`, `X-API-Key`, `Authorization: Basic`),
    /// selecting the backend role and password, enforcing `tenant_binding`, and
    /// updating [`AuthProxyMetrics`].
    pub async fn authenticate_http<H: HttpHeaders + ?Sized>(
        &self,
        headers: &H,
        raw_tenant_header: Option<&str>,
    ) -> Result<HttpAuthGrant, HttpAuthFailure> {
        self.metrics.attempts.fetch_add(1, Ordering::Relaxed);

        let extracted = self.extract_http_credential(headers);
        let (attempted_user, secret) = match extracted {
            Ok(pair) => pair,
            Err((attempted_user, refusal)) => {
                self.record_refusal_metric(&refusal);
                return Err(HttpAuthFailure {
                    refusal,
                    attempted_user,
                });
            }
        };

        let verify_user = attempted_user.as_deref().unwrap_or("");
        let (identity, cache_hit) = match self.verify_credential_inner(verify_user, &secret).await {
            Ok(ok) => ok,
            Err(refusal) => {
                self.record_refusal_metric(&refusal);
                return Err(HttpAuthFailure {
                    refusal,
                    attempted_user,
                });
            }
        };

        if cache_hit {
            self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
        }

        // In `requested` mode on HTTP gateways, allow optional `X-Helios-Role`,
        // falling back to `identity.user_id`.
        let requested_role = header_ci(headers, "x-helios-role")
            .filter(|v| !v.is_empty())
            .unwrap_or(identity.user_id.as_str());

        let role = match self.select_role(&identity, requested_role) {
            Ok(r) => r,
            Err(refusal) => {
                self.record_refusal_metric(&refusal);
                return Err(HttpAuthFailure {
                    refusal,
                    attempted_user: Some(identity.user_id),
                });
            }
        };

        let Some(password) = self.role_password(&role) else {
            let refusal =
                GatewayRefusal::Unavailable(format!("role {role:?} has no password in auth_file"));
            self.record_refusal_metric(&refusal);
            return Err(HttpAuthFailure {
                refusal,
                attempted_user: Some(identity.user_id),
            });
        };

        let normalized_header = raw_tenant_header.map(str::trim).filter(|s| !s.is_empty());
        let tenant = match self.resolve_or_verify_tenant(&identity, normalized_header) {
            Ok(t) => t,
            Err(refusal) => {
                self.record_refusal_metric(&refusal);
                return Err(HttpAuthFailure {
                    refusal,
                    attempted_user: Some(identity.user_id),
                });
            }
        };

        self.metrics.succeeded.fetch_add(1, Ordering::Relaxed);
        Ok(HttpAuthGrant {
            identity: Arc::new(identity),
            role,
            password,
            tenant,
            cache_hit,
        })
    }

    fn record_refusal_metric(&self, refusal: &GatewayRefusal) {
        match refusal {
            GatewayRefusal::Rejected(_) => {
                self.metrics.rejected.fetch_add(1, Ordering::Relaxed);
            }
            GatewayRefusal::Refused(_) => {
                self.metrics.refused.fetch_add(1, Ordering::Relaxed);
            }
            GatewayRefusal::Unavailable(_) => {
                self.metrics
                    .provider_unavailable
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn extract_http_credential<H: HttpHeaders + ?Sized>(
        &self,
        headers: &H,
    ) -> Result<(Option<String>, String), (Option<String>, GatewayRefusal)> {
        match self.mode {
            AuthMode::Jwt | AuthMode::Oauth => {
                let token = extract_bearer(headers).ok_or_else(|| {
                    (
                        None,
                        GatewayRefusal::Rejected(
                            "missing or malformed Authorization: Bearer header".to_string(),
                        ),
                    )
                })?;
                Ok((None, token.to_string()))
            }
            AuthMode::ApiKey => {
                let key = header_ci(headers, "x-api-key")
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or_else(|| extract_bearer(headers))
                    .ok_or_else(|| {
                        (
                            None,
                            GatewayRefusal::Rejected(
                                "missing X-API-Key or Authorization: Bearer header".to_string(),
                            ),
                        )
                    })?;
                Ok((None, key.to_string()))
            }
            AuthMode::Ldap => {
                let auth = header_ci(headers, "authorization")
                    .map(str::trim)
                    .ok_or_else(|| {
                        (
                            None,
                            GatewayRefusal::Rejected(
                                "missing Authorization: Basic header".to_string(),
                            ),
                        )
                    })?;
                let Some((scheme, encoded)) = auth.split_once(' ') else {
                    return Err((
                        None,
                        GatewayRefusal::Rejected("malformed Authorization header".to_string()),
                    ));
                };
                if !scheme.eq_ignore_ascii_case("basic") {
                    return Err((
                        None,
                        GatewayRefusal::Rejected(
                            "expected Authorization: Basic scheme for ldap mode".to_string(),
                        ),
                    ));
                }
                use base64::{engine::general_purpose::STANDARD, Engine};
                let decoded = STANDARD.decode(encoded.trim()).map_err(|_| {
                    (
                        None,
                        GatewayRefusal::Rejected("invalid base64 in Basic credentials".to_string()),
                    )
                })?;
                let text = String::from_utf8(decoded).map_err(|_| {
                    (
                        None,
                        GatewayRefusal::Rejected("non-UTF-8 Basic credentials".to_string()),
                    )
                })?;
                let Some((user, pass)) = text.split_once(':') else {
                    return Err((
                        None,
                        GatewayRefusal::Rejected(
                            "Basic credentials missing ':' separator".to_string(),
                        ),
                    ));
                };
                if user.is_empty() || pass.is_empty() {
                    return Err((
                        (!user.is_empty()).then(|| user.to_string()),
                        GatewayRefusal::Rejected("empty username or password".to_string()),
                    ));
                }
                Ok((Some(user.to_string()), pass.to_string()))
            }
            other => Err((
                None,
                GatewayRefusal::Unavailable(format!(
                    "auth.mode = {:?} cannot authenticate HTTP gateway requests",
                    other.as_str()
                )),
            )),
        }
    }

    /// Extract verified X.509 leaf certificate identity (`cert` mode).
    pub fn client_certificate_identity(
        &self,
        leaf_der: Option<&[u8]>,
    ) -> Result<Identity, GatewayRefusal> {
        if self.mode != AuthMode::Cert {
            return Err(GatewayRefusal::Refused(format!(
                "auth.mode = {:?} does not authenticate client certificates",
                self.mode.as_str()
            )));
        }
        let Some(leaf) = leaf_der else {
            return Err(GatewayRefusal::Refused(
                "the client presented no certificate".to_string(),
            ));
        };
        certificate_identity(leaf, self.cert_identity).map_err(GatewayRefusal::Refused)
    }

    /// Select the backend PostgreSQL role for `identity`.
    pub fn select_role(
        &self,
        identity: &Identity,
        startup_user: &str,
    ) -> Result<String, GatewayRefusal> {
        self.roles
            .read()
            .select(identity, startup_user)
            .map_err(GatewayRefusal::Refused)
    }

    /// Enforce `[auth] tenant_binding`:
    /// - `Off`: returns `Ok(startup_tenant.map(str::to_owned))`.
    /// - `Verify`: requires `identity.tenant_id` to equal `startup_tenant`.
    /// - `FromClaim`: requires non-empty `identity.tenant_id` and returns it directly.
    pub fn resolve_or_verify_tenant(
        &self,
        identity: &Identity,
        startup_tenant: Option<&str>,
    ) -> Result<Option<String>, GatewayRefusal> {
        match self.tenant_binding {
            TenantBinding::Off => Ok(startup_tenant.map(str::to_owned)),
            TenantBinding::Verify => match (identity.tenant_id.as_deref(), startup_tenant) {
                (Some(claimed), Some(named)) if !claimed.is_empty() && claimed == named => {
                    Ok(Some(named.to_owned()))
                }
                (None | Some(""), _) => Err(GatewayRefusal::Refused(
                    "the credential names no tenant".to_string(),
                )),
                (Some(_), None) => Err(GatewayRefusal::Refused(
                    "the startup packet names no tenant".to_string(),
                )),
                (Some(claimed), Some(named)) => Err(GatewayRefusal::Refused(format!(
                    "the credential's tenant {claimed:?} is not the startup tenant {named:?}"
                ))),
            },
            TenantBinding::FromClaim => match identity.tenant_id.as_deref() {
                Some(claimed) if !claimed.is_empty() => Ok(Some(claimed.to_owned())),
                _ => Err(GatewayRefusal::Refused(
                    "the credential names no tenant".to_string(),
                )),
            },
        }
    }

    /// Compatibility wrapper verifying `identity.tenant_id` against `startup_tenant`.
    pub fn verify_tenant(
        &self,
        identity: &Identity,
        startup_tenant: Option<&str>,
    ) -> Result<(), GatewayRefusal> {
        self.resolve_or_verify_tenant(identity, startup_tenant)
            .map(|_| ())
    }

    /// Plaintext password of `role` from the active `auth_file`.
    pub fn role_password(&self, role: &str) -> Option<String> {
        self.backend.read().password(role).map(str::to_owned)
    }

    /// Reload only the API key file (`api_key` mode), updating reload counters.
    pub fn reload_api_keys(&self) -> Option<Result<usize, String>> {
        let store = self.handler.as_ref()?.api_key_store()?;
        let res = store.reload();
        match &res {
            Ok(_) => {
                self.metrics.api_key_reloads.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {
                self.metrics
                    .api_key_reload_failures
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        Some(res)
    }

    /// Live `SIGHUP` reload of `auth_file`, `role_map`/`default_role`/`role_selection`,
    /// `api_keys.file`, static JWT keys (`jwks_file` / `hs256_secret_file`), and
    /// `require_tls` / `allow_loopback_plaintext` when `auth.mode == self.mode`.
    pub fn reload(&self, auth: &crate::config::AuthConfig) -> AuthReloadOutcome {
        let mut outcome = AuthReloadOutcome::default();

        match Self::load_backend_and_roles(auth) {
            Ok((new_backend, new_roles)) => {
                *self.backend.write() = Arc::new(new_backend);
                *self.roles.write() = Arc::new(new_roles);
                outcome.auth_file_reloaded = true;
            }
            Err(e) => outcome.errors.push(e),
        }

        if self.mode != AuthMode::Cert {
            self.require_tls.store(auth.require_tls, Ordering::Relaxed);
            self.allow_loopback_plaintext
                .store(auth.allow_loopback_plaintext, Ordering::Relaxed);
        }

        if self.mode == AuthMode::ApiKey {
            if let (Some(api_cfg), Some(store)) = (
                auth.api_keys.as_ref(),
                self.handler.as_ref().and_then(|h| h.api_key_store()),
            ) {
                match store.reload_from(&api_cfg.file) {
                    Ok(n) => {
                        self.metrics.api_key_reloads.fetch_add(1, Ordering::Relaxed);
                        outcome.api_keys_reloaded = Some(n);
                    }
                    Err(e) => {
                        self.metrics
                            .api_key_reload_failures
                            .fetch_add(1, Ordering::Relaxed);
                        outcome.errors.push(e);
                    }
                }
            }
        }

        if self.mode == AuthMode::Jwt {
            if let (Some(jwt), Some(handler)) = (auth.jwt.as_ref(), self.handler.as_ref()) {
                if let Some(validator) = handler.jwt_validator() {
                    if let Some(file) = jwt.jwks_file.as_deref() {
                        match read_file(file, "auth.jwt.jwks_file").and_then(|doc| {
                            validator.load_jwks_json(&doc).map_err(|e| e.to_string())
                        }) {
                            Ok(_) => {
                                handler.clear_cache();
                                outcome.jwt_keys_reloaded = true;
                            }
                            Err(e) => outcome.errors.push(e),
                        }
                    } else if let Some(file) = jwt.hs256_secret_file.as_deref() {
                        match Self::load_validated_hmac_secret(file, &jwt.algorithms) {
                            Ok(secret) => {
                                validator.set_hmac_secret(None, secret.as_bytes());
                                handler.clear_cache();
                                outcome.jwt_keys_reloaded = true;
                            }
                            Err(e) => outcome.errors.push(e),
                        }
                    }
                }
            }
        }

        outcome
    }

    pub fn jwks_refresh_interval(&self) -> Option<Duration> {
        self.jwks_refresh
    }

    /// Force an immediate JWKS fetch (`jwt` mode with `jwks_url`).
    pub async fn refresh_jwks(&self) -> Result<usize, String> {
        let validator = self
            .handler
            .as_ref()
            .and_then(AuthenticationHandler::jwt_validator)
            .ok_or("no JWT validator")?;
        match validator.refresh_jwks().await {
            Ok(()) => {
                self.metrics.jwks_refreshes.fetch_add(1, Ordering::Relaxed);
                Ok(validator.key_count())
            }
            Err(e) => {
                self.metrics
                    .jwks_refresh_failures
                    .fetch_add(1, Ordering::Relaxed);
                Err(e.to_string())
            }
        }
    }

    /// Refresh JWKS only if keys are not yet loaded or `jwks_refresh_interval` elapsed.
    pub async fn refresh_jwks_if_due(&self) -> Result<Option<usize>, String> {
        let validator = self
            .handler
            .as_ref()
            .and_then(AuthenticationHandler::jwt_validator)
            .ok_or("no JWT validator")?;
        match validator.refresh_jwks_if_due().await {
            Ok(true) => {
                self.metrics.jwks_refreshes.fetch_add(1, Ordering::Relaxed);
                Ok(Some(validator.key_count()))
            }
            Ok(false) => Ok(None),
            Err(e) => {
                self.metrics
                    .jwks_refresh_failures
                    .fetch_add(1, Ordering::Relaxed);
                Err(e.to_string())
            }
        }
    }
}

/// Case-insensitive HTTP header lookup over either raw `Name: Value` lines
/// (`[String]` / `Vec<String>`) or pre-parsed `HashMap<String, String>`.
pub trait HttpHeaders {
    fn get_ci(&self, name_lower: &str) -> Option<&str>;
}

impl HttpHeaders for [String] {
    fn get_ci(&self, name_lower: &str) -> Option<&str> {
        self.iter().find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim().eq_ignore_ascii_case(name_lower).then(|| v.trim())
        })
    }
}

impl HttpHeaders for Vec<String> {
    fn get_ci(&self, name_lower: &str) -> Option<&str> {
        self.as_slice().get_ci(name_lower)
    }
}

impl HttpHeaders for HashMap<String, String> {
    fn get_ci(&self, name_lower: &str) -> Option<&str> {
        if let Some(v) = self.get(name_lower) {
            return Some(v.as_str());
        }
        self.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name_lower))
            .map(|(_, v)| v.as_str())
    }
}

fn header_ci<'a, H: HttpHeaders + ?Sized>(headers: &'a H, name_lower: &str) -> Option<&'a str> {
    headers.get_ci(name_lower)
}

fn extract_bearer<H: HttpHeaders + ?Sized>(headers: &H) -> Option<&str> {
    let raw = header_ci(headers, "authorization")?.trim();
    let (scheme, rest) = raw.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") {
        let tok = rest.trim();
        (!tok.is_empty()).then_some(tok)
    } else {
        None
    }
}

#[cfg(feature = "ldap-auth")]
fn ldap_tls_config(ca_path: &str) -> Result<rustls::ClientConfig, String> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::CertificateDer;
    let pem = read_file(ca_path, "auth.ldap.ca_path")?;
    let mut roots = rustls::RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(&pem) {
        let certificate = certificate.map_err(|e| format!("auth.ldap.ca_path {ca_path}: {e}"))?;
        roots
            .add(certificate)
            .map_err(|e| format!("auth.ldap.ca_path {ca_path}: {e}"))?;
    }
    if roots.is_empty() {
        return Err(format!("auth.ldap.ca_path {ca_path} holds no certificate"));
    }
    rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("auth.ldap TLS: {e}"))
        .map(|b| b.with_root_certificates(roots).with_no_client_auth())
}

/// Extract the verified principal from a DER-encoded X.509 leaf certificate
/// using [`super::x509_leaf::parse_x509_leaf`] (zero external X.509 crates).
pub fn certificate_identity(leaf_der: &[u8], field: CertIdentity) -> Result<Identity, String> {
    let parsed = super::x509_leaf::parse_x509_leaf(leaf_der)?;
    let values: &[String] = match field {
        CertIdentity::Cn => &parsed.common_names,
        CertIdentity::SanEmail => &parsed.san_emails,
        CertIdentity::SanDns => &parsed.san_dns_names,
    };
    let what = field.describe();
    let value = match values {
        [one] if !one.is_empty() => one.as_str(),
        [] | [_] => return Err(format!("the client certificate has no {what}")),
        many => {
            return Err(format!(
                "the client certificate has {} {what} values; the identity is ambiguous",
                many.len()
            ));
        }
    };
    let mut identity = Identity::new(value, "cert");
    if field == CertIdentity::SanEmail {
        identity.email = Some(value.to_string());
    }
    identity.claims.insert(
        "subject".to_string(),
        serde_json::Value::String(parsed.subject),
    );
    identity.claims.insert(
        "issuer".to_string(),
        serde_json::Value::String(parsed.issuer),
    );
    Ok(identity)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::CertificateDer;

    fn load_der(name: &str) -> Vec<u8> {
        let path = format!("{}/tests/fixtures/tls/{name}", env!("CARGO_MANIFEST_DIR"));
        let pem = std::fs::read(&path).unwrap();
        CertificateDer::from_pem_slice(&pem)
            .unwrap()
            .as_ref()
            .to_vec()
    }

    #[test]
    fn certificate_identity_extracts_cn_email_dns_and_refuses_missing_or_ambiguous() {
        let alice = load_der("client-alice.pem");
        assert_eq!(
            certificate_identity(&alice, CertIdentity::Cn)
                .unwrap()
                .user_id,
            "alice"
        );
        let email_id = certificate_identity(&alice, CertIdentity::SanEmail).unwrap();
        assert_eq!(email_id.user_id, "alice@example.com");
        assert_eq!(email_id.email.as_deref(), Some("alice@example.com"));
        assert_eq!(
            certificate_identity(&alice, CertIdentity::SanDns)
                .unwrap()
                .user_id,
            "alice.clients.example"
        );

        let multi = load_der("client-multi.pem");
        assert_eq!(
            certificate_identity(&multi, CertIdentity::Cn)
                .unwrap()
                .user_id,
            "bob"
        );
        let ambig = certificate_identity(&multi, CertIdentity::SanEmail).unwrap_err();
        assert!(ambig.contains("ambiguous"), "{ambig}");
        let missing_dns = certificate_identity(&multi, CertIdentity::SanDns).unwrap_err();
        assert!(missing_dns.contains("no"), "{missing_dns}");
    }
}
