//! `[auth]` identity modes on the PostgreSQL wire (`jwt`, `oauth`,
//! `api_key`, `ldap`, `cert`).
//!
//! Authenticates the client before any tenant slot, budget, or backend
//! connection is touched:
//! 1. Enforces TLS (`require_tls` / `allow_loopback_plaintext`; `cert` always
//!    requires mTLS).
//! 2. Reads a bounded `PasswordMessage` (`max_credential_bytes`, bounded by
//!    `startup_timeout`) or inspects the rustls-verified leaf certificate.
//! 3. Verifies the credential via [`AuthGateway`], maps the role via
//!    `[[auth.role_map]]`, and resolves or verifies the tenant (`off`,
//!    `verify`, or `from_claim`).

use super::*;
use crate::auth::{AuthGateway, GatewayRefusal, Identity};
use crate::config::TenantBinding;

/// Verified identity login ready for post-auth tenant admission and backend dial.
pub(super) struct GrantedLogin {
    pub(super) identity: Arc<Identity>,
    pub(super) role: String,
    pub(super) password: String,
    /// `Some(tenant_id)` when `tenant_binding = "from_claim"`, `None` otherwise.
    pub(super) claim_tenant: Option<String>,
}

const AUTH_CLEARTEXT_PASSWORD: u32 = 3;

impl ProxyServer {
    /// Authenticate a PG-wire client in `[auth]` identity modes.
    /// Returns `None` if refused (FATAL frame written to `client`) or if the
    /// client disconnected before sending its password.
    pub(super) async fn identity_auth(
        client: &mut ClientStream,
        params: &HashMap<String, String>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        gateway: &AuthGateway,
        error_response_started: &mut bool,
    ) -> Option<GrantedLogin> {
        let counters = &state.metrics.policy.auth;
        let user = params.get("user").map(String::as_str).unwrap_or("");
        let mode = gateway.mode().as_str();

        // (a) Enforce TLS / loopback plaintext policy before asking for credentials.
        if !client.is_tls() && !gateway.allows_plaintext_peer(session.client_addr.ip()) {
            counters.tls_required.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                client = %session.client_addr,
                %user,
                mode,
                "plaintext connection refused: [auth] requires TLS"
            );
            Self::refuse_login(
                client,
                "28000",
                "this server requires a TLS-encrypted connection",
                error_response_started,
            )
            .await;
            return None;
        }

        // (b, c) Read and verify credential (or verified leaf X.509 certificate).
        let verified = if gateway.mode().reads_credential() {
            let read_res = tokio::time::timeout(
                state.limits.startup_timeout,
                Self::read_credential(client, gateway.max_credential_bytes()),
            )
            .await;
            let secret = match read_res {
                Err(_) => {
                    tracing::debug!(client = %session.client_addr, %user, mode, "credential read timed out");
                    return None;
                }
                Ok(Ok(Some(secret))) => secret,
                Ok(Ok(None)) => return None,
                Ok(Err(why)) => {
                    counters.protocol_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::info!(
                        client = %session.client_addr,
                        %user,
                        mode,
                        error = %why,
                        "invalid password message"
                    );
                    Self::refuse_login(
                        client,
                        "08P01",
                        "invalid password packet",
                        error_response_started,
                    )
                    .await;
                    return None;
                }
            };
            counters.attempts.fetch_add(1, Ordering::Relaxed);
            gateway.verify_credential(user, &secret).await
        } else {
            counters.attempts.fetch_add(1, Ordering::Relaxed);
            gateway.client_certificate_identity(client.peer_leaf_certificate())
        };

        let identity = match verified {
            Ok(identity) => identity,
            Err(refusal) => {
                Self::refuse_identity(
                    client,
                    session,
                    state,
                    user,
                    mode,
                    &refusal,
                    error_response_started,
                )
                .await;
                return None;
            }
        };

        // Record successful auth once here so any prior `(user, ip)` failure window clears.
        Self::record_auth_outcome(state, user, session, true);

        // (d) Select role, (e) enforce tenant binding (`off` | `verify` | `from_claim`),
        // and verify role password exists in `auth_file`.
        let startup_tenant = if state.tenant_slots.has_configured_tenants() {
            state
                .tenant_slots
                .configured_tenant_of(params)
                .or_else(|| state.tenant_slots.identify(params).map(|p| p.id()))
        } else {
            state.tenant_slots.raw_startup_tenant(params)
        };

        let admitted = gateway
            .select_role(&identity, user)
            .and_then(|role| {
                gateway
                    .resolve_or_verify_tenant(&identity, startup_tenant)
                    .and_then(|resolved_tenant| {
                        if gateway.tenant_binding() == TenantBinding::FromClaim {
                            if let Some(ref tid) = resolved_tenant {
                                if state.tenant_slots.has_configured_tenants()
                                    && state.tenant_slots.plan_for_id(tid).is_none()
                                    && (config.multi_tenancy.unknown_tenant
                                        == crate::config::UnknownTenantPolicy::Refuse
                                        || state.tenant_slots.has_non_row_tenants())
                                {
                                    return Err(GatewayRefusal::Refused(format!(
                                        "credential tenant {tid:?} is not a configured tenant"
                                    )));
                                }
                            }
                        }
                        Ok((role, resolved_tenant))
                    })
            })
            .and_then(
                |(role, resolved_tenant)| match gateway.role_password(&role) {
                    Some(password) => Ok((role, password, resolved_tenant)),
                    None => Err(GatewayRefusal::Refused(format!(
                        "role {role:?} has no password in auth_file"
                    ))),
                },
            );

        let (role, password, resolved_tenant) = match admitted {
            Ok(ok) => ok,
            Err(refusal) => {
                tracing::info!(
                    identity = %identity.user_id,
                    "verified identity refused a login"
                );
                Self::refuse_identity(
                    client,
                    session,
                    state,
                    user,
                    mode,
                    &refusal,
                    error_response_started,
                )
                .await;
                return None;
            }
        };

        let claim_tenant = (gateway.tenant_binding() == TenantBinding::FromClaim)
            .then_some(resolved_tenant)
            .flatten();

        counters.succeeded.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(
            identity = %identity.user_id,
            %role,
            mode,
            client = %session.client_addr,
            "client authenticated by proxy identity gateway"
        );
        Some(GrantedLogin {
            identity: Arc::new(identity),
            role,
            password,
            claim_tenant,
        })
    }

    /// Prompt with `AuthenticationCleartextPassword` and read one bounded
    /// NUL-terminated UTF-8 `PasswordMessage`.
    pub(super) async fn read_credential(
        client: &mut ClientStream,
        max_bytes: usize,
    ) -> std::result::Result<Option<String>, String> {
        Self::write_auth_frame(client, &AUTH_CLEARTEXT_PASSWORD.to_be_bytes()).await?;
        let mut header = [0u8; 5];
        match client.read(&mut header[..1]).await {
            Ok(0) => return Ok(None),
            Ok(_) => {}
            Err(e) => return Err(format!("client read: {e}")),
        }
        client
            .read_exact(&mut header[1..])
            .await
            .map_err(|e| format!("client read: {e}"))?;
        if header[0] != b'p' {
            return Err(format!(
                "expected a password message, got message type {:?}",
                header[0] as char
            ));
        }
        let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let Some(body_len) = length.checked_sub(4).filter(|n| *n >= 1) else {
            return Err(format!("password message length {length} is too short"));
        };
        if body_len > max_bytes {
            return Err(format!(
                "password message of {body_len} bytes exceeds max_credential_bytes = {max_bytes}"
            ));
        }
        let mut body = vec![0u8; body_len];
        client
            .read_exact(&mut body)
            .await
            .map_err(|e| format!("client read: {e}"))?;
        if body.pop() != Some(0) || body.contains(&0) {
            return Err("the password message is not one NUL-terminated string".to_string());
        }
        String::from_utf8(body)
            .map(Some)
            .map_err(|_| "the password is not UTF-8".to_string())
    }

    async fn refuse_identity(
        client: &mut ClientStream,
        session: &ClientSession,
        state: &ServerState,
        user: &str,
        mode: &str,
        refusal: &GatewayRefusal,
        error_response_started: &mut bool,
    ) {
        let counters = &state.metrics.policy.auth;
        let (code, message) = match refusal {
            GatewayRefusal::Rejected(why) => {
                counters.rejected.fetch_add(1, Ordering::Relaxed);
                Self::record_auth_outcome(state, user, session, false);
                tracing::info!(
                    client = %session.client_addr,
                    %user,
                    mode,
                    reason = %why,
                    "credential rejected"
                );
                (
                    "28P01",
                    format!("authentication failed for user \"{user}\""),
                )
            }
            GatewayRefusal::Unavailable(why) => {
                counters
                    .provider_unavailable
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    client = %session.client_addr,
                    %user,
                    mode,
                    reason = %why,
                    "identity provider unavailable"
                );
                (
                    "57P03",
                    "the authentication service is not available".to_string(),
                )
            }
            GatewayRefusal::Refused(why) => {
                counters.refused.fetch_add(1, Ordering::Relaxed);
                tracing::info!(
                    client = %session.client_addr,
                    %user,
                    mode,
                    reason = %why,
                    "login refused"
                );
                ("28000", "login refused".to_string())
            }
        };
        Self::refuse_login(client, code, &message, error_response_started).await;
    }

    pub(super) async fn refuse_login(
        client: &mut ClientStream,
        code: &str,
        message: &str,
        error_response_started: &mut bool,
    ) {
        let frame = Self::create_fatal_response(code, message);
        *error_response_started = true;
        let _ = client.write_all(&frame).await;
    }

    /// Store the verified identity on `session` and bind `[rate_limit]` user/tenant keys.
    pub(super) fn adopt_identity(
        session: &ClientSession,
        config: &ProxyConfig,
        identity: Arc<Identity>,
        claim_tenant: Option<&str>,
    ) {
        let _ = session.auth_identity.set(identity);
        #[cfg(feature = "rate-limiting")]
        match config.rate_limit.key_by {
            crate::config::RateLimitKeyBy::User => {
                if let Some(id) = session.auth_identity.get() {
                    let _ = session
                        .rate_limit_key
                        .set(crate::rate_limit::CachedLimiterKey::new(
                            crate::rate_limit::LimiterKey::User(id.user_id.clone()),
                        ));
                }
            }
            crate::config::RateLimitKeyBy::Tenant => {
                if let Some(tid) = claim_tenant {
                    let _ = session
                        .rate_limit_key
                        .set(crate::rate_limit::CachedLimiterKey::new(
                            crate::rate_limit::LimiterKey::Tenant(tid.to_string()),
                        ));
                }
            }
            _ => {}
        }
        #[cfg(not(feature = "rate-limiting"))]
        let _ = (config, claim_tenant);
    }

    #[cfg(feature = "wasm-plugins")]
    pub(super) fn plugin_identity_of(identity: &Identity, role: &str) -> crate::plugins::Identity {
        let mut claims: HashMap<String, String> = identity
            .claims
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
            .collect();
        claims.insert("auth_method".to_string(), identity.auth_method.clone());
        claims.insert("backend_role".to_string(), role.to_string());
        if let Some(email) = &identity.email {
            claims.insert("email".to_string(), email.clone());
        }
        if !identity.groups.is_empty() {
            claims.insert("groups".to_string(), identity.groups.join(","));
        }
        crate::plugins::Identity {
            user_id: identity.user_id.clone(),
            username: identity.user_id.clone(),
            roles: identity.roles.clone(),
            tenant_id: identity.tenant_id.clone(),
            claims,
        }
    }

    /// Periodically refresh `jwks_url` in the background (`jwt` mode).
    pub(super) fn spawn_jwks_refresher(&self) -> Option<tokio::task::JoinHandle<()>> {
        let gateway = self.state.auth_gateway.clone()?;
        let every = gateway.jwks_refresh_interval()?;
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(every);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        match gateway.refresh_jwks_if_due().await {
                            Ok(Some(keys)) => tracing::debug!(keys, "JWKS refreshed"),
                            Ok(None) => {}
                            Err(e) => tracing::warn!(error = %e, "JWKS refresh failed; keeping current keys"),
                        }
                    }
                    _ = shutdown_rx.recv() => break,
                }
            }
        }))
    }
}
