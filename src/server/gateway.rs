use super::*;

impl ProxyServer {
    /// The request policies the HTTP, GraphQL and MCP gateways apply (H-06):
    /// the daemon's own rate limiter (with `[rate_limit] key_by`), query
    /// rewriter and circuit breaker, when those are enabled, and, when a
    /// cache runs, the write generations their writes move (C-02,
    /// Sprinter 6a0c6c34d27a).
    pub(super) fn gateway_policy(&self) -> crate::gateway_policy::GatewayPolicy {
        let policy = crate::gateway_policy::GatewayPolicy::default()
            .with_switchover(
                self.state.switchover.gate.clone(),
                self.state.switchover.hold_reads,
                self.state.switchover.release_jitter_ms,
            )
            .with_causal_lsn(
                self.state.latest_primary_lsn.clone(),
                self.state.causal_secret(),
            );
        #[cfg(feature = "rate-limiting")]
        let policy = match self.state.rate_limiter.as_ref() {
            Some(limiter) => policy
                .with_rate_limiter(limiter.clone(), self.config.rate_limit.key_by)
                .with_rate_limit_settings(
                    self.config.rate_limit.unknown_tenant_key.clone(),
                    self.state.latency.clone(),
                    self.state.metrics.rate_limit_concurrency_refused.clone(),
                ),
            None => policy,
        };
        #[cfg(feature = "query-analytics")]
        let policy = match self.state.analytics.as_ref() {
            Some(analytics) => policy.with_analytics(analytics.clone()),
            None => policy,
        };
        #[cfg(feature = "query-rewriting")]
        let policy = match self.state.rewriter.as_ref() {
            Some(rw) => policy.with_rewriter(rw.clone()),
            None => policy,
        };
        #[cfg(feature = "wasm-plugins")]
        let policy = match self.state.plugin_manager.as_ref() {
            Some(pm) => policy.with_plugin_manager(pm.clone()),
            None => policy,
        };
        #[cfg(feature = "circuit-breaker")]
        let policy = match self.state.circuit_breaker.as_ref() {
            Some(cb) => policy.with_circuit_breaker(cb.clone()),
            None => policy,
        };
        // `[multi_tenancy]` active-query caps: the same tenant budgets the
        // PG-wire path takes its permits from (empty unless configured).
        #[cfg(feature = "multi-tenancy")]
        let policy =
            policy.with_tenant_slots(self.state.tenant_slots.clone(), self.state.latency.clone());
        #[cfg(feature = "query-cache")]
        let policy = match self.state.table_generations.as_ref() {
            Some(generations) => policy.with_cache_writes(crate::cache::GatewayWrites::new(
                generations.clone(),
                self.state.query_cache.clone(),
            )),
            None => policy,
        };
        #[cfg(feature = "edge-proxy")]
        let policy =
            if self.config.edge.enabled && self.config.edge.role == crate::edge::EdgeRole::Home {
                policy.with_edge_home(
                    self.state.edge_cache.clone(),
                    self.state.edge_registry.clone(),
                )
            } else {
                policy
            };
        #[cfg(feature = "auth-proxy")]
        let policy = match self.state.auth_gateway.as_ref() {
            Some(gw) => policy.with_auth_gateway(gw.clone()),
            None => policy,
        };
        #[cfg(feature = "anomaly-detection")]
        let policy = policy.with_anomaly_detector(self.state.anomaly_detector.clone());
        let policy = policy.with_hba(self.config.hba.clone());
        let state_for_tls = self.state.clone();
        let policy =
            policy.with_tls_acceptor_loader(move || state_for_tls.tls_acceptor.load_full());
        let backend_tls_mode = self.config.backend_tls_mode();
        let backend_tls_cfg =
            crate::backend::tls::client_config_with_ca(self.config.backend_ca_path())
                .unwrap_or_else(|e| {
                    tracing::warn!(
                        "gateway backend CA load failed, falling back to system roots: {e}"
                    );
                    crate::backend::tls::default_client_config()
                });
        let policy = policy
            .with_backend_tls(backend_tls_mode, backend_tls_cfg.clone())
            .with_route_explainer(self.state.clone());
        let policy = match self.state.mirror.as_ref() {
            Some(mirror) => policy.with_mirror(mirror.clone()),
            None => policy,
        };
        #[cfg(feature = "oads")]
        let policy = policy.with_oads_registry(self.state.oads.load_full());
        if self.config.branch.enabled {
            let mgr = crate::branch::BranchManager::new(self.config.branch.clone())
                .with_tls(backend_tls_mode, backend_tls_cfg);
            policy.with_branch_manager(Arc::new(mgr))
        } else if self.config.mcp.branch_tools_enabled {
            let fallback_db = self
                .config
                .mcp
                .backend_database
                .clone()
                .unwrap_or_else(|| self.config.branch.base_database.clone());
            let bcfg = crate::config::BranchConfig {
                enabled: true,
                backend_host: self.config.mcp.backend_host.clone(),
                backend_port: self.config.mcp.backend_port,
                admin_user: self.config.mcp.backend_user.clone(),
                admin_password: self.config.mcp.backend_password.clone(),
                admin_database: self.config.branch.admin_database.clone(),
                base_database: fallback_db,
                base_branch: self.config.branch.base_branch.clone(),
                route_enabled: self.config.branch.route_enabled,
                route_mode: self.config.branch.route_mode,
                route_allow: self.config.branch.route_allow.clone(),
            };
            let mgr =
                crate::branch::BranchManager::new(bcfg).with_tls(backend_tls_mode, backend_tls_cfg);
            policy.with_branch_manager(Arc::new(mgr))
        } else {
            policy
        }
    }

    /// `[multi_tenancy]` with an HTTP, GraphQL or MCP gateway that has no
    /// `tenant_header` (nor `use_proxy_auth = true` with `tenant_binding = "from_claim"`):
    /// that gateway has no per-request tenant identity, so its requests are not
    /// tenant-filtered. Refused under `strict_config`; a loud warning otherwise.
    /// A gateway with per-request tenant attribution filters every request by row,
    /// so it is refused at startup while a tenant uses schema, database or branch
    /// isolation (W07).
    pub(super) fn check_gateway_tenancy(config: &ProxyConfig) -> Result<()> {
        // W07: a gateway runs every request on its own backend database and
        // search_path, so it can serve a tenant only by its row filter; one
        // with per-request tenant attribution would run a schema-, database- or
        // branch-isolated tenant's requests outside its isolation.
        let from_claim = config.auth.tenant_binding == crate::config::TenantBinding::FromClaim;
        let has_attribution = |tenant_header: &str, use_proxy_auth: bool| -> bool {
            !tenant_header.is_empty() || (use_proxy_auth && from_claim)
        };
        let isolated: Vec<&str> = config
            .multi_tenancy
            .tenant_settings
            .iter()
            .filter(|t| t.isolation != crate::config::TenantIsolation::Row)
            .map(|t| t.id.as_str())
            .collect();
        let attributed: Vec<&str> = [
            (
                "http_gateway",
                config.http_gateway.enabled
                    && has_attribution(
                        &config.http_gateway.tenant_header,
                        config.http_gateway.use_proxy_auth,
                    ),
            ),
            (
                "graphql_gateway",
                config.graphql_gateway.enabled
                    && has_attribution(
                        &config.graphql_gateway.tenant_header,
                        config.graphql_gateway.use_proxy_auth,
                    ),
            ),
            (
                "mcp",
                config.mcp.enabled
                    && has_attribution(&config.mcp.tenant_header, config.mcp.use_proxy_auth),
            ),
        ]
        .into_iter()
        .filter_map(|(name, on)| on.then_some(name))
        .collect();
        if config.multi_tenancy.enabled && !isolated.is_empty() && !attributed.is_empty() {
            return Err(ProxyError::Config(format!(
                "[multi_tenancy] tenants {} use schema, database or branch isolation, which {} \
                 (with a tenant_header) cannot apply: a gateway runs every request on its own \
                 backend database and search_path. Isolate those tenants by row, or remove the \
                 gateways' tenant_header",
                isolated.join(", "),
                attributed.join(", ")
            )));
        }
        let gateways: Vec<&str> = [
            (
                "http_gateway",
                config.http_gateway.enabled
                    && !has_attribution(
                        &config.http_gateway.tenant_header,
                        config.http_gateway.use_proxy_auth,
                    ),
            ),
            (
                "graphql_gateway",
                config.graphql_gateway.enabled
                    && !has_attribution(
                        &config.graphql_gateway.tenant_header,
                        config.graphql_gateway.use_proxy_auth,
                    ),
            ),
            (
                "mcp",
                config.mcp.enabled
                    && !has_attribution(&config.mcp.tenant_header, config.mcp.use_proxy_auth),
            ),
        ]
        .into_iter()
        .filter_map(|(name, unattributed)| unattributed.then_some(name))
        .collect();
        if !config.multi_tenancy.enabled || gateways.is_empty() {
            return Ok(());
        }
        let msg = format!(
            "[multi_tenancy] is enabled together with {} without a tenant_header: those \
             gateways have no per-request tenant identity, so their queries are NOT \
             tenant-filtered (H-06)",
            gateways.join(", ")
        );
        if config.strict_config {
            return Err(ProxyError::Config(format!(
                "{msg}; set tenant_header on each gateway, disable the gateways or \
                 [multi_tenancy], or set strict_config = false to accept it"
            )));
        }
        tracing::warn!("{msg}");
        Ok(())
    }
}
