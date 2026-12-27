//! GraphQL-to-SQL gateway — HTTP listener.
//!
//! Exposes a GraphQL endpoint (`POST` with `{"query": "...", "variables": {...}, "operationName": "..."}`
//! plus `GET /graphql/sdl` or `?sdl`), backed by `src/catalog::discover_catalog`,
//! `GatewayPolicy`, and `GatewayResultCache`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncWriteExt, BufReader};

use crate::backend::{tls::default_client_config, BackendConfig, TlsMode};
use crate::catalog::{
    discover_catalog, CatalogError, CatalogParts, CatalogScope, CatalogTable, RelationKinds,
    UnsupportedTracker,
};
use crate::config::GraphqlGatewayConfig;
use crate::graphql::config::CachingConfig;
use crate::graphql::introspector::{ColumnDefinition, ForeignKeyDefinition, TableDefinition};
use crate::graphql::{GraphQLConfig, GraphQLEngine, GraphQLRequest};
use crate::http_gateway::ResponseWriter;
use crate::{ProxyError, Result};

const UNSUPPORTED_TTL: Duration = Duration::from_secs(300);

pub struct GraphqlGateway {
    config: Arc<GraphqlGatewayConfig>,
    engine: Arc<GraphQLEngine>,
    admission: Arc<tokio::sync::Semaphore>,
    policy: crate::gateway_policy::SharedGatewayPolicy,
    drain: crate::gateway_drain::GatewayDrain,
}

impl GraphqlGateway {
    pub fn new(config: GraphqlGatewayConfig, pool: crate::gateway_pool::SharedBackendPool) -> Self {
        let tabledefs = Self::listed_tables(&config);
        let engine = GraphQLEngine::from_tables_with_mode(
            Self::engine_config(&config),
            &tabledefs,
            config.read_only,
        )
        .with_backend(Self::backend_config(&config, "heliosproxy-graphql", None))
        .with_pool(pool)
        .with_result_caps(config.max_result_rows, config.max_result_bytes);
        let admission = Arc::new(tokio::sync::Semaphore::new(config.max_concurrent_requests));

        Self {
            config: Arc::new(config),
            engine: Arc::new(engine),
            admission,
            policy: Arc::new(crate::gateway_policy::GatewayPolicy::default()),
            drain: crate::gateway_drain::GatewayDrain::new(),
        }
    }

    /// Take part in the daemon's shutdown drain.
    pub fn with_drain(mut self, drain: crate::gateway_drain::GatewayDrain) -> Self {
        self.drain = drain;
        self
    }

    fn engine_config(config: &GraphqlGatewayConfig) -> GraphQLConfig {
        GraphQLConfig {
            caching: CachingConfig {
                enabled: config.cache_enabled,
                default_ttl: Duration::from_secs(config.cache_ttl_secs.max(1)),
                cache_parsed_queries: config.parsed_query_cache_entries > 0,
                max_cached_queries: config.parsed_query_cache_entries,
                type_ttls: std::collections::HashMap::new(),
            },
            ..GraphQLConfig::default()
        }
    }

    fn backend_config(
        config: &GraphqlGatewayConfig,
        application: &str,
        policy: Option<&crate::gateway_policy::GatewayPolicy>,
    ) -> BackendConfig {
        let (tls_mode, tls_config) = match policy {
            Some(p) => p.backend_tls(),
            None => (TlsMode::Disable, default_client_config()),
        };
        BackendConfig {
            host: config.backend_host.clone(),
            port: config.backend_port,
            user: config.backend_user.clone(),
            password: config.backend_password.clone(),
            database: config.backend_database.clone(),
            application_name: Some(application.to_string()),
            tls_mode,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_millis(config.query_timeout_ms),
            tls_config,
        }
    }

    /// Configured tables before catalog introspection (`String` columns, `id` PK).
    pub fn listed_tables(config: &GraphqlGatewayConfig) -> Vec<TableDefinition> {
        config
            .tables
            .iter()
            .map(|t| {
                let (schema, name) = split_table_name(&t.name);
                TableDefinition {
                    name: name.to_string(),
                    schema: schema.unwrap_or_default().to_string(),
                    columns: t.columns.iter().map(|c| text_column(c)).collect(),
                    foreign_keys: Vec::new(),
                }
            })
            .collect()
    }

    /// Build typed [`TableDefinition`]s from `catalog`, strictly exposing
    /// configured `[[graphql_gateway.tables]]` (`expose_all_columns = false` default)
    /// and deriving single-column FKs between exposed tables/columns.
    pub fn tables_from_catalog(
        config: &GraphqlGatewayConfig,
        catalog: &[CatalogTable],
    ) -> (Vec<TableDefinition>, Vec<String>) {
        let mut warnings = Vec::new();
        let found: Vec<Option<&CatalogTable>> = config
            .tables
            .iter()
            .map(|t| {
                let (schema, name) = split_table_name(&t.name);
                catalog
                    .iter()
                    .find(|c| {
                        c.name.eq_ignore_ascii_case(name)
                            && schema.is_none_or(|s| c.schema.eq_ignore_ascii_case(s))
                    })
                    .or_else(|| {
                        let plural = plural_table_candidate(name)?;
                        catalog.iter().find(|c| {
                            c.name.eq_ignore_ascii_case(&plural)
                                && schema.is_none_or(|s| c.schema.eq_ignore_ascii_case(s))
                        })
                    })
            })
            .collect();
        let mut tables: Vec<TableDefinition> = Vec::with_capacity(config.tables.len());
        for (listed, entry) in config.tables.iter().zip(&found) {
            let Some(entry) = entry else {
                warnings.push(format!(
                    "graphql_gateway: table {:?} is not in the backend's catalog; its listed \
                     columns stay String",
                    listed.name
                ));
                let (schema, name) = split_table_name(&listed.name);
                tables.push(TableDefinition {
                    name: name.to_string(),
                    schema: schema.unwrap_or_default().to_string(),
                    columns: listed.columns.iter().map(|c| text_column(c)).collect(),
                    foreign_keys: Vec::new(),
                });
                continue;
            };
            let typed = |c: &crate::catalog::CatalogColumn| ColumnDefinition {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: !c.not_null,
                is_primary_key: c.primary_key,
                has_default: c.has_default,
            };
            let columns: Vec<ColumnDefinition> = if listed.columns.is_empty()
                && config.expose_all_columns
            {
                entry.columns.iter().map(typed).collect()
            } else {
                listed
                    .columns
                    .iter()
                    .map(|name| {
                        let column = entry.columns.iter().find(|c| c.name == *name).or_else(|| {
                            entry
                                .columns
                                .iter()
                                .find(|c| c.name.eq_ignore_ascii_case(name))
                        });
                        match column {
                            Some(c) => typed(c),
                            None => {
                                warnings.push(format!(
                                    "graphql_gateway: column {name:?} of {:?} is not in the \
                                     backend's catalog; it stays String",
                                    listed.name
                                ));
                                text_column(name)
                            }
                        }
                    })
                    .collect()
            };
            tables.push(TableDefinition {
                name: entry.name.clone(),
                schema: entry.schema.clone(),
                columns,
                foreign_keys: Vec::new(),
            });
        }

        for (i, entry) in found.iter().enumerate() {
            let Some(entry) = entry else { continue };
            for fk in &entry.foreign_keys {
                let ([column], [ref_column]) = (fk.columns.as_slice(), fk.ref_columns.as_slice())
                else {
                    continue;
                };
                let Some(target) = found.iter().position(|t| {
                    t.is_some_and(|t| t.schema == fk.ref_schema && t.name == fk.ref_table)
                }) else {
                    continue;
                };
                let exposed =
                    |table: &TableDefinition, c: &str| table.columns.iter().any(|x| x.name == c);
                if !exposed(&tables[i], column) || !exposed(&tables[target], ref_column) {
                    continue;
                }
                let name = column
                    .strip_suffix("_id")
                    .filter(|base| !base.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("{column}_ref"));
                let taken = tables[i].columns.iter().any(|c| c.name == name)
                    || tables[i].foreign_keys.iter().any(|f| f.name == name);
                if taken {
                    warnings.push(format!(
                        "graphql_gateway: foreign key {:?} of {:?} is not a field: its name \
                         {name:?} is taken",
                        fk.name, entry.name
                    ));
                    continue;
                }
                let referenced = tables[target].name.clone();
                tables[i].foreign_keys.push(ForeignKeyDefinition::new(
                    name,
                    column.clone(),
                    referenced,
                    ref_column.clone(),
                ));
            }
        }
        (tables, warnings)
    }

    /// Introspect configured tables via `src/catalog::discover_catalog`.
    pub async fn introspect(
        config: &GraphqlGatewayConfig,
    ) -> std::result::Result<(Vec<TableDefinition>, Vec<String>), String> {
        Self::introspect_catalog(config, None)
            .await
            .map_err(|e| e.to_string())
    }

    async fn introspect_catalog(
        config: &GraphqlGatewayConfig,
        policy: Option<&crate::gateway_policy::GatewayPolicy>,
    ) -> std::result::Result<(Vec<TableDefinition>, Vec<String>), CatalogError> {
        let bcfg = Self::backend_config(config, "heliosproxy-graphql-introspect", policy);
        let mut client = crate::backend::BackendClient::connect(&bcfg).await?;
        let mut names: Vec<String> = Vec::with_capacity(config.tables.len() * 2);
        for t in &config.tables {
            names.push(t.name.clone());
            let (schema, table) = split_table_name(&t.name);
            if let Some(plural) = plural_table_candidate(table) {
                let candidate = match schema {
                    Some(s) => format!("{s}.{plural}"),
                    None => plural,
                };
                if !names.iter().any(|n| n.eq_ignore_ascii_case(&candidate)) {
                    names.push(candidate);
                }
            }
        }
        let snapshot = discover_catalog(
            &mut client,
            CatalogScope::Tables(&names),
            RelationKinds::StoredAndViews,
            CatalogParts::ALL,
            names.len().max(1),
        )
        .await;
        client.close().await;
        let snapshot = snapshot?;
        Ok(Self::tables_from_catalog(config, &snapshot.tables))
    }

    /// Attach [`crate::gateway_cache::GatewayResultCache`].
    #[cfg(feature = "query-cache")]
    pub fn with_result_cache(
        mut self,
        cache: Option<crate::gateway_cache::GatewayResultCache>,
    ) -> Self {
        if let (Some(cache), Some(engine)) = (cache, Arc::get_mut(&mut self.engine)) {
            engine.set_result_cache(cache);
        }
        self
    }

    /// Apply PG-wire request policies (`rate_limit`, `rewrite`, `circuit_breaker`,
    /// `multi_tenancy`, `hba`, `tls`, `anomaly`).
    pub fn with_policy(mut self, policy: crate::gateway_policy::SharedGatewayPolicy) -> Self {
        if let Some(engine) = Arc::get_mut(&mut self.engine) {
            engine.set_policy(policy.clone());
        }
        self.policy = policy;
        self
    }

    fn spawn_introspection(&self) -> Option<tokio::task::JoinHandle<()>> {
        if !self.config.introspect || self.config.tables.is_empty() {
            return None;
        }
        let config = self.config.clone();
        let engine = self.engine.clone();
        let policy = self.policy.clone();
        let drain = self.drain.clone();
        Some(tokio::spawn(async move {
            let mut reported: std::collections::HashSet<String> = std::collections::HashSet::new();
            let unsupported: UnsupportedTracker<String> =
                UnsupportedTracker::new(UNSUPPORTED_TTL, 16);
            let backend_key = format!("{}:{}", config.backend_host, config.backend_port);
            #[cfg(feature = "query-cache")]
            let mut last_gen = policy
                .table_generations()
                .map_or(0, |g| g.global_generation());
            #[cfg(not(feature = "query-cache"))]
            let last_gen = 0u64;

            loop {
                let now = Instant::now();
                #[cfg(feature = "query-cache")]
                let cur_epoch = policy
                    .table_generations()
                    .map_or(0, |g| g.global_generation());
                #[cfg(not(feature = "query-cache"))]
                let cur_epoch = last_gen;

                if !unsupported.is_unsupported(&backend_key, cur_epoch, now) {
                    match Self::introspect_catalog(&config, Some(&policy)).await {
                        Ok((tables, warnings)) => {
                            unsupported.clear_key(&backend_key);
                            for warning in warnings {
                                if reported.insert(warning.clone()) {
                                    tracing::warn!("{warning}");
                                }
                            }
                            engine.set_tables(&tables);
                            tracing::info!(
                                tables = tables.len(),
                                generation = engine.generation(),
                                "GraphQL gateway: schema introspected"
                            );
                        }
                        Err(CatalogError::Unsupported(u)) => {
                            if unsupported.record(
                                backend_key.clone(),
                                cur_epoch,
                                Instant::now(),
                                u.to_string(),
                            ) {
                                tracing::warn!(
                                    backend = %backend_key,
                                    reason = %u,
                                    "GraphQL gateway: backend does not support PostgreSQL system catalogs; keeping static schema"
                                );
                            }
                        }
                        Err(reason) => {
                            tracing::warn!(
                                %reason,
                                "GraphQL gateway: introspection failed; keeping current schema"
                            );
                        }
                    }
                }

                #[cfg(feature = "query-cache")]
                let gens = policy.table_generations().cloned();

                if config.introspect_refresh_secs == 0 {
                    #[cfg(feature = "query-cache")]
                    {
                        let Some(g) = gens else {
                            return;
                        };
                        tokio::select! {
                            next = g.global_advanced(last_gen) => {
                                last_gen = next;
                            }
                            () = drain.closed() => return,
                        }
                        continue;
                    }
                    #[cfg(not(feature = "query-cache"))]
                    return;
                }

                #[cfg(feature = "query-cache")]
                match gens {
                    Some(g) => {
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(config.introspect_refresh_secs)) => {}
                            next = g.global_advanced(last_gen) => {
                                last_gen = next;
                            }
                            () = drain.closed() => return,
                        }
                    }
                    None => {
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(config.introspect_refresh_secs)) => {}
                            () = drain.closed() => return,
                        }
                    }
                }
                #[cfg(not(feature = "query-cache"))]
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(config.introspect_refresh_secs)) => {}
                    () = drain.closed() => return,
                }
            }
        }))
    }

    pub async fn run(self) -> Result<()> {
        let listener = crate::server::bind_reuseport(&self.config.listen_address).map_err(|e| {
            ProxyError::Network(format!(
                "GraphQL gateway bind {}: {}",
                self.config.listen_address, e
            ))
        })?;
        tracing::info!(
            addr = %self.config.listen_address,
            tls = self.config.use_proxy_tls,
            "GraphQL gateway listening (SO_REUSEPORT)"
        );
        let _introspection = self.spawn_introspection();
        let config = self.config.clone();
        let engine = self.engine.clone();
        let admission = self.admission.clone();
        let policy = self.policy.clone();
        let drain = self.drain.clone();
        let accept_errors = crate::accept::AcceptErrors::new("GraphQL gateway");
        loop {
            let accepted = tokio::select! {
                biased;
                () = drain.closed() => {
                    tracing::info!(addr = %config.listen_address, "GraphQL gateway draining: listener closed");
                    return Ok(());
                }
                accepted = listener.accept() => accepted,
            };
            let (stream, peer) = match accepted {
                Ok(x) => x,
                Err(e) => {
                    accept_errors.settle(&e).await;
                    continue;
                }
            };
            let in_flight = drain.track();
            let config = config.clone();
            let engine = engine.clone();
            let admission = admission.clone();
            let policy = policy.clone();
            tokio::spawn(async move {
                let _in_flight = in_flight;
                if let Err(e) =
                    Self::handle_with(stream, Some(peer.ip()), config, engine, admission, policy)
                        .await
                {
                    tracing::debug!(%peer, "GraphQL gateway error: {}", e);
                }
            });
        }
    }

    /// Run `sql` through the engine's statement path (tests).
    #[cfg(test)]
    pub(crate) async fn execute_sql_for_test(
        &self,
        sql: &str,
    ) -> std::result::Result<(), crate::graphql::GraphQLError> {
        self.engine.execute_sql_for_test(sql).await
    }

    /// [`Self::handle_with`] with this gateway's attached policy (tests).
    #[cfg(test)]
    pub(crate) async fn handle_for_test(
        &self,
        stream: tokio::net::TcpStream,
        peer: Option<std::net::IpAddr>,
    ) -> Result<()> {
        Self::handle_with(
            stream,
            peer,
            self.config.clone(),
            self.engine.clone(),
            self.admission.clone(),
            self.policy.clone(),
        )
        .await
    }

    /// [`Self::handle_with`] with no request policies (tests).
    #[cfg(test)]
    async fn handle(
        stream: tokio::net::TcpStream,
        cfg: Arc<GraphqlGatewayConfig>,
        engine: Arc<GraphQLEngine>,
        admission: Arc<tokio::sync::Semaphore>,
    ) -> Result<()> {
        let policy = Arc::new(crate::gateway_policy::GatewayPolicy::default());
        Self::handle_with(stream, None, cfg, engine, admission, policy).await
    }

    async fn handle_with(
        stream: tokio::net::TcpStream,
        peer: Option<std::net::IpAddr>,
        cfg: Arc<GraphqlGatewayConfig>,
        engine: Arc<GraphQLEngine>,
        admission: Arc<tokio::sync::Semaphore>,
        policy: crate::gateway_policy::SharedGatewayPolicy,
    ) -> Result<()> {
        use crate::http_util;
        let client_stream =
            http_util::accept_gateway_stream(stream, cfg.use_proxy_tls, &policy).await?;
        let (reader, writer) = tokio::io::split(client_stream);
        let mut writer = ResponseWriter::new(writer);
        let mut reader = BufReader::new(reader);

        let deadline = tokio::time::Instant::now() + http_util::HTTP_READ_TIMEOUT;
        let head = match http_util::read_head(&mut reader, deadline).await {
            Ok(h) => h,
            Err(_) => return Ok(()),
        };
        let method = head.method.as_str();
        let path = head.path.as_str();

        if method == "GET" && (path == "/health" || path == "/") {
            return Self::respond(&mut writer, 200, &json!({"status":"ok"})).await;
        }
        // A port probe connects and sends nothing.
        #[cfg(feature = "observability")]
        if !method.is_empty() {
            writer.span =
                crate::observability::request_span("graphql_gateway.query", &head.headers);
        }
        let (effective_user, backend_auth, tenant) = if cfg.use_proxy_auth {
            match policy
                .authenticate_http(&head.headers, peer, &cfg.tenant_header)
                .await
            {
                Ok((auth, resolved_tenant)) => (
                    auth.user_id,
                    Some((auth.role, auth.password)),
                    resolved_tenant,
                ),
                Err(crate::gateway_policy::GatewayHttpAuthError::Unauthorized) => {
                    return Self::respond(&mut writer, 401, &json!({"error":"unauthorized"})).await;
                }
                Err(crate::gateway_policy::GatewayHttpAuthError::Forbidden(msg)) => {
                    return Self::respond(&mut writer, 403, &json!({"errors":[{"message": msg}]}))
                        .await;
                }
                Err(crate::gateway_policy::GatewayHttpAuthError::Unavailable(msg)) => {
                    return Self::respond(&mut writer, 503, &json!({"errors":[{"message": msg}]}))
                        .await;
                }
            }
        } else {
            let authorized = match cfg.auth_token.as_ref() {
                None => true,
                Some(tok) => head
                    .header("authorization")
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .map(|got| http_util::constant_time_eq_str(got, tok))
                    .unwrap_or(false),
            };
            if !authorized {
                policy.record_auth_outcome("", peer, false);
                return Self::respond(&mut writer, 401, &json!({"error":"unauthorized"})).await;
            }
            let tenant = match policy.request_tenant(|name| head.header(name)) {
                Ok(t) => t,
                Err(denied) => {
                    return Self::respond(
                        &mut writer,
                        denied.http_status(),
                        &json!({"errors":[{"message": denied.to_string()}]}),
                    )
                    .await
                }
            };
            (cfg.backend_user.clone(), None, tenant)
        };
        #[cfg(feature = "observability")]
        if let Some(span) = &mut writer.span {
            span.set_attribute("user", &effective_user);
        }

        if let Err(denied) = policy.check_hba(
            cfg.enforce_hba,
            peer,
            &effective_user,
            cfg.backend_database.as_deref(),
        ) {
            return Self::respond(
                &mut writer,
                denied.http_status(),
                &json!({"errors":[{"message": denied.to_string()}]}),
            )
            .await;
        }

        // `GET /graphql/sdl`, `GET /sdl`, or `GET ...?sdl` returns SDL text.
        if method == "GET" && is_sdl_request(path) {
            let sdl = engine.generate_sdl();
            return Self::respond_sdl(&mut writer, &sdl).await;
        }

        let min_lsn = match policy.request_min_lsn(|name| head.header(name)) {
            Ok(v) => v,
            Err(err) => {
                return Self::respond(
                    &mut writer,
                    400,
                    &json!({"errors":[{"message": err.to_string()}]}),
                )
                .await;
            }
        };
        if method != "POST" {
            return Self::respond(
                &mut writer,
                405,
                &json!({"error":"use POST with a GraphQL query"}),
            )
            .await;
        }
        if head.content_length > http_util::MAX_HTTP_BODY_BYTES {
            return Self::respond(&mut writer, 413, &json!({"error":"request body too large"}))
                .await;
        }

        let body_buf = match http_util::read_body(&mut reader, head.content_length, deadline).await
        {
            Ok(b) => b,
            Err(_) => return Ok(()),
        };
        let req: Value = match serde_json::from_slice(&body_buf) {
            Ok(v) => v,
            Err(e) => {
                return Self::respond(
                    &mut writer,
                    400,
                    &json!({"errors":[{"message": format!("invalid JSON: {}", e)}]}),
                )
                .await
            }
        };
        let gql_request = match GraphQLRequest::from_json_body(&req) {
            Ok(r) => r,
            Err(e) => {
                return Self::respond(
                    &mut writer,
                    400,
                    &json!({"errors":[{"message": e.to_string()}]}),
                )
                .await;
            }
        };

        let _permit = match admission.try_acquire() {
            Ok(p) => p,
            Err(_) => return Self::respond_busy(&mut writer).await,
        };

        // SQL-executing GraphQL requests pass through the unified admission
        // pipeline (`src/server/admission.rs`) inside `GraphQLEngine::run_statement`
        // (anomaly -> plugins -> rewrite -> tenant filter -> rate limit on final
        // SQL). Only non-SQL requests (e.g. introspection or validation errors)
        // check the rate limiter here so requests are never double-charged.
        let has_sql = engine.preview_sql(&gql_request).is_some();
        let _rate_guard = if has_sql {
            crate::gateway_policy::GatewayGuard::default()
        } else {
            let who = crate::gateway_policy::RequestIdentity {
                peer,
                user: &effective_user,
                database: cfg.backend_database.as_deref(),
                tenant: tenant.as_ref(),
                sql: None,
            };
            match policy.admit_request_guarded(who).await {
                Ok(guard) => guard,
                Err(denied) => {
                    return Self::respond(
                        &mut writer,
                        denied.http_status(),
                        &json!({"errors":[{"message": denied.to_string()}]}),
                    )
                    .await;
                }
            }
        };

        let _query_permit = match policy.admit_tenant_query(tenant.as_ref()).await {
            Ok(p) => p,
            Err(denied) => {
                return Self::respond(
                    &mut writer,
                    denied.http_status(),
                    &json!({"errors":[{"message": denied.to_string()}]}),
                )
                .await
            }
        };

        let mut context = crate::graphql::ExecutionContext {
            user_id: Some(effective_user),
            ..Default::default()
        };
        if cfg.use_proxy_auth {
            if let Some((ref role, _)) = backend_auth {
                context.roles.push(role.clone());
            }
        }
        if let Some(t) = tenant {
            context
                .metadata
                .insert(crate::gateway_policy::TENANT_METADATA_KEY.to_string(), t.0);
        }
        if let Some(lsn) = min_lsn {
            context.metadata.insert(
                crate::graphql::engine::MIN_LSN_METADATA_KEY.to_string(),
                lsn.to_string(),
            );
        }

        let response = engine
            .execute_gateway_request(gql_request, context, backend_auth, peer)
            .await;
        #[cfg(feature = "observability")]
        if let (Some(span), Some(e)) = (&mut writer.span, response.errors.iter().flatten().next()) {
            span.fail(format!("GraphQL error {:?}", e.code));
        }
        let has_non_null_data = match &response.data {
            Some(Value::Object(map)) => map.values().any(|v| !v.is_null()),
            Some(v) => !v.is_null(),
            None => false,
        };
        let http_status = if !has_non_null_data {
            match response.errors.as_deref() {
                Some(errs)
                    if errs
                        .iter()
                        .any(|e| matches!(e.code, crate::graphql::ErrorCode::RateLimited)) =>
                {
                    429
                }
                Some(errs)
                    if errs
                        .iter()
                        .any(|e| matches!(e.code, crate::graphql::ErrorCode::Forbidden)) =>
                {
                    403
                }
                _ => 200,
            }
        } else {
            200
        };
        let errors = response.errors.map(|errs| {
            errs.iter()
                .map(|e| {
                    if matches!(e.code, crate::graphql::ErrorCode::ResultTooLarge) {
                        e.to_json()
                    } else {
                        json!({ "message": e.to_string() })
                    }
                })
                .collect::<Vec<_>>()
        });
        let mut body_map = serde_json::Map::new();
        body_map.insert("data".to_string(), response.data.unwrap_or(Value::Null));
        body_map.insert(
            "errors".to_string(),
            errors.map(Value::Array).unwrap_or(Value::Null),
        );
        if let Some(ext) = response.extensions {
            if let Some(cache_ext) = ext.get("cache") {
                let mut ext_obj = serde_json::Map::new();
                ext_obj.insert("cache".to_string(), cache_ext.clone());
                body_map.insert("extensions".to_string(), Value::Object(ext_obj));
            }
        }
        let body = Value::Object(body_map);
        let extra = policy.commit_lsn_extra_header();
        Self::respond_with_extra_headers(&mut writer, http_status, &body, &extra).await
    }

    async fn respond_sdl<W: AsyncWriteExt + Unpin>(
        writer: &mut ResponseWriter<W>,
        sdl: &str,
    ) -> Result<()> {
        let (writer, extra_headers) = writer.answer(200, "");
        let payload = sdl.as_bytes();
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\n{}Connection: close\r\n\r\n",
            payload.len(),
            extra_headers,
        );
        crate::http_util::write_response_bounded(
            writer,
            head.as_bytes(),
            payload,
            "GraphQL SDL write",
        )
        .await
    }

    async fn respond<W: AsyncWriteExt + Unpin>(
        writer: &mut ResponseWriter<W>,
        status: u16,
        body: &Value,
    ) -> Result<()> {
        Self::respond_with_extra_headers(writer, status, body, "").await
    }

    async fn respond_busy<W: AsyncWriteExt + Unpin>(writer: &mut ResponseWriter<W>) -> Result<()> {
        let body = json!({"errors":[{"message":"too many concurrent GraphQL requests"}]});
        let retry_after = format!(
            "Retry-After: {}\r\n",
            crate::http_util::GATEWAY_BUSY_RETRY_AFTER_SECS
        );
        Self::respond_with_extra_headers(writer, 503, &body, &retry_after).await
    }

    async fn respond_with_extra_headers<W: AsyncWriteExt + Unpin>(
        writer: &mut ResponseWriter<W>,
        status: u16,
        body: &Value,
        extra_headers: &str,
    ) -> Result<()> {
        let (writer, extra_headers) = writer.answer(status, extra_headers);
        let payload = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
        let reason = crate::http_util::reason_phrase(status);
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{}Connection: close\r\n\r\n",
            status,
            reason,
            payload.len(),
            extra_headers,
        );
        crate::http_util::write_response_bounded(
            writer,
            head.as_bytes(),
            &payload,
            "GraphQL gw write",
        )
        .await
    }
}

fn is_sdl_request(path: &str) -> bool {
    let (route, query) = match path.split_once('?') {
        Some((r, q)) => (r, Some(q)),
        None => (path, None),
    };
    if route == "/sdl" || route == "/graphql/sdl" {
        return true;
    }
    query.is_some_and(|q| {
        q.split('&')
            .any(|part| part == "sdl" || part == "sdl=1" || part == "sdl=true")
    })
}

fn split_table_name(name: &str) -> (Option<&str>, &str) {
    match name.rsplit_once('.') {
        Some((schema, table)) => (Some(schema.trim()), table.trim()),
        None => (None, name.trim()),
    }
}

fn plural_table_candidate(name: &str) -> Option<String> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.ends_with('s') || trimmed.ends_with('S') {
        return None;
    }
    if trimmed.ends_with('y') && trimmed.len() > 2 {
        let prev = trimmed.as_bytes()[trimmed.len() - 2].to_ascii_lowercase();
        if !matches!(prev, b'a' | b'e' | b'i' | b'o' | b'u') {
            return Some(format!("{}ies", &trimmed[..trimmed.len() - 1]));
        }
    }
    if trimmed.ends_with("sh")
        || trimmed.ends_with("ch")
        || trimmed.ends_with('x')
        || trimmed.ends_with('z')
    {
        return Some(format!("{trimmed}es"));
    }
    Some(format!("{trimmed}s"))
}

fn text_column(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        data_type: "text".to_string(),
        nullable: true,
        is_primary_key: name == "id",
        has_default: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graphql::SchemaIntrospector;
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};

    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _peer) = listener.accept().await.unwrap();
        (client, server)
    }

    fn offline_engine() -> Arc<GraphQLEngine> {
        let schema = SchemaIntrospector::new()
            .with_mutations(false)
            .build_schema(&[]);
        Arc::new(GraphQLEngine::new(GraphQLConfig::default(), schema))
    }

    fn admission(n: usize) -> Arc<tokio::sync::Semaphore> {
        Arc::new(tokio::sync::Semaphore::new(n))
    }

    async fn read_all(client: &mut TcpStream) -> String {
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        String::from_utf8(buf).unwrap()
    }

    fn status_line(resp: &str) -> &str {
        resp.lines().next().unwrap()
    }

    #[tokio::test]
    async fn handle_rejects_non_post_with_405() {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let engine = offline_engine();
        let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(4)));

        client
            .write_all(b"GET /graphql HTTP/1.1\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();

        assert_eq!(status_line(&resp), "HTTP/1.1 405 Method Not Allowed");
        assert!(resp.contains("use POST with a GraphQL query"));
    }

    #[tokio::test]
    async fn handle_serves_sdl_on_graphql_sdl_and_query_param() {
        for path in ["/graphql/sdl", "/graphql?sdl"] {
            let (mut client, server) = tcp_pair().await;
            let cfg = Arc::new(GraphqlGatewayConfig::default());
            let engine = offline_engine();
            let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(4)));

            let req = format!("GET {path} HTTP/1.1\r\nContent-Length: 0\r\n\r\n");
            client.write_all(req.as_bytes()).await.unwrap();
            let resp = read_all(&mut client).await;
            task.await.unwrap().unwrap();

            assert_eq!(status_line(&resp), "HTTP/1.1 200 OK", "{path}: {resp}");
            assert!(resp.contains("type Query"), "{path}: {resp}");
        }
    }

    #[tokio::test]
    async fn handle_rejects_malformed_json_with_400() {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let engine = offline_engine();
        let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(4)));

        let body = b"{not valid json";
        let req = format!(
            "POST /graphql HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();

        assert_eq!(status_line(&resp), "HTTP/1.1 400 Bad Request");
        assert!(resp.contains("invalid JSON"));
    }

    #[tokio::test]
    async fn handle_rejects_missing_query_with_400() {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let engine = offline_engine();
        let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(4)));

        let body = b"{}";
        let req = format!(
            "POST /graphql HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();

        assert_eq!(status_line(&resp), "HTTP/1.1 400 Bad Request");
        assert!(resp.contains("missing 'query'"));
    }

    #[tokio::test]
    async fn handle_rejects_oversized_declared_body_with_413() {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let engine = offline_engine();
        let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(4)));

        let oversized = crate::http_util::MAX_HTTP_BODY_BYTES + 1;
        let req = format!(
            "POST /graphql HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            oversized
        );
        client.write_all(req.as_bytes()).await.unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();

        assert_eq!(status_line(&resp), "HTTP/1.1 413 Payload Too Large");
        assert!(resp.contains("request body too large"));
    }

    #[tokio::test]
    async fn handle_serves_health_without_post() {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let engine = offline_engine();
        let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(4)));

        client
            .write_all(b"GET /health HTTP/1.1\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();

        assert_eq!(status_line(&resp), "HTTP/1.1 200 OK");
        assert!(resp.contains("\"status\":\"ok\""));
    }

    #[tokio::test]
    async fn handle_health_bypasses_the_admission_cap() {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let engine = offline_engine();
        let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(0)));

        client
            .write_all(b"GET /health HTTP/1.1\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();

        assert_eq!(status_line(&resp), "HTTP/1.1 200 OK");
    }

    #[tokio::test]
    async fn handle_rejects_with_503_and_retry_after_when_admission_cap_exhausted() {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let engine = offline_engine();
        let task = tokio::spawn(GraphqlGateway::handle(server, cfg, engine, admission(0)));

        let body = br#"{"query":"{ dummy }"}"#;
        let req = format!(
            "POST /graphql HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();

        assert_eq!(status_line(&resp), "HTTP/1.1 503 Service Unavailable");
        assert!(resp.contains("Retry-After: 1\r\n"));
        assert!(resp.contains("too many concurrent GraphQL requests"));
    }

    #[tokio::test]
    async fn respond_writes_status_line_content_type_and_length() {
        let (mut client, server) = tokio::io::duplex(4096);
        let mut server = ResponseWriter::new(server);
        let body = json!({"data": {"ok": true}});
        GraphqlGateway::respond(&mut server, 200, &body)
            .await
            .unwrap();
        drop(server);

        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        let resp = String::from_utf8(buf).unwrap();

        let payload = serde_json::to_vec(&body).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp.contains("Content-Type: application/json\r\n"));
        assert!(resp.contains(&format!("Content-Length: {}\r\n", payload.len())));
        assert!(resp.contains("Connection: close\r\n"));
        assert!(resp.ends_with(&String::from_utf8(payload).unwrap()));
    }

    #[tokio::test]
    async fn respond_reason_phrase_matches_the_status_code() {
        for (status, line) in [
            (413u16, "HTTP/1.1 413 Payload Too Large\r\n"),
            (500, "HTTP/1.1 500 Internal Server Error\r\n"),
            (204, "HTTP/1.1 204 OK\r\n"),
            (418, "HTTP/1.1 418 Error\r\n"),
        ] {
            let (mut client, server) = tokio::io::duplex(4096);
            let mut server = ResponseWriter::new(server);
            GraphqlGateway::respond(&mut server, status, &json!({"error":"x"}))
                .await
                .unwrap();
            drop(server);
            let mut buf = Vec::new();
            client.read_to_end(&mut buf).await.unwrap();
            let resp = String::from_utf8(buf).unwrap();
            assert!(resp.starts_with(line), "{status}: {resp}");
        }
    }

    #[cfg(feature = "multi-tenancy")]
    async fn post_query_as(
        policy: crate::gateway_policy::SharedGatewayPolicy,
        header: &str,
    ) -> String {
        let (mut client, server) = tcp_pair().await;
        let cfg = Arc::new(GraphqlGatewayConfig::default());
        let task = tokio::spawn(GraphqlGateway::handle_with(
            server,
            None,
            cfg,
            offline_engine(),
            admission(4),
            policy,
        ));
        let body = br#"{"query":"{ __typename }"}"#;
        let req = format!(
            "POST /graphql HTTP/1.1\r\n{header}Content-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();
        resp
    }

    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn a_tenant_at_its_active_query_cap_is_refused_with_429() {
        let policy = Arc::new(crate::gateway_policy::capped_tenancy_policy(
            "X-Helios-Tenant",
        ));
        let in_flight = policy
            .admit_tenant_query(Some(&crate::gateway_policy::GatewayTenant("acme".into())))
            .await
            .unwrap();
        assert!(in_flight.is_some());

        let refused = post_query_as(policy.clone(), "X-Helios-Tenant: acme\r\n").await;
        assert_eq!(
            status_line(&refused),
            "HTTP/1.1 429 Too Many Requests",
            "{refused}"
        );
        assert!(
            refused.contains("too many active queries for tenant"),
            "{refused}"
        );

        let other = post_query_as(policy.clone(), "X-Helios-Tenant: globex\r\n").await;
        assert_eq!(status_line(&other), "HTTP/1.1 200 OK", "{other}");

        drop(in_flight);
        for _ in 0..2 {
            let resp = post_query_as(policy.clone(), "X-Helios-Tenant: acme\r\n").await;
            assert_eq!(status_line(&resp), "HTTP/1.1 200 OK", "{resp}");
        }
    }

    #[tokio::test]
    async fn a_result_past_max_result_rows_is_refused_with_result_too_large() {
        use std::sync::atomic::Ordering;
        let fake = crate::gateway_fake_pg::spawn(5, 4).await;
        let config = GraphqlGatewayConfig {
            backend_port: fake.port,
            max_result_rows: 3,
            tables: vec![crate::config::GqlTableToml {
                name: "users".into(),
                columns: vec!["id".into()],
            }],
            ..GraphqlGatewayConfig::default()
        };
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(4));
        let gw = GraphqlGateway::new(config.clone(), pool);

        let refused = post_graphql(&gw, &config, "{ users { id } }").await;
        assert_eq!(status_line(&refused), "HTTP/1.1 200 OK", "{refused}");
        assert!(refused.contains("RESULT_TOO_LARGE"), "{refused}");
        assert!(
            refused.contains("result exceeds graphql_gateway.max_result_rows (3)"),
            "{refused}"
        );

        fake.rows.store(3, Ordering::SeqCst);
        let served = post_graphql(&gw, &config, "{ users { id } }").await;
        assert!(!served.contains("RESULT_TOO_LARGE"), "{served}");
        assert!(served.contains("\"users\""), "{served}");
        assert_eq!(
            fake.connections.load(Ordering::SeqCst),
            1,
            "connection reused"
        );
    }

    async fn post_graphql(
        gw: &GraphqlGateway,
        config: &GraphqlGatewayConfig,
        query: &str,
    ) -> String {
        let body = format!(r#"{{"query":"{query}"}}"#);
        let request = format!(
            "POST /graphql HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        exchange(gw, config, &request).await
    }

    async fn exchange(gw: &GraphqlGateway, config: &GraphqlGatewayConfig, request: &str) -> String {
        let (mut client, server) = tcp_pair().await;
        let task = tokio::spawn(GraphqlGateway::handle_with(
            server,
            None,
            Arc::new(config.clone()),
            gw.engine.clone(),
            admission(4),
            Arc::new(crate::gateway_policy::GatewayPolicy::default()),
        ));
        client.write_all(request.as_bytes()).await.unwrap();
        let resp = read_all(&mut client).await;
        task.await.unwrap().unwrap();
        resp
    }

    /// `[observability]`: each request has a span, which its response names. A
    /// GraphQL error fails the span, although the HTTP status is 200.
    #[cfg(feature = "observability")]
    #[tokio::test]
    async fn each_request_has_a_span_and_a_graphql_error_fails_it() {
        use crate::observability::{traceparent::encode_hex, TestTracing};
        let fake = crate::gateway_fake_pg::spawn(5, 4).await;
        let config = GraphqlGatewayConfig {
            backend_port: fake.port,
            max_result_rows: 3,
            tables: vec![crate::config::GqlTableToml {
                name: "users".into(),
                columns: vec!["id".into()],
            }],
            ..GraphqlGatewayConfig::default()
        };
        let pool = Arc::new(crate::gateway_pool::BackendClientPool::new(4));
        let gw = GraphqlGateway::new(config.clone(), pool);

        let traces = TestTracing::start(1.0, true);
        let refused = post_graphql(&gw, &config, "{ users { id } }").await;
        fake.rows.store(3, std::sync::atomic::Ordering::SeqCst);
        let served = post_graphql(&gw, &config, "{ users { id } }").await;
        let sdl = exchange(&gw, &config, "GET /graphql/sdl HTTP/1.1\r\n\r\n").await;

        let spans = traces.spans();
        assert_eq!(spans.len(), 3);
        for (span, response, error) in [
            (&spans[0], refused, Some("GraphQL error ResultTooLarge")),
            (&spans[1], served, None),
            (&spans[2], sdl, None),
        ] {
            assert_eq!(span.name, "graphql_gateway.query");
            assert_eq!(status_line(&response), "HTTP/1.1 200 OK", "{response}");
            let sent = format!("-{}-01\r\n", encode_hex(&span.span_id));
            assert!(response.contains(&sent), "{response}");
            assert_eq!(span.status_message.as_deref(), error);
        }
    }

    #[tokio::test]
    async fn an_oversized_cell_is_refused_and_the_connection_stays_in_sync() {
        use std::sync::atomic::Ordering;
        const HUGE_CELL: usize = 64 * 1024 * 1024;
        let fake = crate::gateway_fake_pg::spawn(1, HUGE_CELL).await;
        let config = GraphqlGatewayConfig {
            backend_port: fake.port,
            max_result_bytes: 1024,
            tables: vec![crate::config::GqlTableToml {
                name: "users".into(),
                columns: vec!["id".into()],
            }],
            ..GraphqlGatewayConfig::default()
        };
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(4));
        let gw = GraphqlGateway::new(config.clone(), pool);

        let refused = post_graphql(&gw, &config, "{ users { id } }").await;
        assert_eq!(status_line(&refused), "HTTP/1.1 200 OK", "{refused}");
        assert!(refused.contains("RESULT_TOO_LARGE"), "{refused}");
        assert!(
            refused.contains("result exceeds graphql_gateway.max_result_bytes (1024)"),
            "{refused}"
        );

        fake.cell_len.store(4, Ordering::SeqCst);
        let served = post_graphql(&gw, &config, "{ users { id } }").await;
        assert!(!served.contains("RESULT_TOO_LARGE"), "{served}");
        assert_eq!(
            fake.connections.load(Ordering::SeqCst),
            1,
            "connection reused"
        );
    }

    #[tokio::test]
    async fn run_binds_with_so_reuseport_for_binary_handoff() {
        let probe = crate::server::bind_reuseport("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        let cfg = GraphqlGatewayConfig {
            listen_address: addr,
            ..GraphqlGatewayConfig::default()
        };
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let drain1 = crate::gateway_drain::GatewayDrain::new();
        let drain2 = crate::gateway_drain::GatewayDrain::new();
        drop(probe);

        let gw1 = tokio::spawn(
            GraphqlGateway::new(cfg.clone(), pool.clone())
                .with_drain(drain1.clone())
                .run(),
        );
        let gw2 = tokio::spawn(
            GraphqlGateway::new(cfg, pool)
                .with_drain(drain2.clone())
                .run(),
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !gw1.is_finished(),
            "first GraphQL gateway listener stays bound"
        );
        assert!(
            !gw2.is_finished(),
            "second GraphQL gateway listener binds same port via SO_REUSEPORT"
        );

        drain1.close();
        drain2.close();
        gw1.await.unwrap().unwrap();
        gw2.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn graphql_gateway_executes_mutations_fks_singular_queries_and_typed_cache() {
        use crate::gateway_fake_pg::{FakePg, FakeResponse};
        let fake = FakePg::spawn_scripted(|sql, _params| {
            if sql.starts_with("INSERT INTO public.orders") {
                FakeResponse::Rows {
                    columns: vec![("id", 23), ("status", 25), ("user_id", 23)],
                    rows: vec![vec![
                        Some("7".into()),
                        Some("paid".into()),
                        Some("99".into()),
                    ]],
                    tag: "INSERT 0 1",
                }
            } else if sql.starts_with("UPDATE public.orders") {
                FakeResponse::Rows {
                    columns: vec![("id", 23), ("status", 25)],
                    rows: vec![vec![Some("7".into()), Some("shipped".into())]],
                    tag: "UPDATE 1",
                }
            } else if sql.starts_with("DELETE FROM public.orders") {
                FakeResponse::Rows {
                    columns: vec![("id", 23)],
                    rows: vec![vec![Some("7".into())]],
                    tag: "DELETE 1",
                }
            } else if sql.contains("FROM public.users") {
                FakeResponse::Rows {
                    columns: vec![("name", 25), ("id", 23)],
                    rows: vec![vec![Some("Alice".into()), Some("99".into())]],
                    tag: "SELECT 1",
                }
            } else {
                FakeResponse::Rows {
                    columns: vec![("id", 23), ("user_id", 23)],
                    rows: vec![vec![Some("7".into()), Some("99".into())]],
                    tag: "SELECT 1",
                }
            }
        })
        .await;

        let cfg = GraphqlGatewayConfig {
            backend_port: fake.port(),
            read_only: false,
            introspect: false,
            cache_enabled: true,
            tables: vec![
                crate::config::GqlTableToml {
                    name: "users".into(),
                    columns: vec!["id".into(), "name".into()],
                },
                crate::config::GqlTableToml {
                    name: "orders".into(),
                    columns: vec!["id".into(), "status".into(), "user_id".into()],
                },
            ],
            ..GraphqlGatewayConfig::default()
        };
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(2));
        let gw = GraphqlGateway::new(cfg.clone(), pool);
        // Set typed tables with FK orders.user_id -> users.id (Int!)
        gw.engine.set_tables(&[
            TableDefinition::new("users")
                .column(ColumnDefinition::new("id", "integer").primary_key())
                .column(ColumnDefinition::new("name", "text").nullable(false)),
            TableDefinition::new("orders")
                .column(ColumnDefinition::new("id", "serial").primary_key())
                .column(ColumnDefinition::new("status", "text").nullable(false))
                .column(ColumnDefinition::new("user_id", "integer").nullable(false))
                .foreign_key(ForeignKeyDefinition::new("user", "user_id", "users", "id")),
        ]);

        #[cfg(feature = "query-cache")]
        let gw = {
            let qc = Arc::new(crate::cache::QueryCache::new(
                crate::cache::CacheConfig::default(),
            ));
            let rules = crate::gateway_cache::CacheRules::new(
                Arc::new(crate::sql_text::VolatileScan::new(
                    std::iter::empty::<&str>(),
                )),
                None,
                true,
            );
            let gw_cache = crate::gateway_cache::GatewayResultCache::new(
                crate::gateway_policy::GatewayKind::Graphql,
                qc,
                rules,
                ("127.0.0.1", fake.port(), "postgres", None),
            );
            gw.with_result_cache(Some(gw_cache))
        };

        // 1. Singular PK root query returns nullable JSON Object + batched FK `user` (with Int user_id hidden column!)
        let resp = post_graphql(&gw, &cfg, r#"{ order(id: 7) { id user { name } } }"#).await;
        let json_body: Value =
            serde_json::from_str(resp.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert!(json_body["errors"].is_null(), "{json_body}");
        assert!(
            json_body["data"]["order"].is_object(),
            "singular root field must return Object, not Array: {json_body}"
        );
        assert_eq!(json_body["data"]["order"]["user"]["name"], "Alice");

        // 2. Second identical read hits GatewayResultCache (`extensions.cache.hits == 2`)
        #[cfg(feature = "query-cache")]
        {
            let hit_resp =
                post_graphql(&gw, &cfg, r#"{ order(id: 7) { id user { name } } }"#).await;
            let hit_json: Value =
                serde_json::from_str(hit_resp.split("\r\n\r\n").nth(1).unwrap()).unwrap();
            assert_eq!(hit_json["extensions"]["cache"]["hits"], 2, "{hit_json}");
        }

        // 3. Create, Update, Delete parameterized mutations when read_only = false
        let m_create = post_graphql(
            &gw,
            &cfg,
            r#"mutation { createOrders(input: { status: \"paid\", userId: 99 }) { id status user { name } } }"#,
        )
        .await;
        let m_json: Value =
            serde_json::from_str(m_create.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert!(m_json["errors"].is_null(), "{m_json}");
        assert_eq!(m_json["data"]["createOrders"]["status"], "paid");
        assert_eq!(m_json["data"]["createOrders"]["user"]["name"], "Alice");

        let m_update = post_graphql(
            &gw,
            &cfg,
            r#"mutation { updateOrders(id: 7, input: { status: \"shipped\" }) { id status } }"#,
        )
        .await;
        let mu_json: Value =
            serde_json::from_str(m_update.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(mu_json["data"]["updateOrders"]["status"], "shipped");

        let m_delete = post_graphql(&gw, &cfg, r#"mutation { deleteOrders(id: 7) { id } }"#).await;
        let md_json: Value =
            serde_json::from_str(m_delete.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert!(md_json["errors"].is_null(), "{md_json}");
    }

    #[tokio::test]
    async fn graphql_committed_mutations_mirror_while_reads_and_failed_mutations_do_not() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
            let mut out = vec![tag];
            out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(body);
            out
        }

        // Mock backend PG: serves SELECT and INSERT, fails DELETE with ErrorResponse.
        let backend_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_port = backend_listener.local_addr().unwrap().port();
        let backend_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = backend_listener.accept().await {
                tokio::spawn(async move {
                    let len = sock.read_u32().await.ok()? as usize;
                    let mut startup = vec![0u8; len.saturating_sub(4)];
                    sock.read_exact(&mut startup).await.ok()?;
                    sock.write_all(&frame(b'R', &0u32.to_be_bytes()))
                        .await
                        .ok()?;
                    sock.write_all(&frame(b'Z', b"I")).await.ok()?;
                    while let Ok(tag) = sock.read_u8().await {
                        let len = sock.read_u32().await.ok()? as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        sock.read_exact(&mut body).await.ok()?;
                        match tag {
                            b'X' => return Some(()),
                            b'Q' => {
                                let sql = String::from_utf8_lossy(
                                    body.strip_suffix(b"\0").unwrap_or(&body),
                                )
                                .into_owned();
                                if sql.starts_with("DELETE ") {
                                    let mut out =
                                        frame(b'E', b"SERROR\0C23503\0Mdelete denied\0\0");
                                    out.extend(frame(b'Z', b"I"));
                                    sock.write_all(&out).await.ok()?;
                                } else {
                                    // RowDescription (id: int4, status: text) + 1 DataRow
                                    let mut rd = 2u16.to_be_bytes().to_vec();
                                    for (name, oid) in [("id", 23u32), ("status", 25u32)] {
                                        rd.extend_from_slice(name.as_bytes());
                                        rd.push(0);
                                        rd.extend_from_slice(&0u32.to_be_bytes());
                                        rd.extend_from_slice(&0u16.to_be_bytes());
                                        rd.extend_from_slice(&oid.to_be_bytes());
                                        rd.extend_from_slice(&(-1i16).to_be_bytes());
                                        rd.extend_from_slice(&(-1i32).to_be_bytes());
                                        rd.extend_from_slice(&0u16.to_be_bytes());
                                    }
                                    let mut dr = 2u16.to_be_bytes().to_vec();
                                    for cell in ["7", "paid"] {
                                        dr.extend_from_slice(&(cell.len() as i32).to_be_bytes());
                                        dr.extend_from_slice(cell.as_bytes());
                                    }
                                    let mut out = frame(b'T', &rd);
                                    out.extend(frame(b'D', &dr));
                                    out.extend(frame(b'C', b"OK\0"));
                                    out.extend(frame(b'Z', b"I"));
                                    sock.write_all(&out).await.ok()?;
                                }
                            }
                            _ => {}
                        }
                    }
                    Some(())
                });
            }
        });

        // Recording mirror PG.
        let mirror_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mirror_port = mirror_listener.local_addr().unwrap().port();
        let mirror_seen = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let seen_clone = mirror_seen.clone();
        let mirror_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = mirror_listener.accept().await {
                let seen = seen_clone.clone();
                tokio::spawn(async move {
                    let len = sock.read_u32().await.ok()? as usize;
                    let mut startup = vec![0u8; len.saturating_sub(4)];
                    sock.read_exact(&mut startup).await.ok()?;
                    sock.write_all(&frame(b'R', &0u32.to_be_bytes()))
                        .await
                        .ok()?;
                    sock.write_all(&frame(b'Z', b"I")).await.ok()?;
                    while let Ok(tag) = sock.read_u8().await {
                        let len = sock.read_u32().await.ok()? as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        sock.read_exact(&mut body).await.ok()?;
                        match tag {
                            b'X' => return Some(()),
                            b'Q' => {
                                let sql = String::from_utf8_lossy(
                                    body.strip_suffix(b"\0").unwrap_or(&body),
                                )
                                .into_owned();
                                seen.lock().push(sql);
                                let mut out = frame(b'C', b"OK\0");
                                out.extend(frame(b'Z', b"I"));
                                sock.write_all(&out).await.ok()?;
                            }
                            _ => {}
                        }
                    }
                    Some(())
                });
            }
        });

        let mirror = crate::mirror::spawn(crate::config::MirrorConfig {
            enabled: true,
            backend_host: "127.0.0.1".into(),
            backend_port: mirror_port,
            backend_user: "postgres".into(),
            sample_rate: 1.0,
            writes_only: true,
            queue_size: 16,
            ..crate::config::MirrorConfig::default()
        });
        let policy =
            Arc::new(crate::gateway_policy::GatewayPolicy::default().with_mirror(mirror.clone()));

        let cfg = GraphqlGatewayConfig {
            backend_port,
            read_only: false,
            introspect: false,
            cache_enabled: false,
            tables: vec![crate::config::GqlTableToml {
                name: "orders".into(),
                columns: vec!["id".into(), "status".into()],
            }],
            ..GraphqlGatewayConfig::default()
        };
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(2));
        let gw = GraphqlGateway::new(cfg.clone(), pool).with_policy(policy);
        gw.engine.set_tables(&[TableDefinition::new("orders")
            .column(ColumnDefinition::new("id", "serial").primary_key())
            .column(ColumnDefinition::new("status", "text").nullable(false))]);

        // 1. Read query does NOT mirror.
        let rd = post_graphql(&gw, &cfg, r#"{ order(id: 7) { id status } }"#).await;
        let rd_json: Value = serde_json::from_str(rd.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert!(rd_json["errors"].is_null(), "{rd_json}");
        assert_eq!(
            mirror
                .metrics
                .enqueued
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        // 2. Committed mutation mirrors via offer_gateway_write.
        let cr = post_graphql(
            &gw,
            &cfg,
            r#"mutation { createOrders(input: { status: \"paid\" }) { id status } }"#,
        )
        .await;
        let cr_json: Value = serde_json::from_str(cr.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert!(cr_json["errors"].is_null(), "{cr_json}");

        // 3. Failed mutation does NOT mirror.
        let del = post_graphql(&gw, &cfg, r#"mutation { deleteOrders(id: 7) { id } }"#).await;
        let del_json: Value = serde_json::from_str(del.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert!(!del_json["errors"].is_null(), "{del_json}");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while mirror
            .metrics
            .mirrored
            .load(std::sync::atomic::Ordering::Relaxed)
            < 1
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "GraphQL mirror worker timed out"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            mirror
                .metrics
                .enqueued
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        let recorded = mirror_seen.lock().clone();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert!(
            recorded[0].starts_with("INSERT INTO public.orders") && recorded[0].contains("'paid'"),
            "{recorded:?}"
        );
        backend_task.abort();
        mirror_task.abort();
    }
}
