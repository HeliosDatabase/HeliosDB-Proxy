//! `[schema_routing]` on the data path: read placement for Simple and Extended
//! protocols, DDL notification, and background catalog discovery (waking on
//! periodic interval, explicit admin refresh, relayed DDL, and
//! `TableGenerations::global_generation()` advances).

use super::*;
use crate::schema_routing::{
    SchemaDecision, SchemaRoutingService, SchemaRuleOverride, SchemaTarget,
};

impl ProxyServer {
    pub(super) fn build_schema_routing(config: &ProxyConfig) -> Arc<SchemaRoutingService> {
        let login = crate::schema_routing::DiscoveryLogin::from_config(config);
        let service = SchemaRoutingService::new(&config.schema_routing, login);
        let analytics_nodes = config
            .nodes
            .iter()
            .filter(|n| RouteTag::Analytics.carried_by(n, config))
            .count();
        let vector_nodes = config
            .nodes
            .iter()
            .filter(|n| RouteTag::Vector.carried_by(n, config))
            .count();
        tracing::info!(
            analytics_nodes,
            vector_nodes,
            configured_tables = config.schema_routing.tables.len(),
            configured_rules = config.schema_routing.rules.len(),
            discovery = service.discovers(),
            refresh_interval_secs = config.schema_routing.refresh_interval_secs,
            olap_min_rows = config.schema_routing.olap_min_rows,
            "schema/workload routing enabled (analytical reads -> analytics nodes{})",
            if config.schema_routing.route_vector {
                ", vector searches -> nodes tagged \"vector\""
            } else {
                ""
            }
        );
        if analytics_nodes == 0 && config.schema_routing.rules.is_empty() {
            tracing::warn!(
                "[schema_routing] no node is tagged \"analytics\" and analytics_node is empty: \
                 analytical reads route as any other read"
            );
        }
        if let Some(reason) = service.discovery_disabled_reason() {
            tracing::info!(reason, "[schema_routing] catalog discovery is off");
        }
        Arc::new(service)
    }

    fn merge_schema_decision(
        decision: SchemaDecision,
        placement: Option<ReadPlacement>,
        config: &ProxyConfig,
    ) -> Option<ReadPlacement> {
        let mut placed = placement.unwrap_or_default();
        match decision.rule_override {
            Some(SchemaRuleOverride::Primary) => {
                placed.fallback = PlacementFallback::Primary;
                placed.force_primary = true;
                return Some(placed);
            }
            Some(SchemaRuleOverride::Read) => {
                placed.force_read = true;
                return Some(placed);
            }
            Some(SchemaRuleOverride::Tag(custom)) => {
                placed.custom_tag = Some(custom);
                placed.fallback = PlacementFallback::Read;
                return Some(placed);
            }
            Some(SchemaRuleOverride::Node(node)) => {
                placed.node = Some(node);
                placed.fallback = PlacementFallback::Read;
                return Some(placed);
            }
            None => {}
        }
        placed.node = decision.preferred;
        placed.tag = decision.target.map(|t| match t {
            SchemaTarget::Analytics => RouteTag::Analytics,
            SchemaTarget::Vector => RouteTag::Vector,
        });
        placed.fallback = match placed.tag {
            Some(RouteTag::Vector) => config.routing_hints.vector_fallback.into(),
            _ => PlacementFallback::Read,
        };
        (!placed.is_empty()).then_some(placed)
    }

    pub(super) fn schema_placement(
        schema: &SchemaRoutingService,
        placement: Option<ReadPlacement>,
        sql: Option<&str>,
        config: &ProxyConfig,
    ) -> Option<ReadPlacement> {
        if placement
            .as_ref()
            .is_some_and(|p| p.tag.is_some() || p.custom_tag.is_some() || p.node.is_some())
        {
            return placement;
        }
        match sql.and_then(|sql| schema.route(sql)) {
            Some(decision) => {
                if decision.target == Some(SchemaTarget::Analytics) {
                    tracing::debug!(target: "helios::schema", "OLAP query routed to analytics node");
                }
                Self::merge_schema_decision(decision, placement, config)
            }
            None => placement,
        }
    }

    pub(super) fn batch_schema_placement(
        schema: &SchemaRoutingService,
        placement: Option<ReadPlacement>,
        batch: &[u8],
        unnamed: Option<&(bytes::Bytes, bytes::Bytes)>,
        registry: &HashMap<String, bytes::Bytes>,
        config: &ProxyConfig,
    ) -> Option<ReadPlacement> {
        if placement
            .as_ref()
            .is_some_and(|p| p.tag.is_some() || p.custom_tag.is_some() || p.node.is_some())
        {
            return placement;
        }
        let mut agreed: Option<SchemaDecision> = None;
        let mut statements = 0usize;
        let complete = Self::batch_statements(batch, unnamed, registry, |sql| {
            let decision = match sql {
                Some(sql) if !Self::is_write_query(sql) => schema.route(sql),
                _ => None,
            };
            let Some(decision) = decision else {
                return false;
            };
            statements += 1;
            match &agreed {
                Some(first) if *first != decision => false,
                Some(_) => true,
                None => {
                    agreed = Some(decision);
                    true
                }
            }
        });
        match agreed.filter(|_| complete && statements > 0) {
            Some(decision) => {
                if decision.target == Some(SchemaTarget::Analytics) {
                    tracing::debug!(target: "helios::schema", "OLAP extended batch routed to analytics node");
                }
                Self::merge_schema_decision(decision, placement, config)
            }
            None => placement,
        }
    }

    pub(super) fn note_batch_ddl(
        schema: &SchemaRoutingService,
        batch: &[u8],
        unnamed: Option<&(bytes::Bytes, bytes::Bytes)>,
        registry: &HashMap<String, bytes::Bytes>,
    ) {
        if !schema.discovers() {
            return;
        }
        Self::batch_statements(batch, unnamed, registry, |sql| {
            if let Some(sql) = sql {
                schema.note_statement(sql);
            }
            true
        });
    }

    fn batch_statements(
        batch: &[u8],
        unnamed: Option<&(bytes::Bytes, bytes::Bytes)>,
        registry: &HashMap<String, bytes::Bytes>,
        mut visit: impl FnMut(Option<&str>) -> bool,
    ) -> bool {
        let mut rest = batch;
        let mut parsed_unnamed = false;
        let mut defined: Vec<&[u8]> = Vec::new();
        while let Some((&tag, tail)) = rest.split_first() {
            let Some(len) = tail
                .first_chunk::<4>()
                .map(|b| u32::from_be_bytes(*b) as usize)
            else {
                return false;
            };
            let Some(payload) = len.checked_sub(4).and_then(|n| tail.get(4..4 + n)) else {
                return false;
            };
            rest = &tail[4 + payload.len()..];
            let sql = match tag {
                b'P' => {
                    let Some((name, text)) = Self::parse_name_and_text(payload) else {
                        return false;
                    };
                    if name.is_empty() {
                        parsed_unnamed = true;
                    } else {
                        defined.push(name);
                    }
                    std::str::from_utf8(text).ok()
                }
                b'B' => match Self::bind_stmt_ref(payload) {
                    None if parsed_unnamed => continue,
                    None => unnamed.and_then(|(parse, _)| Self::parse_msg_sql(parse)),
                    Some(name) if defined.contains(&name.as_bytes()) => continue,
                    Some(name) => registry.get(name).and_then(|b| Self::parse_msg_sql(b)),
                },
                _ => continue,
            };
            if !visit(sql) {
                return false;
            }
        }
        true
    }

    pub(super) fn discovery_node<'c>(
        state: &ServerState,
        config: &'c ProxyConfig,
    ) -> Option<&'c NodeConfig> {
        let health = state.health.load();
        let home = Self::home_node(state, config);
        config
            .nodes
            .iter()
            .find(|n| home.as_deref() == Some(n.address()))
            .or_else(|| {
                config
                    .nodes
                    .iter()
                    .find(|n| n.enabled && health.get(n.address()).is_some_and(|h| h.healthy))
            })
    }

    pub(super) fn spawn_schema_discovery(&self) -> Option<tokio::task::JoinHandle<()>> {
        let schema = self.state.schema_analyzer.clone()?;
        if !schema.discovers() {
            return None;
        }
        let state = self.state.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        #[cfg(feature = "query-cache")]
        let generations = self.state.table_generations.clone();
        Some(tokio::spawn(async move {
            #[cfg(feature = "query-cache")]
            let mut last_global = generations.as_ref().map_or(0, |g| g.global_generation());

            loop {
                let config = state.live_config.load_full();
                let target = Self::discovery_node(&state, &config)
                    .map(|n| (n.host.clone(), n.port, n.address().to_string()));
                match target {
                    Some((host, port, node)) => match schema.discover_on(&host, port).await {
                        Ok(tables) => tracing::info!(
                            target: "helios::schema",
                            node = %node,
                            tables,
                            "schema routing: catalog discovered"
                        ),
                        Err(reason) => tracing::debug!(
                            target: "helios::schema",
                            node = %node,
                            %reason,
                            "schema routing: discovery kept previous registry"
                        ),
                    },
                    None => schema.note_discovery_skipped(
                        "no enabled, healthy node to read the catalog from",
                    ),
                }

                #[cfg(feature = "query-cache")]
                let global_wait = async {
                    match generations.as_ref() {
                        Some(g) => g.global_advanced(last_global).await,
                        None => std::future::pending::<u64>().await,
                    }
                };
                #[cfg(not(feature = "query-cache"))]
                let global_wait = std::future::pending::<u64>();

                let ddl_woke = tokio::select! {
                    _ = tokio::time::sleep(schema.refresh_interval()) => false,
                    _ = schema.refresh_requested() => false,
                    _ = schema.ddl_noted() => true,
                    next_gen = global_wait => {
                        #[cfg(feature = "query-cache")]
                        {
                            last_global = next_gen;
                        }
                        #[cfg(not(feature = "query-cache"))]
                        let _ = next_gen;
                        schema.note_ddl_generation();
                        true
                    }
                    _ = shutdown_rx.recv() => return,
                };
                if ddl_woke {
                    tokio::select! {
                        _ = tokio::time::sleep(schema.ddl_refresh_delay()) => {}
                        _ = shutdown_rx.recv() => return,
                    }
                    let _ = tokio::time::timeout(Duration::ZERO, schema.ddl_noted()).await;
                    #[cfg(feature = "query-cache")]
                    if let Some(g) = generations.as_ref() {
                        last_global = g.global_generation();
                    }
                }
            }
        }))
    }
}

#[cfg(test)]
mod schema_route_px_f11_tests {
    use super::*;

    fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    fn parse_frame(name: &str, sql: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        body.push(0);
        body.extend_from_slice(&[0, 0]);
        frame(b'P', &body)
    }

    fn bind_frame(stmt: &str) -> Vec<u8> {
        let mut body = vec![0];
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        frame(b'B', &body)
    }

    #[test]
    fn batch_schema_placement_uses_prior_unnamed_and_rejects_mixed_targets() {
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        cfg.schema_routing.enabled = true;
        cfg.schema_routing
            .tables
            .push(crate::config::SchemaRoutingTableToml {
                name: "events".into(),
                workload: "olap".into(),
                preferred_node: String::new(),
            });
        let svc = ProxyServer::build_schema_routing(&cfg);

        // An unnamed Bind without its Parse resolves through the statement
        // passed for it; without one the batch is not placed.
        let prior = (
            bytes::Bytes::from(parse_frame("", "SELECT count(*) FROM events")),
            bytes::Bytes::new(),
        );
        let bind_only = bind_frame("");
        let placed = ProxyServer::batch_schema_placement(
            &svc,
            None,
            &bind_only,
            Some(&prior),
            &HashMap::new(),
            &cfg,
        );
        assert_eq!(placed.and_then(|p| p.tag), Some(RouteTag::Analytics));
        assert!(ProxyServer::batch_schema_placement(
            &svc,
            None,
            &bind_only,
            None,
            &HashMap::new(),
            &cfg,
        )
        .is_none());

        // Mixing an OLAP statement with an untagged OLTP statement does not
        // misroute the cycle onto analytics.
        let mut registry = HashMap::new();
        registry.insert(
            "oltp".to_string(),
            bytes::Bytes::from(parse_frame("oltp", "SELECT 1")),
        );
        let mixed = [bind_frame(""), bind_frame("oltp")].concat();
        assert!(ProxyServer::batch_schema_placement(
            &svc,
            None,
            &mixed,
            Some(&prior),
            &registry,
            &cfg,
        )
        .is_none());
    }
}
