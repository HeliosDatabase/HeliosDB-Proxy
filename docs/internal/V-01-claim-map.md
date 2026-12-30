# V-01 / PX-V03 — Advertised Capabilities & Machine-Checked Claim Map

**Status:** machine-checked manifest (PX-V03). Companion to `GET /capabilities` (D-05):
`src/capabilities.rs` reports whether each subsystem is compiled, enabled, and wired;
the JSON manifest below names the runtime hook, existing source/test files, and concrete
test target symbols verifying each claim.

`capabilities::tests::v01_claim_map_covers_every_wired_capability_with_real_files` parses
the fenced JSON block below and fails the test suite if:

- any capability in `src/capabilities.rs` lacks a matching entry (or vice versa),
- any `wired: true` capability is marked unwired in the claim map,
- any `test_files` path does not exist on disk, or
- any `test_targets` symbol does not appear inside its listed `test_files`.

## Machine-Checked Manifest

```json
[
  {
    "capability": "pool-modes",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (pool_manager)",
    "test_files": ["src/server/tests/tr_in_session.rs", "src/pool/mod.rs"],
    "test_targets": ["enabled_capabilities_are_actually_wired"]
  },
  {
    "capability": "query-cache",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (state.query_cache)",
    "test_files": ["src/server/tests/query_cache.rs", "src/cache/mod.rs"],
    "test_targets": ["single_flight_tests"]
  },
  {
    "capability": "routing-hints",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (state.hint_parser)",
    "test_files": ["src/routing/hint_parser.rs"],
    "test_targets": ["test_parse_single_hint"]
  },
  {
    "capability": "lag-routing",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (lag policy)",
    "test_files": ["src/lag/mod.rs", "src/server/tests/tr_in_session.rs"],
    "test_targets": ["enabled_capabilities_are_actually_wired"]
  },
  {
    "capability": "rate-limiting",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (state.rate_limiter)",
    "test_files": ["src/rate_limit/mod.rs", "src/admin/policies.rs"],
    "test_targets": ["rate_limit_endpoint_and_series"]
  },
  {
    "capability": "circuit-breaker",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (state.circuit_breaker)",
    "test_files": ["src/circuit_breaker/mod.rs", "src/admin/policies.rs"],
    "test_targets": ["circuit_endpoint_details_actions_and_series"]
  },
  {
    "capability": "query-analytics",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (state.analytics)",
    "test_files": ["src/analytics/mod.rs", "src/admin/policies.rs"],
    "test_targets": ["analytics_views_and_series"]
  },
  {
    "capability": "anomaly-detection",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (state.anomaly_detector)",
    "test_files": ["src/anomaly/mod.rs", "src/capabilities.rs"],
    "test_targets": ["capabilities_truth_for_library_only_and_core_scram_and_anomaly_toggle"]
  },
  {
    "capability": "multi-tenancy",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (tenant_slots)",
    "test_files": ["src/multi_tenancy/mod.rs", "src/server/tests/tenant_budgets.rs"],
    "test_targets": ["tenant_query_wait"]
  },
  {
    "capability": "auth-proxy",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (auth_gateway)",
    "test_files": ["src/auth/config.rs", "src/auth_scram.rs", "src/capabilities.rs"],
    "test_targets": ["capabilities_truth_for_library_only_and_core_scram_and_anomaly_toggle", "test_auth_config_builder"]
  },
  {
    "capability": "ldap-auth",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (auth_gateway LDAP handler)",
    "test_files": ["src/auth/handler.rs", "src/server/tests/tr_in_session.rs"],
    "test_targets": ["ldap_empty_password_is_rejected_before_network_dial"]
  },
  {
    "capability": "query-rewriting",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (query_rewriter)",
    "test_files": ["src/rewriter/mod.rs"],
    "test_targets": ["mod tests"]
  },
  {
    "capability": "wasm-plugins",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (plugin_manager)",
    "test_files": ["tests/wasm_plugin_e2e.rs"],
    "test_targets": ["cost_governor_plugin_loads_and_runs_pre_query"]
  },
  {
    "capability": "graphql-gateway",
    "wired_when_compiled": true,
    "runtime_hook": "GraphQLGateway spawn + gateway policy wiring",
    "test_files": ["src/graphql_gateway.rs", "src/graphql/mod.rs"],
    "test_targets": ["mod tests"]
  },
  {
    "capability": "schema-routing",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (schema_routing)",
    "test_files": ["src/schema_routing/mod.rs"],
    "test_targets": ["mod tests"]
  },
  {
    "capability": "edge-proxy",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (edge_registry/edge_cache)",
    "test_files": ["src/edge/mod.rs", "src/admin.rs"],
    "test_targets": ["/api/edge"]
  },
  {
    "capability": "distribcache",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (peer_mesh)",
    "test_files": ["src/distribcache/mod.rs", "src/server/tests/tr_in_session.rs"],
    "test_targets": ["enabled_capabilities_are_actually_wired"]
  },
  {
    "capability": "postgres-topology",
    "wired_when_compiled": true,
    "runtime_hook": "build_primary_tracker + TopologyPoller",
    "test_files": ["src/primary_tracker.rs", "src/server/tests/tr_in_session.rs"],
    "test_targets": ["authoritative_leader_requires_an_enabled_configured_node"]
  },
  {
    "capability": "heliosdb-topology",
    "wired_when_compiled": true,
    "runtime_hook": "server::tests::enabled_capabilities_are_actually_wired (TopologyPoller::Heliosdb)",
    "test_files": ["src/primary_tracker.rs", "src/server/tests/tr_in_session.rs"],
    "test_targets": ["enabled_capabilities_are_actually_wired"]
  },
  {
    "capability": "mcp",
    "wired_when_compiled": true,
    "runtime_hook": "McpServer::handle_connection dispatch",
    "test_files": ["src/mcp.rs", "src/gateway_pool.rs"],
    "test_targets": ["mod tests"]
  },
  {
    "capability": "mcp-tool-cache",
    "wired_when_compiled": true,
    "runtime_hook": "McpServer shared.cache (query-cache feature)",
    "test_files": ["src/mcp_cache.rs", "src/mcp.rs"],
    "test_targets": ["mod tests"]
  },
  {
    "capability": "mcp-memory",
    "wired_when_compiled": true,
    "runtime_hook": "McpServer shared.memory",
    "test_files": ["src/mcp_memory.rs", "src/mcp.rs"],
    "test_targets": ["mod tests"]
  },
  {
    "capability": "http-gateway",
    "wired_when_compiled": true,
    "runtime_hook": "HttpGateway::handle_connection",
    "test_files": ["src/http_gateway.rs", "src/gateway_pool.rs"],
    "test_targets": ["handle_refuses_a_request_without_a_known_tenant"]
  },
  {
    "capability": "fleet",
    "wired_when_compiled": true,
    "runtime_hook": "ProxyConfig.fleet + admin fleet endpoints + cluster CLI",
    "test_files": ["src/fleet.rs", "tests/integration/fleet_cluster_cli.rs"],
    "test_targets": ["#[test]"]
  },
  {
    "capability": "sharding",
    "wired_when_compiled": true,
    "runtime_hook": "ServerState::sharding + shard_cli",
    "test_files": ["src/sharding/mod.rs", "tests/integration/sharding_e2e.rs"],
    "test_targets": ["#[test]"]
  },
  {
    "capability": "oads",
    "wired_when_compiled": true,
    "runtime_hook": "OadsRegistry hook seams (HTTP/MCP/PG-wire)",
    "test_files": ["tests/oads_seams_e2e.rs"],
    "test_targets": ["#[tokio::test]"]
  },
  {
    "capability": "observability",
    "wired_when_compiled": true,
    "runtime_hook": "observability::install_config + OtlpTracingLayer + W3C traceparent + Prometheus histograms",
    "test_files": [
      "src/observability/mod.rs",
      "src/observability/traceparent.rs",
      "src/observability/otlp.rs",
      "src/observability/layer.rs",
      "src/metrics_hist.rs",
      "src/admin.rs"
    ],
    "test_targets": [
      "parses_valid_and_rejects_invalid_traceparents",
      "exporter_posts_otlp_json_and_tracks_drops",
      "layer_links_child_span_to_inbound_traceparent",
      "refusal_reasons_are_a_bounded_label_set"
    ]
  },
  {
    "capability": "transaction-replay",
    "wired_when_compiled": true,
    "runtime_hook": "Transaction Replay core path (tr_enabled)",
    "test_files": ["src/server/tests/tr_in_session.rs", "src/transaction_journal.rs"],
    "test_targets": ["enabled_capabilities_are_actually_wired"]
  }
]
```

## Live-test skips are explicit

`tests/integration/fixture.rs` returns `None` when the backend env vars are unset
(so a developer without a backend still gets a green unit run). Setting
`HELIOS_REQUIRE_LIVE=1` makes a missing `HELIOS_TEST_PG_HOST` / `HELIOS_TEST_STANDBY_HOST`
a hard panic, so a "live validation" CI job cannot pass by skipping everything.

## Follow-up validation scope

- Combination coverage (TR × pooling × cache × prepared statements × auth × topology) is
  extended in the isolated HA lab (`tests/lab/`).
- Live multi-engine matrix checks live in `tests/integration/engine_compat_matrix.py`.
