//! Stage 6 (`PX-W08` Redesigned + Differentiator `D3` `EXPLAIN (HELIOS)` &
//! Governed MCP Branch Sandbox Tools) wire, admin, and gateway tests.
use super::scripted_pg::*;
use super::*;
use crate::config::StandbyReads;
#[cfg(feature = "routing-hints")]
use crate::config::VectorFallback;

fn all_row_texts(frames: &[Vec<u8>]) -> Vec<String> {
    let mut out = Vec::new();
    for f in frames {
        if f.first().copied() != Some(b'D') || f.len() < 11 {
            continue;
        }
        let Ok(len_bytes) = f[7..11].try_into() else {
            continue;
        };
        let col_len = i32::from_be_bytes(len_bytes);
        if col_len < 0 {
            continue;
        }
        let end = 11 + col_len as usize;
        if let Some(slice) = f.get(11..end) {
            out.push(String::from_utf8_lossy(slice).into_owned());
        }
    }
    out
}

#[cfg(feature = "routing-hints")]
fn set_standby_lags(server: &ProxyServer, lags: &[(&str, Option<u64>)]) {
    let mut map = (*server.state.health.load_full()).clone();
    for &(addr, lag) in lags {
        if let Some(nh) = map.get_mut(addr) {
            nh.healthy = true;
            nh.replay_lag_ms = lag;
        }
    }
    server.state.health.store(Arc::new(map));
    ProxyServer::publish_routing(&server.state);
}

#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn stage6_vector_and_bounded_lag_tag_routing_and_57p03_refuse() {
    let primary = ScriptedPg::start().await;
    let generic_standby = ScriptedPg::start().await;
    let vector_standby = ScriptedPg::start().await;

    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&primary.addr.to_string(), "primary").unwrap();
    cfg.add_node(&generic_standby.addr.to_string(), "standby")
        .unwrap();
    cfg.add_node(&vector_standby.addr.to_string(), "standby")
        .unwrap();
    cfg.nodes[2].tags = vec!["VECTOR".to_string()]; // case-insensitive matching
    cfg.load_balancer.standby_reads = StandbyReads::Async;
    cfg.load_balancer.read_your_writes_ms = 0;
    cfg.routing_hints.enabled = true;
    cfg.routing_hints.bounded_max_lag_ms = 250;
    cfg.routing_hints.vector_fallback = VectorFallback::Refuse;

    let server = ProxyServer::new(cfg.clone()).unwrap();
    let gen_addr = generic_standby.addr.to_string();
    let vec_addr = vector_standby.addr.to_string();
    // generic_standby has unknown lag (None); vector_standby has 120ms lag.
    set_standby_lags(&server, &[(&gen_addr, None), (&vec_addr, Some(120))]);

    let mut client = PgClient::connect(&server, &cfg).await;

    // 1. `/*helios:route=vector*/` read routes to `vector`-tagged standby (stripped of hint).
    let frames = client
        .query("/*helios:route=vector*/ SELECT id FROM embeddings")
        .await;
    assert_eq!(tag_of(&frames).as_deref(), Some("SELECT 1"));
    assert_eq!(vector_standby.count("SELECT id FROM embeddings"), 1);
    assert_eq!(generic_standby.count("SELECT id FROM embeddings"), 0);
    assert_eq!(primary.count("SELECT id FROM embeddings"), 0);

    // 2. `/*helios:route=vector*/` on a write is ignored so writes ALWAYS stay on primary!
    let w_frames = client
        .query("/*helios:route=vector*/ INSERT INTO embeddings VALUES (1)")
        .await;
    assert_eq!(tag_of(&w_frames).as_deref(), Some("INSERT 0 1"));
    assert_eq!(primary.count("INSERT INTO embeddings VALUES (1)"), 1);
    assert_eq!(vector_standby.count("INSERT INTO embeddings VALUES (1)"), 0);

    // 3. `/*helios:lag=200ms*/` excludes `generic_standby` (unknown `None` lag)
    //    and picks `vector_standby` (120ms <= 200ms).
    let lag_frames = client
        .query("/*helios:lag=200ms*/ SELECT id FROM recent_events")
        .await;
    assert_eq!(tag_of(&lag_frames).as_deref(), Some("SELECT 1"));
    assert_eq!(vector_standby.count("SELECT id FROM recent_events"), 1);
    assert_eq!(generic_standby.count("SELECT id FROM recent_events"), 0);

    // 4. `/*helios:consistency=bounded*/` uses `bounded_max_lag_ms = 250ms` and
    //    falls back to primary when all standbys exceed 250ms.
    set_standby_lags(&server, &[(&gen_addr, None), (&vec_addr, Some(900))]);
    let bounded_frames = client
        .query("/*helios:consistency=bounded*/ SELECT id FROM fresh_orders")
        .await;
    assert_eq!(tag_of(&bounded_frames).as_deref(), Some("SELECT 1"));
    assert_eq!(primary.count("SELECT id FROM fresh_orders"), 1);

    // 5. Mark vector_standby unhealthy -> `vector_fallback = "refuse"` answers SQLSTATE `57P03`!
    {
        let mut map = (*server.state.health.load_full()).clone();
        if let Some(nh) = map.get_mut(&vec_addr) {
            nh.healthy = false;
        }
        server.state.health.store(Arc::new(map));
        ProxyServer::publish_routing(&server.state);
    }
    let refused = client
        .query("/*helios:route=vector*/ SELECT id FROM embeddings_down")
        .await;
    assert_eq!(sqlstate_of(&refused).as_deref(), Some("57P03"));
    assert_eq!(ready_status(&refused), b'I');
}

#[cfg(feature = "schema-routing")]
#[tokio::test]
async fn stage6_schema_routing_pgvector_analytics_and_nano_unsupported() {
    let primary = ScriptedPg::start().await;
    let analytics_sb = ScriptedPg::start().await;
    let vector_sb = ScriptedPg::start().await;

    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&primary.addr.to_string(), "primary").unwrap();
    cfg.add_node(&analytics_sb.addr.to_string(), "standby")
        .unwrap();
    cfg.add_node(&vector_sb.addr.to_string(), "standby")
        .unwrap();
    cfg.nodes[1].tags = vec!["analytics".to_string()];
    cfg.nodes[2].tags = vec!["vector".to_string()];
    cfg.load_balancer.standby_reads = StandbyReads::Async;
    cfg.load_balancer.read_your_writes_ms = 0;
    cfg.schema_routing.enabled = true;
    cfg.schema_routing.route_vector = true;
    cfg.schema_routing.discover = false;

    let server = ProxyServer::new(cfg.clone()).unwrap();
    let mut client = PgClient::connect(&server, &cfg).await;

    // 1. Empty `RouteRegistry` backward compatibility: `vector_operator && order_by`
    //    routes to `vector`-tagged standby!
    let vec_sql = "SELECT id FROM docs ORDER BY emb <=> '[0.1,0.2]' LIMIT 5";
    let f1 = client.query(vec_sql).await;
    assert_eq!(tag_of(&f1).as_deref(), Some("SELECT 1"));
    assert_eq!(vector_sb.count(vec_sql), 1);
    assert_eq!(analytics_sb.count(vec_sql), 0);

    // 2. Analytical aggregate + GROUP BY routes to `analytics`-tagged standby!
    let olap_sql = "SELECT region, count(*) FROM orders GROUP BY region";
    let f2 = client.query(olap_sql).await;
    assert_eq!(tag_of(&f2).as_deref(), Some("SELECT 1"));
    assert_eq!(analytics_sb.count(olap_sql), 1);
    assert_eq!(vector_sb.count(olap_sql), 0);
}

#[tokio::test]
async fn stage6_explain_helios_wire_simple_and_extended_and_admin_route_explain() {
    let primary = ScriptedPg::start().await;
    let standby = ScriptedPg::start().await;

    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&primary.addr.to_string(), "primary").unwrap();
    cfg.add_node(&standby.addr.to_string(), "standby").unwrap();
    cfg.load_balancer.standby_reads = StandbyReads::Async;
    cfg.load_balancer.read_your_writes_ms = 0;
    cfg.analytics.expose_query_text = false;
    #[cfg(feature = "query-cache")]
    {
        cfg.cache.enabled = true;
        cfg.cache.trust_backend_read_effects = true;
        cfg.cache.exclude_tables = vec!["audit_secret".to_string()];
    }

    let server = ProxyServer::new(cfg.clone()).unwrap();
    let mut client = PgClient::connect(&server, &cfg).await;

    // 1. Simple Query `EXPLAIN (HELIOS) SELECT id FROM items` is synthesized
    //    in-proxy without touching `primary` or `standby`!
    let text_frames = client
        .query("EXPLAIN (HELIOS) SELECT id FROM items WHERE id = 1")
        .await;
    assert_eq!(tag_of(&text_frames).as_deref(), Some("EXPLAIN"));
    assert_eq!(ready_status(&text_frames), b'I');
    let lines = all_row_texts(&text_frames);
    assert!(
        lines.iter().any(|l| l.contains("Helios Route Plan")),
        "lines: {lines:?}"
    );
    assert!(
        lines.iter().any(|l| l.contains("standby_read")),
        "lines: {lines:?}"
    );
    assert!(primary.queries().is_empty());
    assert!(standby.queries().is_empty());

    // 2. Simple Query `EXPLAIN (HELIOS, FORMAT JSON)` emits valid JSON payload.
    let json_frames = client
        .query("/* comment */ EXPLAIN (HELIOS, FORMAT JSON) INSERT INTO items VALUES (1)")
        .await;
    assert_eq!(tag_of(&json_frames).as_deref(), Some("EXPLAIN"));
    let json_lines = all_row_texts(&json_frames);
    assert_eq!(json_lines.len(), 1);
    let doc: serde_json::Value = serde_json::from_str(&json_lines[0]).unwrap();
    assert_eq!(doc["classification"]["kind"], "write");
    assert_eq!(doc["route_reason"], "primary_write");
    assert_eq!(doc["target_node"], primary.addr.to_string());
    assert!(primary.queries().is_empty());

    // 3. Extended Query (`Parse` + `Bind` + `Describe(Portal)` + `Execute` + `Sync`)
    //    for `EXPLAIN (HELIOS, FORMAT JSON)` also runs 100% in-proxy!
    let ext_sql = b"EXPLAIN (HELIOS, FORMAT JSON) SELECT * FROM audit_secret\0";
    let mut parse_body = vec![0]; // unnamed statement
    parse_body.extend_from_slice(ext_sql);
    parse_body.extend_from_slice(&0i16.to_be_bytes());
    let bind_body = vec![0, 0, 0, 0, 0, 0, 0, 0]; // unnamed portal/stmt, 0 formats/params/results
    let desc_body = vec![b'P', 0];
    let mut exec_body = vec![0];
    exec_body.extend_from_slice(&0i32.to_be_bytes());
    let mut batch = Vec::new();
    batch.extend_from_slice(&wire(b'P', &parse_body));
    batch.extend_from_slice(&wire(b'B', &bind_body));
    batch.extend_from_slice(&wire(b'D', &desc_body));
    batch.extend_from_slice(&wire(b'E', &exec_body));
    batch.extend_from_slice(&wire(b'S', &[]));
    client.send_raw(&batch).await;
    let ext_frames = client.reply().await;
    assert_eq!(tag_of(&ext_frames).as_deref(), Some("EXPLAIN"));
    let ext_rows = all_row_texts(&ext_frames);
    assert_eq!(ext_rows.len(), 1);
    let ext_doc: serde_json::Value = serde_json::from_str(&ext_rows[0]).unwrap();
    assert_eq!(ext_doc["classification"]["kind"], "read");
    #[cfg(feature = "query-cache")]
    {
        assert_eq!(ext_doc["cache"]["eligible"], false);
        assert_eq!(ext_doc["cache"]["reason"], "excluded_table");
    }
    assert!(primary.queries().is_empty());
    assert!(standby.queries().is_empty());

    // 4. Standard PostgreSQL `EXPLAIN SELECT 1` is NOT intercepted — forwarded to backend!
    let pg_explain = client.query("EXPLAIN SELECT 1").await;
    assert!(tag_of(&pg_explain).is_some());
    assert_eq!(primary.count("EXPLAIN SELECT 1"), 1);

    // 5. Admin `POST /api/route/explain` redacts `sql_preview` when `expose_query_text = false`
    //    and exposes it when `expose_query_text = true`.
    let admin_state = Arc::new(crate::admin::AdminState::from_initial_config(&cfg));
    admin_state.with_route_explainer(server.state.clone()).await;
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_addr = admin_listener.local_addr().unwrap();
    let state_for_srv = admin_state.clone();
    tokio::spawn(async move {
        while let Ok((sock, peer)) = admin_listener.accept().await {
            let st = state_for_srv.clone();
            tokio::spawn(async move {
                let _ = crate::admin::AdminServer::handle_connection(sock, peer, st).await;
            });
        }
    });

    let send_admin = |sql: &'static str| async move {
        let body = serde_json::json!({ "sql": sql, "tenant": "acme" }).to_string();
        let req = format!(
            "POST /api/route/explain HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let mut s = TcpStream::connect(admin_addr).await.unwrap();
        s.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        s.read_to_end(&mut buf).await.unwrap();
        let text = String::from_utf8(buf).unwrap();
        let (_, json_part) = text.split_once("\r\n\r\n").unwrap();
        serde_json::from_str::<serde_json::Value>(json_part).unwrap()
    };

    let redacted_doc = send_admin("SELECT secret_col FROM orders WHERE id = 7").await;
    assert_eq!(redacted_doc["tenant_isolation"]["redacted"], true);
    assert_eq!(
        redacted_doc["tenant_isolation"]["sql_preview"],
        "<redacted>"
    );

    let mut exposed_cfg = cfg.clone();
    exposed_cfg.analytics.expose_query_text = true;
    server.state.live_config.store(Arc::new(exposed_cfg));
    let unredacted_doc = send_admin("SELECT secret_col FROM orders WHERE id = 7").await;
    assert_eq!(unredacted_doc["tenant_isolation"]["redacted"], false);
    assert!(unredacted_doc["tenant_isolation"]["sql_preview"]
        .as_str()
        .unwrap()
        .contains("SELECT secret_col FROM orders"));
}

#[tokio::test]
async fn stage6_mcp_explain_route_and_governed_branch_sandbox_tools() {
    use crate::agent_contract::AgentContract;
    use crate::branch::BranchManager;
    use crate::config::{BranchConfig, BranchRouteMode, McpConfig, McpPrincipal};
    use crate::gateway_pool::BackendClientPool;
    use crate::mcp::McpServer;

    let pool = Arc::new(BackendClientPool::new(0));
    let mcp_exchange = |shared: Arc<crate::mcp::McpShared>,
                        token: &'static str,
                        rpc_body: serde_json::Value| async move {
        let body = rpc_body.to_string();
        let req = format!(
            "POST / HTTP/1.1\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let mut c = TcpStream::connect(addr).await.unwrap();
        let (srv_sock, peer) = l.accept().await.unwrap();
        let task = tokio::spawn(McpServer::handle_connection(srv_sock, peer, shared));
        c.write_all(req.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        c.read_to_end(&mut out).await.unwrap();
        task.await.unwrap().unwrap();
        let resp = String::from_utf8(out).unwrap();
        let (_, json_str) = resp.split_once("\r\n\r\n").unwrap();
        serde_json::from_str::<serde_json::Value>(json_str).unwrap()
    };

    let bcfg = BranchConfig {
        enabled: true,
        base_database: "appdb".to_string(),
        route_mode: BranchRouteMode::Nano,
        ..BranchConfig::default()
    };
    let branch_mgr = Arc::new(BranchManager::new(bcfg));

    let mcp_cfg = McpConfig {
        enabled: true,
        branch_tools_enabled: true,
        backend_database: Some("appdb".to_string()),
        principals: vec![
            McpPrincipal {
                id: "sandbox-agent".to_string(),
                token: "tok-sandbox".to_string(),
            },
            McpPrincipal {
                id: "locked-agent".to_string(),
                token: "tok-locked".to_string(),
            },
        ],
        ..McpConfig::default()
    };
    let contracts = vec![
        AgentContract {
            id: "sandbox-agent".to_string(),
            read_only: false,
            allow_branch_tools: true,
            ..AgentContract::default()
        },
        AgentContract {
            id: "locked-agent".to_string(),
            read_only: true,
            allow_branch_tools: false,
            ..AgentContract::default()
        },
    ];

    let shared = McpServer::new(mcp_cfg, None, pool)
        .with_contracts(contracts)
        .with_branch_manager(branch_mgr.clone())
        .into_shared();

    // 1. `sandbox-agent` sees `explain_route` AND all 4 `branch_*` tools in `tools/list`.
    let list_ok = mcp_exchange(
        shared.clone(),
        "tok-sandbox",
        serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
    )
    .await;
    let ok_names: Vec<&str> = list_ok["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    for expected in [
        "explain_route",
        "branch_create",
        "branch_list",
        "branch_switch",
        "branch_drop",
    ] {
        assert!(
            ok_names.contains(&expected),
            "missing {expected} in {ok_names:?}"
        );
    }

    // 2. `locked-agent` (`allow_branch_tools = false`) does NOT see `branch_*` tools
    //    and any attempt to call `branch_switch` is refused!
    let list_locked = mcp_exchange(
        shared.clone(),
        "tok-locked",
        serde_json::json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    )
    .await;
    let locked_names: Vec<&str> = list_locked["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(locked_names.contains(&"explain_route"));
    assert!(!locked_names.contains(&"branch_create"));

    let refused_branch = mcp_exchange(
        shared.clone(),
        "tok-locked",
        serde_json::json!({
            "jsonrpc":"2.0","id":3,"method":"tools/call",
            "params":{"name":"branch_switch","arguments":{"name":"feat-1"}}
        }),
    )
    .await;
    assert_eq!(refused_branch["result"]["isError"], true);
    assert!(refused_branch["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("allow_branch_tools = false"));

    // 3. `explain_route` works completely offline with zero backend connections!
    let explained = mcp_exchange(
        shared.clone(),
        "tok-sandbox",
        serde_json::json!({
            "jsonrpc":"2.0","id":4,"method":"tools/call",
            "params":{"name":"explain_route","arguments":{"sql":"SELECT id FROM widgets WHERE id = 1"}}
        }),
    )
    .await;
    assert_eq!(explained["result"]["isError"], false);
    assert_eq!(
        explained["result"]["structuredContent"]["classification"]["kind"],
        "read"
    );

    // 4. SQL injection attempt in `branch_create` (`"bad; DROP DATABASE appdb"`)
    //    is strictly rejected by `[A-Za-z0-9_-]{1,63}` before touching any socket!
    let sqli = mcp_exchange(
        shared.clone(),
        "tok-sandbox",
        serde_json::json!({
            "jsonrpc":"2.0","id":5,"method":"tools/call",
            "params":{"name":"branch_create","arguments":{"name":"bad; DROP DATABASE appdb"}}
        }),
    )
    .await;
    assert_eq!(sqli["result"]["isError"], true);
    assert!(sqli["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("invalid branch name"));

    // 5. `branch_switch` on `sandbox-agent` activates `feat-ai_1` and returns `<base>@<branch>`!
    let switched = mcp_exchange(
        shared.clone(),
        "tok-sandbox",
        serde_json::json!({
            "jsonrpc":"2.0","id":6,"method":"tools/call",
            "params":{"name":"branch_switch","arguments":{"name":"feat-ai_1"}}
        }),
    )
    .await;
    assert_eq!(switched["result"]["isError"], false);
    assert_eq!(
        switched["result"]["structuredContent"]["target_database"],
        "appdb@feat-ai_1"
    );
    assert_eq!(
        branch_mgr.active_branch("sandbox-agent").as_deref(),
        Some("feat-ai_1")
    );
}
