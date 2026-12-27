//! Black-box admission matrix integration test (6 entry points x 8 policies = 48 cells).
//!
//! Spawns a real in-process [`ProxyServer`] (PG wire + HTTP `/sql` + MCP + GraphQL
//! gateways) pointed at an in-test mock PostgreSQL backend (or two mock shard backends
//! for E6) and verifies the exact SQL text delivered to the backend — or that nothing
//! reached the backend and the client received the typed refusal.
//!
//! Canonical admission order verified across every entry point:
//! anomaly observation -> plugin `pre_query`/`rewrite` hooks -> `[query_rewrite]` rules
//! -> `[multi_tenancy]` row filter -> `[rate_limit]` charged on the final SQL.

#![forbid(unsafe_code)]
#![cfg(all(
    feature = "query-rewriting",
    feature = "multi-tenancy",
    feature = "wasm-plugins",
    feature = "rate-limiting",
    feature = "graphql-gateway",
    feature = "anomaly-detection",
))]

#[path = "common_tmp.rs"]
mod common_tmp;

use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use heliosdb_proxy::config::{
    GqlTableToml, KeyFamily, NodeConfig, NodeRole, ProxyConfig, RateLimitExceededAction,
    RateLimitKeyBy, RewriteRuleToml, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig,
    TableShardClass,
};
use heliosdb_proxy::server::ProxyServer;
use heliosdb_proxy::sharding::{hdb_slot_v1, KeyDatum};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const MARKER_TABLE: &str = "adm_orders";
const TENANT_NAME: &str = "acme";
const TENANT_HEADER: &str = "X-Helios-Tenant";
const BLOCK_REASON: &str = "blocked by admission-matrix plugin";
const SHARD_KEY_VALUE: i64 = 42;

const BASE_SIMPLE_SQL: &str = "SELECT id FROM adm_orders";
const BASE_GQL_SQL: &str = r#"SELECT "id" FROM adm_orders"#;
const BASE_SHARDED_SQL: &str = "SELECT id FROM adm_orders WHERE shard_id = 42";

// ── Matrix dimensions ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryPoint {
    E1PgSimple,
    E2PgExtended,
    E3HttpSql,
    E4McpQuery,
    E5Graphql,
    E6Sharded,
}

impl EntryPoint {
    const ALL: [Self; 6] = [
        Self::E1PgSimple,
        Self::E2PgExtended,
        Self::E3HttpSql,
        Self::E4McpQuery,
        Self::E5Graphql,
        Self::E6Sharded,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::E1PgSimple => "E1:pg_simple",
            Self::E2PgExtended => "E2:pg_extended",
            Self::E3HttpSql => "E3:http_sql",
            Self::E4McpQuery => "E4:mcp_query",
            Self::E5Graphql => "E5:graphql",
            Self::E6Sharded => "E6:sharded_simple",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Policy {
    P1None,
    P2QueryRewrite,
    P3MultiTenancy,
    P4RewriteThenTenancy,
    P5PluginRewrite,
    P6PluginBlock,
    P7RateLimit,
    P8Stacked,
}

impl Policy {
    const ALL: [Self; 8] = [
        Self::P1None,
        Self::P2QueryRewrite,
        Self::P3MultiTenancy,
        Self::P4RewriteThenTenancy,
        Self::P5PluginRewrite,
        Self::P6PluginBlock,
        Self::P7RateLimit,
        Self::P8Stacked,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::P1None => "P1:none",
            Self::P2QueryRewrite => "P2:query_rewrite",
            Self::P3MultiTenancy => "P3:multi_tenancy",
            Self::P4RewriteThenTenancy => "P4:rewrite+tenancy",
            Self::P5PluginRewrite => "P5:plugin_rewrite",
            Self::P6PluginBlock => "P6:plugin_block",
            Self::P7RateLimit => "P7:rate_limit",
            Self::P8Stacked => "P8:stacked",
        }
    }

    const fn needs_tenant_identity(self) -> bool {
        matches!(
            self,
            Self::P3MultiTenancy | Self::P4RewriteThenTenancy | Self::P8Stacked
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExpectedOutcome {
    Sql(&'static str),
    PluginBlock,
    RateLimited,
}

fn expected_outcome(policy: Policy, entry: EntryPoint) -> ExpectedOutcome {
    match (policy, entry) {
        (Policy::P1None, EntryPoint::E5Graphql) => ExpectedOutcome::Sql(BASE_GQL_SQL),
        (Policy::P1None, EntryPoint::E6Sharded) => ExpectedOutcome::Sql(BASE_SHARDED_SQL),
        (Policy::P1None, _) => ExpectedOutcome::Sql(BASE_SIMPLE_SQL),

        (Policy::P2QueryRewrite, EntryPoint::E5Graphql) => {
            ExpectedOutcome::Sql(r#"SELECT "id" FROM adm_orders_v2"#)
        }
        (Policy::P2QueryRewrite, EntryPoint::E6Sharded) => {
            ExpectedOutcome::Sql("SELECT id FROM adm_orders_v2 WHERE shard_id = 42")
        }
        (Policy::P2QueryRewrite, _) => ExpectedOutcome::Sql("SELECT id FROM adm_orders_v2"),

        (Policy::P3MultiTenancy, EntryPoint::E5Graphql) => ExpectedOutcome::Sql(
            r#"SELECT "id" FROM adm_orders WHERE adm_orders.tenant_id = 'acme'"#,
        ),
        (Policy::P3MultiTenancy, EntryPoint::E6Sharded) => ExpectedOutcome::Sql(
            "SELECT id FROM adm_orders WHERE adm_orders.tenant_id = 'acme' AND shard_id = 42",
        ),
        (Policy::P3MultiTenancy, _) => {
            ExpectedOutcome::Sql("SELECT id FROM adm_orders WHERE adm_orders.tenant_id = 'acme'")
        }

        (Policy::P4RewriteThenTenancy, EntryPoint::E5Graphql) => ExpectedOutcome::Sql(
            r#"SELECT "id" FROM adm_orders_v2 WHERE adm_orders_v2.tenant_id = 'acme'"#,
        ),
        (Policy::P4RewriteThenTenancy, EntryPoint::E6Sharded) => ExpectedOutcome::Sql(
            "SELECT id FROM adm_orders_v2 WHERE adm_orders_v2.tenant_id = 'acme' AND shard_id = 42",
        ),
        (Policy::P4RewriteThenTenancy, _) => ExpectedOutcome::Sql(
            "SELECT id FROM adm_orders_v2 WHERE adm_orders_v2.tenant_id = 'acme'",
        ),

        (Policy::P5PluginRewrite, EntryPoint::E5Graphql) => {
            ExpectedOutcome::Sql(r#"SELECT "id" FROM adm_orders_p1"#)
        }
        (Policy::P5PluginRewrite, EntryPoint::E6Sharded) => {
            ExpectedOutcome::Sql("SELECT id FROM adm_orders_p1 WHERE shard_id = 42")
        }
        (Policy::P5PluginRewrite, _) => ExpectedOutcome::Sql("SELECT id FROM adm_orders_p1"),

        (Policy::P6PluginBlock, _) => ExpectedOutcome::PluginBlock,
        (Policy::P7RateLimit, _) => ExpectedOutcome::RateLimited,

        (Policy::P8Stacked, EntryPoint::E5Graphql) => ExpectedOutcome::Sql(
            r#"SELECT "id" FROM adm_orders_v2 WHERE adm_orders_v2.tenant_id = 'acme'"#,
        ),
        (Policy::P8Stacked, EntryPoint::E6Sharded) => ExpectedOutcome::Sql(
            "SELECT id FROM adm_orders_v2 WHERE adm_orders_v2.tenant_id = 'acme' AND shard_id = 42",
        ),
        (Policy::P8Stacked, _) => ExpectedOutcome::Sql(
            "SELECT id FROM adm_orders_v2 WHERE adm_orders_v2.tenant_id = 'acme'",
        ),
    }
}

// ── Inline WAT WASM plugins ──────────────────────────────────────────────────

/// `pre_query` plugin that inspects the JSON-serialized `QueryContext`, extracts the
/// `"query"` string value (preserving JSON escapes such as `\"`), replaces un-suffixed
/// `adm_orders` with `adm_orders_p1`, and returns `{"kind":"rewrite","sql":"..."}`.
/// Any query not mentioning `adm_orders` returns `0` (`Continue`).
fn write_rewrite_plugin(dir: &Path) {
    let wat = r#"
(module
  (memory (export "memory") 1)

  (data (i32.const 1024) "{\"kind\":\"rewrite\",\"sql\":\"")
  (data (i32.const 1100) "adm_orders")
  (data (i32.const 1120) "adm_orders_p1")
  (data (i32.const 1200) "{\"query\":\"")

  (func (export "alloc") (param $n i32) (result i32)
    (i32.const 4096))

  (func (export "dealloc") (param $ptr i32) (param $n i32))

  (func $memeq (param $a i32) (param $b i32) (param $len i32) (result i32)
    (local $k i32)
    (block $done
      (loop $cmp
        (br_if $done (i32.ge_u (local.get $k) (local.get $len)))
        (if (i32.ne
              (i32.load8_u (i32.add (local.get $a) (local.get $k)))
              (i32.load8_u (i32.add (local.get $b) (local.get $k))))
          (then (return (i32.const 0))))
        (local.set $k (i32.add (local.get $k) (i32.const 1)))
        (br $cmp)))
    (i32.const 1))

  (func $memcpy (param $dst i32) (param $src i32) (param $len i32)
    (local $k i32)
    (block $done
      (loop $cp
        (br_if $done (i32.ge_u (local.get $k) (local.get $len)))
        (i32.store8
          (i32.add (local.get $dst) (local.get $k))
          (i32.load8_u (i32.add (local.get $src) (local.get $k))))
        (local.set $k (i32.add (local.get $k) (i32.const 1)))
        (br $cp))))

  (func (export "pre_query") (param $in_ptr i32) (param $in_len i32) (result i64)
    (local $i i32)
    (local $end i32)
    (local $out i32)
    (local $matched i32)
    (local $b i32)
    (local $next_b i32)

    ;; Need at least {"query":""} (12 bytes) and exact prefix {"query":"
    (if (i32.lt_u (local.get $in_len) (i32.const 12))
      (then (return (i64.const 0))))
    (if (i32.eqz (call $memeq (local.get $in_ptr) (i32.const 1200) (i32.const 10)))
      (then (return (i64.const 0))))

    ;; Write static JSON response prefix at 16384 (25 bytes).
    (call $memcpy (i32.const 16384) (i32.const 1024) (i32.const 25))
    (local.set $out (i32.const 16409))
    (local.set $i (i32.add (local.get $in_ptr) (i32.const 10)))
    (local.set $end (i32.add (local.get $in_ptr) (local.get $in_len)))

    (block $finished
      (loop $scan
        (if (i32.ge_u (local.get $i) (local.get $end))
          (then (return (i64.const 0))))
        (local.set $b (i32.load8_u (local.get $i)))

        ;; Unescaped closing quote ends the SQL string.
        (br_if $finished (i32.eq (local.get $b) (i32.const 34)))

        ;; Preserve JSON escape pair (e.g. \") verbatim.
        (if (i32.eq (local.get $b) (i32.const 92))
          (then
            (i32.store8 (local.get $out) (local.get $b))
            (local.set $out (i32.add (local.get $out) (i32.const 1)))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (if (i32.lt_u (local.get $i) (local.get $end))
              (then
                (i32.store8 (local.get $out) (i32.load8_u (local.get $i)))
                (local.set $out (i32.add (local.get $out) (i32.const 1)))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))))
            (br $scan)))

        ;; Replace bare `adm_orders` (not followed by `_`) with `adm_orders_p1`.
        (if (i32.le_u (i32.add (local.get $i) (i32.const 10)) (local.get $end))
          (then
            (if (call $memeq (local.get $i) (i32.const 1100) (i32.const 10))
              (then
                (local.set $next_b
                  (if (result i32)
                    (i32.lt_u (i32.add (local.get $i) (i32.const 10)) (local.get $end))
                    (then (i32.load8_u (i32.add (local.get $i) (i32.const 10))))
                    (else (i32.const 0))))
                (if (i32.ne (local.get $next_b) (i32.const 95))
                  (then
                    (call $memcpy (local.get $out) (i32.const 1120) (i32.const 13))
                    (local.set $out (i32.add (local.get $out) (i32.const 13)))
                    (local.set $i (i32.add (local.get $i) (i32.const 10)))
                    (local.set $matched (i32.const 1))
                    (br $scan)))))))

        (i32.store8 (local.get $out) (local.get $b))
        (local.set $out (i32.add (local.get $out) (i32.const 1)))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $scan)))

    (if (i32.eqz (local.get $matched))
      (then (return (i64.const 0))))

    ;; Append closing `"}`
    (i32.store8 (local.get $out) (i32.const 34))
    (i32.store8 (i32.add (local.get $out) (i32.const 1)) (i32.const 125))
    (local.set $out (i32.add (local.get $out) (i32.const 2)))

    (i64.or
      (i64.shl (i64.const 16384) (i64.const 32))
      (i64.extend_i32_u (i32.sub (local.get $out) (i32.const 16384)))))
)
"#;
    let wasm = wat::parse_str(wat).expect("parse rewrite plugin WAT");
    std::fs::write(dir.join("10-adm-rewrite.wasm"), wasm).expect("write rewrite wasm");
    std::fs::write(
        dir.join("10-adm-rewrite.json"),
        json!({
            "name": "adm-rewrite",
            "version": "1.0.0",
            "hooks": ["pre_query"]
        })
        .to_string(),
    )
    .expect("write rewrite manifest");
}

/// `pre_query` plugin that blocks any query mentioning `adm_orders` and lets all
/// other statements (health probes, `SELECT 1`, etc.) continue.
fn write_block_plugin(dir: &Path) {
    let block_json = json!({
        "kind": "block",
        "reason": BLOCK_REASON,
    })
    .to_string();
    let payload_hex: String = block_json.bytes().map(|b| format!("\\{b:02x}")).collect();
    let wat = format!(
        r#"
(module
  (memory (export "memory") 1)

  (data (i32.const 1024) "{payload_hex}")
  (data (i32.const 1100) "adm_orders")

  (func (export "alloc") (param $n i32) (result i32)
    (i32.const 4096))

  (func (export "dealloc") (param $ptr i32) (param $n i32))

  (func $memeq (param $a i32) (param $b i32) (param $len i32) (result i32)
    (local $k i32)
    (block $done
      (loop $cmp
        (br_if $done (i32.ge_u (local.get $k) (local.get $len)))
        (if (i32.ne
              (i32.load8_u (i32.add (local.get $a) (local.get $k)))
              (i32.load8_u (i32.add (local.get $b) (local.get $k))))
          (then (return (i32.const 0))))
        (local.set $k (i32.add (local.get $k) (i32.const 1)))
        (br $cmp)))
    (i32.const 1))

  (func (export "pre_query") (param $in_ptr i32) (param $in_len i32) (result i64)
    (local $i i32)
    (local $limit i32)
    (if (i32.lt_u (local.get $in_len) (i32.const 10))
      (then (return (i64.const 0))))
    (local.set $i (local.get $in_ptr))
    (local.set $limit
      (i32.add (local.get $in_ptr) (i32.sub (local.get $in_len) (i32.const 10))))
    (block $done
      (loop $scan
        (br_if $done (i32.gt_u (local.get $i) (local.get $limit)))
        (if (call $memeq (local.get $i) (i32.const 1100) (i32.const 10))
          (then
            (return
              (i64.or
                (i64.shl (i64.const 1024) (i64.const 32))
                (i64.const {payload_len})))))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $scan)))
    (i64.const 0))
)
"#,
        payload_len = block_json.len(),
    );
    let wasm = wat::parse_str(&wat).expect("parse block plugin WAT");
    std::fs::write(dir.join("10-adm-block.wasm"), wasm).expect("write block wasm");
    std::fs::write(
        dir.join("10-adm-block.json"),
        json!({
            "name": "adm-block",
            "version": "1.0.0",
            "hooks": ["pre_query"]
        })
        .to_string(),
    )
    .expect("write block manifest");
}

// ── In-test mock PostgreSQL backend ──────────────────────────────────────────

fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn pg_param_status(k: &str, v: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(k.len() + v.len() + 2);
    body.extend_from_slice(k.as_bytes());
    body.push(0);
    body.extend_from_slice(v.as_bytes());
    body.push(0);
    pg_frame(b'S', &body)
}

fn pg_row_desc(col_name: &str) -> Vec<u8> {
    let mut desc = Vec::new();
    desc.extend_from_slice(&1u16.to_be_bytes());
    desc.extend_from_slice(col_name.as_bytes());
    desc.push(0);
    desc.extend_from_slice(&0u32.to_be_bytes());
    desc.extend_from_slice(&0u16.to_be_bytes());
    desc.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
    desc.extend_from_slice(&(-1i16).to_be_bytes());
    desc.extend_from_slice(&(-1i32).to_be_bytes());
    desc.extend_from_slice(&0u16.to_be_bytes());
    pg_frame(b'T', &desc)
}

fn pg_data_row(val: &str) -> Vec<u8> {
    let mut dr = Vec::new();
    dr.extend_from_slice(&1u16.to_be_bytes());
    dr.extend_from_slice(&(val.len() as i32).to_be_bytes());
    dr.extend_from_slice(val.as_bytes());
    pg_frame(b'D', &dr)
}

fn pg_cmd_complete(tag: &str) -> Vec<u8> {
    let mut body = tag.as_bytes().to_vec();
    body.push(0);
    pg_frame(b'C', &body)
}

fn pg_reply_for_sql(sql: &str, include_desc: bool, tx_status: &mut u8) -> Vec<u8> {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("BEGIN") || upper.starts_with("START TRANSACTION") {
        *tx_status = b'T';
        return pg_cmd_complete("BEGIN");
    }
    if upper.starts_with("COMMIT") || upper == "END" {
        *tx_status = b'I';
        return pg_cmd_complete("COMMIT");
    }
    if upper.starts_with("ROLLBACK") || upper.starts_with("ABORT") {
        *tx_status = b'I';
        return pg_cmd_complete("ROLLBACK");
    }
    if upper.starts_with("SET ") {
        return pg_cmd_complete("SET");
    }
    if upper.starts_with("RESET ") {
        return pg_cmd_complete("RESET");
    }
    if upper == "DISCARD ALL" {
        return pg_cmd_complete("DISCARD ALL");
    }
    let (col, val) = if upper.contains("HAS_TABLE_PRIVILEGE") {
        ("can_write", "f")
    } else if upper.contains("PG_IS_IN_RECOVERY") {
        ("pg_is_in_recovery", "f")
    } else {
        ("id", "1")
    };
    let mut out = Vec::new();
    if include_desc {
        out.extend_from_slice(&pg_row_desc(col));
    }
    out.extend_from_slice(&pg_data_row(val));
    out.extend_from_slice(&pg_cmd_complete("SELECT 1"));
    out
}

struct MockPg {
    addr: SocketAddr,
    recorded: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Drop for MockPg {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockPg {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock pg");
        let addr = listener.local_addr().expect("mock pg addr");
        let recorded: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let rec_loop = Arc::clone(&recorded);
        let task = tokio::spawn(async move {
            let mut conn_id = 0u32;
            while let Ok((stream, _)) = listener.accept().await {
                conn_id = conn_id.wrapping_add(1);
                let rec = Arc::clone(&rec_loop);
                tokio::spawn(async move {
                    let _ = Self::serve(stream, conn_id, rec).await;
                });
            }
        });
        Self {
            addr,
            recorded,
            task,
        }
    }

    fn clear_recorded(&self) {
        self.recorded.lock().expect("lock recorded").clear();
    }

    /// Recorded SQL statements touching our marker table (`adm_orders*`),
    /// excluding proxy health/probe/introspection traffic.
    fn marker_queries(&self) -> Vec<String> {
        self.recorded
            .lock()
            .expect("lock recorded")
            .iter()
            .filter(|sql| sql.contains(MARKER_TABLE))
            .cloned()
            .collect()
    }

    async fn serve(
        mut stream: TcpStream,
        conn_id: u32,
        recorded: Arc<Mutex<Vec<String>>>,
    ) -> std::io::Result<()> {
        // Startup handshake (declining SSLRequest 80877103 if sent).
        loop {
            let len = stream.read_u32().await? as usize;
            if len < 4 {
                return Ok(());
            }
            let mut body = vec![0u8; len - 4];
            stream.read_exact(&mut body).await?;
            if body.len() >= 4 && u32::from_be_bytes(body[..4].try_into().unwrap()) == 80_877_103 {
                stream.write_all(b"N").await?;
                continue;
            }
            break;
        }

        let mut key_body = Vec::with_capacity(8);
        key_body.extend_from_slice(&conn_id.to_be_bytes());
        key_body.extend_from_slice(&(conn_id.wrapping_add(1000)).to_be_bytes());

        let mut hello = Vec::new();
        hello.extend_from_slice(&pg_frame(b'R', &0u32.to_be_bytes()));
        hello.extend_from_slice(&pg_param_status("server_version", "16.4"));
        hello.extend_from_slice(&pg_param_status("client_encoding", "UTF8"));
        hello.extend_from_slice(&pg_param_status("server_encoding", "UTF8"));
        hello.extend_from_slice(&pg_param_status("standard_conforming_strings", "on"));
        hello.extend_from_slice(&pg_frame(b'K', &key_body));
        hello.extend_from_slice(&pg_frame(b'Z', b"I"));
        stream.write_all(&hello).await?;

        let mut tx_status = b'I';
        let mut last_parsed_sql = String::new();
        let mut described_portal = false;
        let mut ext_reply = Vec::new();

        loop {
            let tag = match stream.read_u8().await {
                Ok(t) => t,
                Err(_) => return Ok(()),
            };
            let len = stream.read_u32().await? as usize;
            if len < 4 {
                return Ok(());
            }
            let mut body = vec![0u8; len - 4];
            stream.read_exact(&mut body).await?;

            match tag {
                b'X' => return Ok(()),
                b'Q' => {
                    let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                    let sql = String::from_utf8_lossy(&body[..end]).into_owned();
                    recorded.lock().expect("lock recorded").push(sql.clone());
                    let mut reply = pg_reply_for_sql(&sql, true, &mut tx_status);
                    reply.extend_from_slice(&pg_frame(b'Z', &[tx_status]));
                    stream.write_all(&reply).await?;
                }
                b'P' => {
                    // stmt_name\0 query\0 u16_num_params ...
                    if let Some(stmt_end) = body.iter().position(|&b| b == 0) {
                        let after = &body[stmt_end + 1..];
                        let q_end = after.iter().position(|&b| b == 0).unwrap_or(after.len());
                        last_parsed_sql = String::from_utf8_lossy(&after[..q_end]).into_owned();
                        recorded
                            .lock()
                            .expect("lock recorded")
                            .push(last_parsed_sql.clone());
                    }
                    described_portal = false;
                    ext_reply.extend_from_slice(&pg_frame(b'1', &[]));
                }
                b'B' => {
                    described_portal = false;
                    ext_reply.extend_from_slice(&pg_frame(b'2', &[]));
                }
                b'D' => {
                    let col = if last_parsed_sql
                        .to_ascii_uppercase()
                        .contains("HAS_TABLE_PRIVILEGE")
                    {
                        "can_write"
                    } else {
                        "id"
                    };
                    if body.first().copied() == Some(b'S') {
                        ext_reply.extend_from_slice(&pg_frame(b't', &0u16.to_be_bytes()));
                        ext_reply.extend_from_slice(&pg_row_desc(col));
                    } else {
                        described_portal = true;
                        ext_reply.extend_from_slice(&pg_row_desc(col));
                    }
                }
                b'E' => {
                    let reply =
                        pg_reply_for_sql(&last_parsed_sql, !described_portal, &mut tx_status);
                    ext_reply.extend_from_slice(&reply);
                }
                b'C' => {
                    ext_reply.extend_from_slice(&pg_frame(b'3', &[]));
                }
                b'H' if !ext_reply.is_empty() => {
                    stream.write_all(&ext_reply).await?;
                    ext_reply.clear();
                }
                b'S' => {
                    ext_reply.extend_from_slice(&pg_frame(b'Z', &[tx_status]));
                    stream.write_all(&ext_reply).await?;
                    ext_reply.clear();
                    described_portal = false;
                }
                _ => {}
            }
        }
    }
}

// ── Minimal PG-wire & HTTP clients ───────────────────────────────────────────

struct PgWireClient {
    stream: TcpStream,
}

impl PgWireClient {
    async fn connect(addr: SocketAddr, params: &[(&str, &str)]) -> Result<Self, String> {
        let mut stream = tokio::time::timeout(IO_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| format!("connect timeout to {addr}"))?
            .map_err(|e| format!("connect error to {addr}: {e}"))?;
        let _ = stream.set_nodelay(true);

        let mut body = Vec::new();
        body.extend_from_slice(&196_608u32.to_be_bytes()); // protocol 3.0
        for &(k, v) in params {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut pkt = ((body.len() + 4) as u32).to_be_bytes().to_vec();
        pkt.extend_from_slice(&body);
        stream
            .write_all(&pkt)
            .await
            .map_err(|e| format!("startup write: {e}"))?;

        let mut client = Self { stream };
        let frames = client.read_until_ready().await?;
        if let Some(code) = sqlstate_of(&frames) {
            return Err(format!(
                "startup error SQLSTATE {code}: {:?}",
                error_message_of(&frames)
            ));
        }
        Ok(client)
    }

    async fn simple_query(&mut self, sql: &str) -> Result<Vec<Vec<u8>>, String> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.stream
            .write_all(&pg_frame(b'Q', &body))
            .await
            .map_err(|e| format!("write Q: {e}"))?;
        self.read_until_ready().await
    }

    async fn extended_query_unnamed(&mut self, sql: &str) -> Result<Vec<Vec<u8>>, String> {
        let mut wire = Vec::new();
        // Parse: unnamed statement, sql, 0 param types
        let mut p = Vec::new();
        p.push(0);
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&0u16.to_be_bytes());
        wire.extend_from_slice(&pg_frame(b'P', &p));
        // Bind: unnamed portal, unnamed statement, 0 param formats, 0 params, 0 result formats
        let mut b = Vec::new();
        b.push(0);
        b.push(0);
        b.extend_from_slice(&0u16.to_be_bytes());
        b.extend_from_slice(&0u16.to_be_bytes());
        b.extend_from_slice(&0u16.to_be_bytes());
        wire.extend_from_slice(&pg_frame(b'B', &b));
        // Describe unnamed portal
        wire.extend_from_slice(&pg_frame(b'D', &[b'P', 0]));
        // Execute unnamed portal, unlimited rows
        wire.extend_from_slice(&pg_frame(b'E', &[0, 0, 0, 0, 0]));
        // Sync
        wire.extend_from_slice(&pg_frame(b'S', &[]));

        self.stream
            .write_all(&wire)
            .await
            .map_err(|e| format!("write extended batch: {e}"))?;
        self.read_until_ready().await
    }

    async fn read_until_ready(&mut self) -> Result<Vec<Vec<u8>>, String> {
        let mut frames = Vec::new();
        tokio::time::timeout(IO_TIMEOUT, async {
            loop {
                let mut hdr = [0u8; 5];
                self.stream
                    .read_exact(&mut hdr)
                    .await
                    .map_err(|e| format!("read pg header: {e}"))?;
                let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                let mut frame = hdr.to_vec();
                frame.resize(len + 1, 0);
                self.stream
                    .read_exact(&mut frame[5..])
                    .await
                    .map_err(|e| format!("read pg body: {e}"))?;
                let tag = frame[0];
                frames.push(frame);
                if tag == b'Z' {
                    return Ok(frames);
                }
            }
        })
        .await
        .map_err(|_| "timeout waiting for PG ReadyForQuery".to_string())?
    }
}

fn sqlstate_of(frames: &[Vec<u8>]) -> Option<String> {
    frames.iter().find(|f| f[0] == b'E').and_then(|f| {
        f[5..]
            .split(|&b| b == 0)
            .find_map(|field| field.strip_prefix(b"C"))
            .map(|c| String::from_utf8_lossy(c).into_owned())
    })
}

fn error_message_of(frames: &[Vec<u8>]) -> Option<String> {
    frames.iter().find(|f| f[0] == b'E').and_then(|f| {
        f[5..]
            .split(|&b| b == 0)
            .find_map(|field| field.strip_prefix(b"M"))
            .map(|m| String::from_utf8_lossy(m).into_owned())
    })
}

async fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Result<(u16, String), String> {
    let mut stream = tokio::time::timeout(IO_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(|_| format!("HTTP connect timeout to {addr}"))?
        .map_err(|e| format!("HTTP connect error to {addr}: {e}"))?;

    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for &(k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);

    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("HTTP write error: {e}"))?;

    let mut raw = Vec::new();
    tokio::time::timeout(IO_TIMEOUT, stream.read_to_end(&mut raw))
        .await
        .map_err(|_| format!("HTTP read timeout from {addr}"))?
        .map_err(|e| format!("HTTP read error: {e}"))?;

    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response: {text:?}"))?;
    let status_line = head.lines().next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("bad HTTP status line: {status_line:?}"))?;
    Ok((status, resp_body.to_string()))
}

// ── Port & daemon harness ────────────────────────────────────────────────────

fn reserve_port() -> SocketAddr {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicU16, Ordering};
    use std::sync::{Mutex, OnceLock};

    static NEXT_OFFSET: AtomicU16 = AtomicU16::new(0);
    static CLAIMED: OnceLock<Mutex<HashSet<u16>>> = OnceLock::new();
    let claimed = CLAIMED.get_or_init(|| Mutex::new(HashSet::new()));

    // Stay below Linux's default ephemeral range (32768..60999) and never hand
    // out a port twice in one test binary (ProxyServer binds SO_REUSEPORT).
    for _ in 0..6000 {
        let port = 25500 + (NEXT_OFFSET.fetch_add(1, Ordering::Relaxed) % 6000);
        let mut guard = claimed.lock().expect("port registry lock");
        if !guard.contains(&port) {
            if let Ok(listener) = StdTcpListener::bind(("127.0.0.1", port)) {
                let addr = listener.local_addr().expect("bound addr");
                guard.insert(port);
                return addr;
            }
        }
    }
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("ephemeral port addr")
}

async fn wait_tcp_ready(addr: SocketAddr) {
    let deadline = tokio::time::Instant::now() + IO_TIMEOUT;
    loop {
        if let Ok(stream) = TcpStream::connect(addr).await {
            drop(stream);
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for listener on {addr}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_http_health(addr: SocketAddr, path: &str) {
    let deadline = tokio::time::Instant::now() + IO_TIMEOUT;
    loop {
        if let Ok((200, _)) = http_request(addr, "GET", path, &[], "").await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for HTTP health {addr}{path}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_mcp_ping(addr: SocketAddr, policy: Policy) {
    let deadline = tokio::time::Instant::now() + IO_TIMEOUT;
    let body = json!({"jsonrpc": "2.0", "id": 0, "method": "ping"}).to_string();
    let hdrs = gateway_headers(policy);
    loop {
        if let Ok((200, _)) = http_request(addr, "POST", "/", &hdrs, &body).await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for MCP ping on {addr}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn configure_policy(config: &mut ProxyConfig, policy: Policy, plugin_dir: Option<&Path>) {
    match policy {
        Policy::P1None => {}
        Policy::P2QueryRewrite => {
            config.query_rewrite.enabled = true;
            config.query_rewrite.rules.push(RewriteRuleToml {
                match_table: Some(MARKER_TABLE.to_string()),
                replace_table_with: Some("adm_orders_v2".to_string()),
                ..Default::default()
            });
        }
        Policy::P3MultiTenancy => {
            config.multi_tenancy.enabled = true;
            config.multi_tenancy.identify_by = "application_name".to_string();
            config.multi_tenancy.tenant_column = "tenant_id".to_string();
            config.multi_tenancy.tenants = vec![TENANT_NAME.to_string()];
            config.multi_tenancy.tenant_tables = vec![MARKER_TABLE.to_string()];
        }
        Policy::P4RewriteThenTenancy => {
            config.query_rewrite.enabled = true;
            config.query_rewrite.rules.push(RewriteRuleToml {
                match_table: Some(MARKER_TABLE.to_string()),
                replace_table_with: Some("adm_orders_v2".to_string()),
                ..Default::default()
            });
            // Only the rewritten table name is registered for tenant filtering:
            // proves `[query_rewrite]` executes before `[multi_tenancy]`.
            config.multi_tenancy.enabled = true;
            config.multi_tenancy.identify_by = "application_name".to_string();
            config.multi_tenancy.tenant_column = "tenant_id".to_string();
            config.multi_tenancy.tenants = vec![TENANT_NAME.to_string()];
            config.multi_tenancy.tenant_tables = vec!["adm_orders_v2".to_string()];
        }
        Policy::P5PluginRewrite => {
            let dir = plugin_dir.expect("plugin dir for P5");
            write_rewrite_plugin(dir);
            config.plugins.enabled = true;
            config.plugins.plugin_dir = dir.to_string_lossy().into_owned();
            config.plugins.fuel_metering = false;
            config.plugins.memory_limit_mb = 4;
        }
        Policy::P6PluginBlock => {
            let dir = plugin_dir.expect("plugin dir for P6");
            write_block_plugin(dir);
            config.plugins.enabled = true;
            config.plugins.plugin_dir = dir.to_string_lossy().into_owned();
            config.plugins.fuel_metering = false;
            config.plugins.memory_limit_mb = 4;
        }
        Policy::P7RateLimit => {
            config.rate_limit.enabled = true;
            config.rate_limit.default_qps = 1;
            config.rate_limit.default_burst = 1;
            config.rate_limit.window_max_requests = 1;
            config.rate_limit.window_secs = 60;
            config.rate_limit.key_by = RateLimitKeyBy::Global;
            config.rate_limit.on_limit = RateLimitExceededAction::Reject;
        }
        Policy::P8Stacked => {
            let dir = plugin_dir.expect("plugin dir for P8");
            write_rewrite_plugin(dir);
            config.anomaly.enabled = true;
            config.plugins.enabled = true;
            config.plugins.plugin_dir = dir.to_string_lossy().into_owned();
            config.plugins.fuel_metering = false;
            config.plugins.memory_limit_mb = 4;
            // Rule only matches the plugin's rewritten table name (`adm_orders_p1`),
            // and multi-tenancy only filters the rule's output (`adm_orders_v2`):
            // proves exact canonical order plugin -> rule -> filter.
            config.query_rewrite.enabled = true;
            config.query_rewrite.rules.push(RewriteRuleToml {
                match_table: Some("adm_orders_p1".to_string()),
                replace_table_with: Some("adm_orders_v2".to_string()),
                ..Default::default()
            });
            config.multi_tenancy.enabled = true;
            config.multi_tenancy.identify_by = "application_name".to_string();
            config.multi_tenancy.tenant_column = "tenant_id".to_string();
            config.multi_tenancy.tenants = vec![TENANT_NAME.to_string()];
            config.multi_tenancy.tenant_tables = vec!["adm_orders_v2".to_string()];
            // Generous rate limit with SQL cost estimation enabled so the final
            // admission stage runs and admits the stacked query.
            config.rate_limit.enabled = true;
            config.rate_limit.default_qps = 1000;
            config.rate_limit.default_burst = 1000;
            config.rate_limit.cost_estimation = true;
            config.rate_limit.key_by = RateLimitKeyBy::Global;
            config.rate_limit.on_limit = RateLimitExceededAction::Reject;
        }
    }
}

struct RunningDaemon {
    pg_addr: SocketAddr,
    http_addr: SocketAddr,
    mcp_addr: SocketAddr,
    gql_addr: SocketAddr,
    server: Arc<ProxyServer>,
    task: JoinHandle<()>,
    _tmp: Option<tempfile::TempDir>,
}

impl RunningDaemon {
    async fn stop(self) {
        self.server.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), self.task).await;
    }
}

async fn start_unsharded_daemon(policy: Policy, backend: &MockPg) -> RunningDaemon {
    let pg_addr = reserve_port();
    let admin_addr = reserve_port();
    let http_addr = reserve_port();
    let mcp_addr = reserve_port();
    let gql_addr = reserve_port();

    let tmp = matches!(
        policy,
        Policy::P5PluginRewrite | Policy::P6PluginBlock | Policy::P8Stacked
    )
    .then(common_tmp::tempdir);

    let mut cfg = ProxyConfig {
        listen_address: pg_addr.to_string(),
        admin_address: admin_addr.to_string(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.health.check_interval_secs = 60;

    let mut primary = NodeConfig::new("127.0.0.1", backend.addr.port());
    primary.role = NodeRole::Primary;
    primary.weight = 1;
    primary.enabled = true;
    primary.name = Some("primary".to_string());
    cfg.nodes = vec![primary];

    cfg.http_gateway.enabled = true;
    cfg.http_gateway.listen_address = http_addr.to_string();
    cfg.http_gateway.backend_host = "127.0.0.1".to_string();
    cfg.http_gateway.backend_port = backend.addr.port();
    cfg.http_gateway.backend_user = "postgres".to_string();
    cfg.http_gateway.backend_database = Some("postgres".to_string());
    cfg.http_gateway.cache_enabled = false;
    cfg.http_gateway.tenant_header = if policy.needs_tenant_identity() {
        TENANT_HEADER.to_string()
    } else {
        String::new()
    };

    cfg.mcp.enabled = true;
    cfg.mcp.listen_address = mcp_addr.to_string();
    cfg.mcp.backend_host = "127.0.0.1".to_string();
    cfg.mcp.backend_port = backend.addr.port();
    cfg.mcp.backend_user = "postgres".to_string();
    cfg.mcp.backend_database = Some("postgres".to_string());
    cfg.mcp.read_only = true;
    cfg.mcp.tool_cache_enabled = false;
    cfg.mcp.tenant_header = if policy.needs_tenant_identity() {
        TENANT_HEADER.to_string()
    } else {
        String::new()
    };

    cfg.graphql_gateway.enabled = true;
    cfg.graphql_gateway.listen_address = gql_addr.to_string();
    cfg.graphql_gateway.backend_host = "127.0.0.1".to_string();
    cfg.graphql_gateway.backend_port = backend.addr.port();
    cfg.graphql_gateway.backend_user = "postgres".to_string();
    cfg.graphql_gateway.backend_database = Some("postgres".to_string());
    cfg.graphql_gateway.introspect = false;
    cfg.graphql_gateway.cache_enabled = false;
    cfg.graphql_gateway.tables = vec![GqlTableToml {
        name: MARKER_TABLE.to_string(),
        columns: vec!["id".to_string()],
    }];
    cfg.graphql_gateway.tenant_header = if policy.needs_tenant_identity() {
        TENANT_HEADER.to_string()
    } else {
        String::new()
    };

    configure_policy(&mut cfg, policy, tmp.as_ref().map(|d| d.path()));

    let server = Arc::new(ProxyServer::new(cfg).expect("build unsharded ProxyServer"));
    let run_server = Arc::clone(&server);
    let task = tokio::spawn(async move {
        let _ = run_server.run().await;
    });

    wait_tcp_ready(pg_addr).await;
    wait_http_health(http_addr, "/health").await;
    wait_http_health(gql_addr, "/health").await;
    wait_mcp_ping(mcp_addr, policy).await;

    RunningDaemon {
        pg_addr,
        http_addr,
        mcp_addr,
        gql_addr,
        server,
        task,
        _tmp: tmp,
    }
}

async fn start_sharded_daemon(policy: Policy, shard0: &MockPg, shard1: &MockPg) -> RunningDaemon {
    let pg_addr = reserve_port();
    let admin_addr = reserve_port();
    let unused_addr = SocketAddr::from(([127, 0, 0, 1], 0));

    let tmp = matches!(
        policy,
        Policy::P5PluginRewrite | Policy::P6PluginBlock | Policy::P8Stacked
    )
    .then(common_tmp::tempdir);

    let mut cfg = ProxyConfig {
        listen_address: pg_addr.to_string(),
        admin_address: admin_addr.to_string(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.health.check_interval_secs = 60;

    let mut n0 = NodeConfig::new("127.0.0.1", shard0.addr.port());
    n0.role = NodeRole::Primary;
    n0.weight = 1;
    n0.enabled = true;
    n0.name = Some("shard-0".to_string());
    let mut n1 = NodeConfig::new("127.0.0.1", shard1.addr.port());
    n1.role = NodeRole::Primary;
    n1.weight = 1;
    n1.enabled = true;
    n1.name = Some("shard-1".to_string());
    cfg.nodes = vec![n0, n1];

    cfg.sharding.enabled = true;
    cfg.sharding.shards = vec![
        ShardGroupConfig {
            id: "shard-0".to_string(),
            primary: shard0.addr.to_string(),
            slot_ranges: vec![(0, 8191)],
            ..Default::default()
        },
        ShardGroupConfig {
            id: "shard-1".to_string(),
            primary: shard1.addr.to_string(),
            slot_ranges: vec![(8192, 16383)],
            ..Default::default()
        },
    ];
    let shard_table = |name: &str| ShardedTableConfig {
        name: name.to_string(),
        class: TableShardClass::Sharded,
        key_columns: vec![ShardKeyColumn {
            name: "shard_id".to_string(),
            family: KeyFamily::Integer,
        }],
        ..Default::default()
    };
    cfg.sharding.tables = vec![
        shard_table(MARKER_TABLE),
        shard_table("adm_orders_p1"),
        shard_table("adm_orders_v2"),
    ];

    configure_policy(&mut cfg, policy, tmp.as_ref().map(|d| d.path()));

    let server = Arc::new(ProxyServer::new(cfg).expect("build sharded ProxyServer"));
    let run_server = Arc::clone(&server);
    let task = tokio::spawn(async move {
        let _ = run_server.run().await;
    });

    wait_tcp_ready(pg_addr).await;

    RunningDaemon {
        pg_addr,
        http_addr: unused_addr,
        mcp_addr: unused_addr,
        gql_addr: unused_addr,
        server,
        task,
        _tmp: tmp,
    }
}

/// Consume the single global token + 1-request/60s sliding window so every
/// subsequent request under `Policy::P7RateLimit` is deterministically denied.
async fn prime_rate_limit(pg_addr: SocketAddr) {
    let mut client =
        PgWireClient::connect(pg_addr, &[("user", "postgres"), ("database", "postgres")])
            .await
            .expect("connect priming PG client");
    let frames = client
        .simple_query("SELECT 1")
        .await
        .expect("priming SELECT 1");
    assert_eq!(
        sqlstate_of(&frames),
        None,
        "priming query should succeed: {:?}",
        error_message_of(&frames)
    );
}

// ── Per-entry execution & assertions ─────────────────────────────────────────

fn pg_startup_params(policy: Policy) -> Vec<(&'static str, &'static str)> {
    let mut params = vec![("user", "postgres"), ("database", "postgres")];
    if policy.needs_tenant_identity() {
        params.push(("application_name", TENANT_NAME));
    }
    params
}

fn gateway_headers(policy: Policy) -> Vec<(&'static str, &'static str)> {
    if policy.needs_tenant_identity() {
        vec![(TENANT_HEADER, TENANT_NAME)]
    } else {
        vec![]
    }
}

fn assert_backend_exact_sql(recorded: &[String], expected: &str) -> Result<(), String> {
    if recorded.len() != 1 {
        return Err(format!(
            "expected exactly 1 backend statement containing {MARKER_TABLE:?}, got {}: {recorded:?}",
            recorded.len()
        ));
    }
    if recorded[0] != expected {
        return Err(format!(
            "SQL mismatch:\n  expected: {expected:?}\n       got: {:?}",
            recorded[0]
        ));
    }
    Ok(())
}

fn assert_backend_empty(recorded: &[String]) -> Result<(), String> {
    if !recorded.is_empty() {
        return Err(format!(
            "expected 0 backend statements on refusal, but backend received: {recorded:?}"
        ));
    }
    Ok(())
}

async fn check_pg_simple(
    daemon: &RunningDaemon,
    backend: &MockPg,
    policy: Policy,
    expected: ExpectedOutcome,
) -> Result<(), String> {
    backend.clear_recorded();
    let params = pg_startup_params(policy);
    let mut client = PgWireClient::connect(daemon.pg_addr, &params).await?;
    let frames = client.simple_query(BASE_SIMPLE_SQL).await?;
    let recorded = backend.marker_queries();

    match expected {
        ExpectedOutcome::Sql(want) => {
            if let Some(code) = sqlstate_of(&frames) {
                return Err(format!(
                    "unexpected PG ErrorResponse {code}: {:?}",
                    error_message_of(&frames)
                ));
            }
            assert_backend_exact_sql(&recorded, want)
        }
        ExpectedOutcome::PluginBlock => {
            assert_backend_empty(&recorded)?;
            let code = sqlstate_of(&frames);
            if code.as_deref() != Some("42000") {
                return Err(format!(
                    "expected SQLSTATE 42000 on plugin block, got {code:?} ({:?})",
                    error_message_of(&frames)
                ));
            }
            Ok(())
        }
        ExpectedOutcome::RateLimited => {
            assert_backend_empty(&recorded)?;
            let code = sqlstate_of(&frames);
            if code.as_deref() != Some("53400") {
                return Err(format!(
                    "expected SQLSTATE 53400 on rate limit, got {code:?} ({:?})",
                    error_message_of(&frames)
                ));
            }
            Ok(())
        }
    }
}

async fn check_pg_extended(
    daemon: &RunningDaemon,
    backend: &MockPg,
    policy: Policy,
    expected: ExpectedOutcome,
) -> Result<(), String> {
    backend.clear_recorded();
    let params = pg_startup_params(policy);
    let mut client = PgWireClient::connect(daemon.pg_addr, &params).await?;
    let frames = client.extended_query_unnamed(BASE_SIMPLE_SQL).await?;
    let recorded = backend.marker_queries();

    match expected {
        ExpectedOutcome::Sql(want) => {
            if let Some(code) = sqlstate_of(&frames) {
                return Err(format!(
                    "unexpected PG extended ErrorResponse {code}: {:?}",
                    error_message_of(&frames)
                ));
            }
            assert_backend_exact_sql(&recorded, want)
        }
        ExpectedOutcome::PluginBlock => {
            assert_backend_empty(&recorded)?;
            let code = sqlstate_of(&frames);
            if code.as_deref() != Some("42000") {
                return Err(format!(
                    "expected SQLSTATE 42000 on extended plugin block, got {code:?} ({:?})",
                    error_message_of(&frames)
                ));
            }
            Ok(())
        }
        ExpectedOutcome::RateLimited => {
            assert_backend_empty(&recorded)?;
            let code = sqlstate_of(&frames);
            if code.as_deref() != Some("53400") {
                return Err(format!(
                    "expected SQLSTATE 53400 on extended rate limit, got {code:?} ({:?})",
                    error_message_of(&frames)
                ));
            }
            Ok(())
        }
    }
}

async fn check_http_sql(
    daemon: &RunningDaemon,
    backend: &MockPg,
    policy: Policy,
    expected: ExpectedOutcome,
) -> Result<(), String> {
    backend.clear_recorded();
    let hdrs = gateway_headers(policy);
    let body = json!({ "query": BASE_SIMPLE_SQL }).to_string();
    let (status, resp_body) = http_request(daemon.http_addr, "POST", "/sql", &hdrs, &body).await?;
    let recorded = backend.marker_queries();

    match expected {
        ExpectedOutcome::Sql(want) => {
            if status != 200 {
                return Err(format!("expected HTTP 200, got {status}: {resp_body}"));
            }
            assert_backend_exact_sql(&recorded, want)
        }
        ExpectedOutcome::PluginBlock => {
            assert_backend_empty(&recorded)?;
            let parsed: Value = serde_json::from_str(&resp_body).map_err(|e| {
                format!("invalid JSON on HTTP refusal ({status}): {e}: {resp_body}")
            })?;
            let err_text = parsed
                .get("error")
                .or_else(|| parsed.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if status != 403 && status != 400 {
                return Err(format!(
                    "expected HTTP 403/400 on plugin block, got {status}: {resp_body}"
                ));
            }
            if err_text.is_empty() {
                return Err(format!(
                    "missing error message on HTTP plugin block: {resp_body}"
                ));
            }
            Ok(())
        }
        ExpectedOutcome::RateLimited => {
            assert_backend_empty(&recorded)?;
            if status != 429 {
                return Err(format!(
                    "expected HTTP 429 on rate limit, got {status}: {resp_body}"
                ));
            }
            Ok(())
        }
    }
}

async fn check_mcp_query(
    daemon: &RunningDaemon,
    backend: &MockPg,
    policy: Policy,
    expected: ExpectedOutcome,
) -> Result<(), String> {
    backend.clear_recorded();
    let hdrs = gateway_headers(policy);
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "query",
            "arguments": { "sql": BASE_SIMPLE_SQL }
        }
    })
    .to_string();
    let (status, resp_body) = http_request(daemon.mcp_addr, "POST", "/", &hdrs, &body).await?;
    let recorded = backend.marker_queries();

    let parsed: Value = serde_json::from_str(&resp_body)
        .map_err(|e| format!("invalid JSON from MCP ({status}): {e}: {resp_body}"))?;

    let mcp_error_text = || -> Option<String> {
        if let Some(msg) = parsed
            .get("error")
            .and_then(|e| e.get("message").or(Some(e)))
            .and_then(Value::as_str)
        {
            return Some(msg.to_string());
        }
        if parsed
            .get("result")
            .and_then(|r| r.get("isError"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            let txt = parsed
                .pointer("/result/content/0/text")
                .and_then(Value::as_str)
                .unwrap_or("mcp tool error");
            return Some(txt.to_string());
        }
        None
    };

    match expected {
        ExpectedOutcome::Sql(want) => {
            if status != 200 {
                return Err(format!("expected MCP HTTP 200, got {status}: {resp_body}"));
            }
            if let Some(err) = mcp_error_text() {
                return Err(format!("unexpected MCP error: {err} ({resp_body})"));
            }
            assert_backend_exact_sql(&recorded, want)
        }
        ExpectedOutcome::PluginBlock => {
            assert_backend_empty(&recorded)?;
            let is_http_err = status == 403 || status == 400;
            let err_msg = mcp_error_text();
            if !is_http_err && err_msg.is_none() {
                return Err(format!(
                    "expected MCP refusal on plugin block, got HTTP {status}: {resp_body}"
                ));
            }
            Ok(())
        }
        ExpectedOutcome::RateLimited => {
            assert_backend_empty(&recorded)?;
            let is_http_429 = status == 429;
            let err_msg = mcp_error_text();
            if !is_http_429
                && !err_msg
                    .as_deref()
                    .is_some_and(|m| m.to_ascii_lowercase().contains("rate limit"))
            {
                return Err(format!(
                    "expected MCP rate-limit refusal, got HTTP {status}: {resp_body}"
                ));
            }
            Ok(())
        }
    }
}

async fn check_graphql(
    daemon: &RunningDaemon,
    backend: &MockPg,
    policy: Policy,
    expected: ExpectedOutcome,
) -> Result<(), String> {
    backend.clear_recorded();
    let hdrs = gateway_headers(policy);
    let body = json!({ "query": "{ admOrders { id } }" }).to_string();
    let (status, resp_body) =
        http_request(daemon.gql_addr, "POST", "/graphql", &hdrs, &body).await?;
    let recorded = backend.marker_queries();

    let parsed: Value = serde_json::from_str(&resp_body)
        .map_err(|e| format!("invalid JSON from GraphQL ({status}): {e}: {resp_body}"))?;
    let gql_errors = parsed
        .get("errors")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty());

    match expected {
        ExpectedOutcome::Sql(want) => {
            if status != 200 {
                return Err(format!(
                    "expected GraphQL HTTP 200, got {status}: {resp_body}"
                ));
            }
            if let Some(errs) = gql_errors {
                return Err(format!("unexpected GraphQL errors: {errs:?}"));
            }
            assert_backend_exact_sql(&recorded, want)
        }
        ExpectedOutcome::PluginBlock => {
            assert_backend_empty(&recorded)?;
            let has_err = gql_errors.is_some()
                || parsed.get("error").is_some()
                || status == 403
                || status == 400;
            if !has_err {
                return Err(format!(
                    "expected GraphQL refusal on plugin block, got HTTP {status}: {resp_body}"
                ));
            }
            Ok(())
        }
        ExpectedOutcome::RateLimited => {
            assert_backend_empty(&recorded)?;
            let mentions_rate = gql_errors.is_some_and(|errs| {
                errs.iter().any(|e| {
                    e.get("message")
                        .and_then(Value::as_str)
                        .is_some_and(|m| m.to_ascii_lowercase().contains("rate limit"))
                })
            });
            if status != 429 && !mentions_rate {
                return Err(format!(
                    "expected GraphQL 429 or rate-limit error, got HTTP {status}: {resp_body}"
                ));
            }
            Ok(())
        }
    }
}

async fn check_sharded_simple(
    daemon: &RunningDaemon,
    shard0: &MockPg,
    shard1: &MockPg,
    policy: Policy,
    expected: ExpectedOutcome,
) -> Result<(), String> {
    shard0.clear_recorded();
    shard1.clear_recorded();

    let (_, slot) =
        hdb_slot_v1(&[KeyDatum::Int8(SHARD_KEY_VALUE)]).expect("compute shard slot for 42");
    let (owner, other) = if slot <= 8191 {
        (shard0, shard1)
    } else {
        (shard1, shard0)
    };

    let params = pg_startup_params(policy);
    let mut client = PgWireClient::connect(daemon.pg_addr, &params).await?;
    let frames = client.simple_query(BASE_SHARDED_SQL).await?;
    let owner_sql = owner.marker_queries();
    let other_sql = other.marker_queries();

    match expected {
        ExpectedOutcome::Sql(want) => {
            if let Some(code) = sqlstate_of(&frames) {
                return Err(format!(
                    "unexpected sharded PG ErrorResponse {code}: {:?}",
                    error_message_of(&frames)
                ));
            }
            if !other_sql.is_empty() {
                return Err(format!(
                    "non-owning shard (slot={slot}) should receive 0 statements, got: {other_sql:?}"
                ));
            }
            assert_backend_exact_sql(&owner_sql, want)
        }
        ExpectedOutcome::PluginBlock => {
            assert_backend_empty(&owner_sql)?;
            assert_backend_empty(&other_sql)?;
            let code = sqlstate_of(&frames);
            if code.as_deref() != Some("42000") {
                return Err(format!(
                    "expected SQLSTATE 42000 on sharded plugin block, got {code:?} ({:?})",
                    error_message_of(&frames)
                ));
            }
            Ok(())
        }
        ExpectedOutcome::RateLimited => {
            assert_backend_empty(&owner_sql)?;
            assert_backend_empty(&other_sql)?;
            let code = sqlstate_of(&frames);
            if code.as_deref() != Some("53400") {
                return Err(format!(
                    "expected SQLSTATE 53400 on sharded rate limit, got {code:?} ({:?})",
                    error_message_of(&frames)
                ));
            }
            Ok(())
        }
    }
}

struct CellResult {
    policy: Policy,
    entry: EntryPoint,
    outcome: Result<(), String>,
}

async fn run_policy_row(policy: Policy) -> Vec<CellResult> {
    let backend = MockPg::start().await;
    let daemon = start_unsharded_daemon(policy, &backend).await;
    if policy == Policy::P7RateLimit {
        prime_rate_limit(daemon.pg_addr).await;
    }

    let mut results = Vec::with_capacity(EntryPoint::ALL.len());
    for entry in [
        EntryPoint::E1PgSimple,
        EntryPoint::E2PgExtended,
        EntryPoint::E3HttpSql,
        EntryPoint::E4McpQuery,
        EntryPoint::E5Graphql,
    ] {
        let expected = expected_outcome(policy, entry);
        let outcome = match entry {
            EntryPoint::E1PgSimple => check_pg_simple(&daemon, &backend, policy, expected).await,
            EntryPoint::E2PgExtended => {
                check_pg_extended(&daemon, &backend, policy, expected).await
            }
            EntryPoint::E3HttpSql => check_http_sql(&daemon, &backend, policy, expected).await,
            EntryPoint::E4McpQuery => check_mcp_query(&daemon, &backend, policy, expected).await,
            EntryPoint::E5Graphql => check_graphql(&daemon, &backend, policy, expected).await,
            EntryPoint::E6Sharded => unreachable!(),
        };
        results.push(CellResult {
            policy,
            entry,
            outcome,
        });
    }
    daemon.stop().await;
    drop(backend);

    let shard0 = MockPg::start().await;
    let shard1 = MockPg::start().await;
    let sharded = start_sharded_daemon(policy, &shard0, &shard1).await;
    if policy == Policy::P7RateLimit {
        prime_rate_limit(sharded.pg_addr).await;
    }
    let e6_outcome = check_sharded_simple(
        &sharded,
        &shard0,
        &shard1,
        policy,
        expected_outcome(policy, EntryPoint::E6Sharded),
    )
    .await;
    results.push(CellResult {
        policy,
        entry: EntryPoint::E6Sharded,
        outcome: e6_outcome,
    });
    sharded.stop().await;
    drop(shard0);
    drop(shard1);

    results
}

fn assert_policy_row(policy: Policy, results: &[CellResult]) {
    let mut failures = Vec::new();
    for cell in results {
        if let Err(err) = &cell.outcome {
            failures.push(format!(
                "  [FAIL] {} x {}: {}",
                cell.policy.label(),
                cell.entry.label(),
                err
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "policy {} failed {}/{} cells:\n{}",
        policy.label(),
        failures.len(),
        results.len(),
        failures.join("\n")
    );
}

// ── Table-driven tests: one per policy + full 48-cell summary ────────────────

#[tokio::test]
async fn policy_p1_none() {
    let results = run_policy_row(Policy::P1None).await;
    assert_policy_row(Policy::P1None, &results);
}

#[tokio::test]
async fn policy_p2_query_rewrite() {
    let results = run_policy_row(Policy::P2QueryRewrite).await;
    assert_policy_row(Policy::P2QueryRewrite, &results);
}

#[tokio::test]
async fn policy_p3_multi_tenancy() {
    let results = run_policy_row(Policy::P3MultiTenancy).await;
    assert_policy_row(Policy::P3MultiTenancy, &results);
}

#[tokio::test]
async fn policy_p4_rewrite_then_tenancy() {
    let results = run_policy_row(Policy::P4RewriteThenTenancy).await;
    assert_policy_row(Policy::P4RewriteThenTenancy, &results);
}

#[tokio::test]
async fn policy_p5_plugin_rewrite() {
    let results = run_policy_row(Policy::P5PluginRewrite).await;
    assert_policy_row(Policy::P5PluginRewrite, &results);
}

#[tokio::test]
async fn policy_p6_plugin_block() {
    let results = run_policy_row(Policy::P6PluginBlock).await;
    assert_policy_row(Policy::P6PluginBlock, &results);
}

#[tokio::test]
async fn policy_p7_rate_limit() {
    let results = run_policy_row(Policy::P7RateLimit).await;
    assert_policy_row(Policy::P7RateLimit, &results);
}

#[tokio::test]
async fn policy_p8_stacked() {
    let results = run_policy_row(Policy::P8Stacked).await;
    assert_policy_row(Policy::P8Stacked, &results);
}

#[tokio::test]
async fn admission_matrix_48_cells_summary() {
    let mut all = Vec::with_capacity(Policy::ALL.len() * EntryPoint::ALL.len());
    for policy in Policy::ALL {
        all.extend(run_policy_row(policy).await);
    }

    let total = all.len();
    assert_eq!(total, 48, "matrix must contain 6 entry points x 8 policies");

    let passed = all.iter().filter(|c| c.outcome.is_ok()).count();
    let mut report = String::new();
    for cell in &all {
        match &cell.outcome {
            Ok(()) => report.push_str(&format!(
                "  [PASS] {:20} x {}\n",
                cell.policy.label(),
                cell.entry.label()
            )),
            Err(err) => report.push_str(&format!(
                "  [FAIL] {:20} x {}: {}\n",
                cell.policy.label(),
                cell.entry.label(),
                err
            )),
        }
    }
    assert_eq!(
        passed, 48,
        "admission matrix passed {passed}/48 cells:\n{report}"
    );
}
