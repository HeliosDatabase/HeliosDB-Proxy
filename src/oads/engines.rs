//! Built-in opt-in reference engines for all 9 Proxy Open Agent Data Standards
//! (`OADS-001`, `OADS-003`, `OADS-009`, `OADS-011`, `OADS-012`, `OADS-013`,
//! `OADS-016`, `OADS-017`, `OADS-020`) plus `GET /v1/oads/standards`.
//!
//! Uses only existing unconditional crate dependencies (`sha2`, `hmac`, `base64`,
//! `serde`, `serde_json`, `parking_lot`, `uuid`, `chrono`, `regex`) and obeys
//! `#![forbid(unsafe_code)]`.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::oads::{
    extract_referenced_tables, OadsAuthLeaseHook, OadsBudgetHook, OadsBudgetReservation,
    OadsCausalTraceHook, OadsColumnMeta, OadsContractRewriteHook, OadsFuture, OadsHttpHook,
    OadsHttpRouteResponse, OadsPreQueryAction, OadsQueryHook, OadsRefusal, OadsRegistryBuilder,
    OadsRequestContext, OadsResponseHook, OadsRowAction, OadsSemCacheHit, OadsSemCacheHook,
    OadsSessionAttributes, OadsShadowCutHook, OadsShadowParityEvent, OadsStartupAction,
    OadsStartupContext, OadsSyntheticResult, OadsTraceSpan,
};

type HmacSha256 = Hmac<Sha256>;

/// The 20 Open Agent Data Standards identifiers advertised by `GET /v1/oads/standards`.
pub const ALL_OADS_STANDARDS: &[&str] = &[
    "OADS-001", "OADS-002", "OADS-003", "OADS-004", "OADS-005", "OADS-006", "OADS-007", "OADS-008",
    "OADS-009", "OADS-010", "OADS-011", "OADS-012", "OADS-013", "OADS-014", "OADS-015", "OADS-016",
    "OADS-017", "OADS-018", "OADS-019", "OADS-020",
];

/// The 9 OADS standards implemented directly at the Proxy layer.
pub const PROXY_OADS_STANDARDS: &[&str] = &[
    "OADS-001", "OADS-003", "OADS-009", "OADS-011", "OADS-012", "OADS-013", "OADS-016", "OADS-017",
    "OADS-020",
];

/// Return the signing secret from `OADS_SIGNING_SECRET` (when non-empty), or a
/// cryptographically random 32-byte per-process secret.
pub fn default_signing_secret_from_env() -> Vec<u8> {
    if let Ok(s) = std::env::var("OADS_SIGNING_SECRET") {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return trimmed.as_bytes().to_vec();
        }
    }
    let mut key = vec![0u8; 32];
    let mut hasher = Sha256::new();
    hasher.update(uuid::Uuid::new_v4().as_bytes());
    hasher.update(uuid::Uuid::new_v4().as_bytes());
    hasher.update(now_unix_secs().to_le_bytes());
    key.copy_from_slice(&hasher.finalize());
    key
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn sha256_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex_encode(&Sha256::digest(bytes)))
}

fn hmac_sha256_bytes(secret: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hmac_sha256_hex(secret: &[u8], data: &[u8]) -> String {
    hex_encode(&hmac_sha256_bytes(secret, data))
}

fn constant_time_eq_bytes(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn normalize_table_name(raw: &str) -> String {
    let stripped = raw.trim().trim_matches('"');
    stripped
        .rsplit('.')
        .next()
        .unwrap_or(stripped)
        .trim_matches('"')
        .to_ascii_lowercase()
}

fn strip_query(path: &str) -> &str {
    path.split('?').next().unwrap_or(path)
}

fn parse_json_body<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, OadsHttpRouteResponse> {
    if body.is_empty() {
        return serde_json::from_slice(b"{}").map_err(|e| {
            OadsHttpRouteResponse::json(400, json!({"error": format!("invalid JSON: {e}")}))
        });
    }
    serde_json::from_slice(body).map_err(|e| {
        OadsHttpRouteResponse::json(400, json!({"error": format!("invalid JSON: {e}")}))
    })
}

/// Build the canonical `GET /v1/oads/standards` catalog JSON payload.
///
/// `standards` lists the 20 OADS catalog identifiers; `proxy_seams` lists the
/// 9 built-in engines wired by [`OadsConformanceBundle`] (`AgentWasm` and
/// `MeshSync` are external hook traits, not built-in engines).
pub fn standards_catalog_json() -> Value {
    json!({
        "spec_version": "0.1",
        "standards": ALL_OADS_STANDARDS,
        "proxy_seams": PROXY_OADS_STANDARDS,
    })
}

// ── Catalog Hook ─────────────────────────────────────────────────────────────

/// Serves `GET /v1/oads/standards`.
#[derive(Debug, Default)]
pub struct OadsCatalogHook;

impl OadsHttpHook for OadsCatalogHook {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        _body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let matched = method == "GET" && strip_query(path) == "/v1/oads/standards";
        Box::pin(async move {
            if matched {
                Some(OadsHttpRouteResponse::json(200, standards_catalog_json()))
            } else {
                None
            }
        })
    }
}

// ── OADS-001 SpecTX Control-Plane Engine ─────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProposalRecord {
    name: String,
    status: String,
    ttl_secs: u64,
    guards: Vec<Value>,
    created_at_unix: u64,
    receipt: Option<String>,
}

/// Lightweight in-process `OADS-001 SpecTX` control-plane engine for conformance
/// and standalone proxy testing. It keeps the proposals' records only: it opens
/// no branch, refuses to prove a proposal that has guards, and promoting one
/// changes no data (for all of that use `spectx-proxy`).
#[derive(Debug, Default)]
pub struct SpecTxControlEngine {
    proposals: RwLock<HashMap<String, ProposalRecord>>,
}

impl SpecTxControlEngine {
    pub fn new() -> Self {
        Self::default()
    }
}

impl OadsHttpHook for SpecTxControlEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let body = body.to_vec();
        let method = method.to_string();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/proposals" {
                #[derive(Deserialize)]
                struct CreateReq {
                    name: String,
                    #[serde(default = "default_prop_ttl")]
                    ttl_secs: u64,
                    #[serde(default)]
                    guards: Vec<Value>,
                }
                fn default_prop_ttl() -> u64 {
                    300
                }
                let req: CreateReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                if req.name.trim().is_empty() {
                    return Some(OadsHttpRouteResponse::json(
                        400,
                        json!({"error": "proposal name required", "sqlstate": "ST001"}),
                    ));
                }
                let rec = ProposalRecord {
                    name: req.name.clone(),
                    status: "open".to_string(),
                    ttl_secs: req.ttl_secs,
                    guards: req.guards,
                    created_at_unix: now_unix_secs(),
                    receipt: None,
                };
                self.proposals.write().insert(req.name.clone(), rec.clone());
                return Some(OadsHttpRouteResponse::json(201, json!(rec)));
            }

            if method == "GET" && clean == "/v1/proposals" {
                let items: Vec<ProposalRecord> = self.proposals.read().values().cloned().collect();
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({"proposals": items}),
                ));
            }

            if method == "POST" && clean.starts_with("/v1/proposals/") {
                let rest = &clean["/v1/proposals/".len()..];
                if let Some((name, action)) = rest.rsplit_once('/') {
                    let mut map = self.proposals.write();
                    let Some(rec) = map.get_mut(name) else {
                        return Some(OadsHttpRouteResponse::json(
                            404,
                            json!({"error": "proposal not found", "sqlstate": "SX001"}),
                        ));
                    };
                    match action {
                        "prove" => {
                            // Nothing here can evaluate a guard, so a proposal
                            // that has one is never reported as verified.
                            if !rec.guards.is_empty() {
                                return Some(OadsHttpRouteResponse::json(
                                    501,
                                    json!({
                                        "error": "the built-in engine does not evaluate guards; \
                                                  prove this proposal with spectx-proxy",
                                        "sqlstate": "0A000",
                                    }),
                                ));
                            }
                            let canonical = format!(
                                "spectx:v1:{}:{}:{}",
                                rec.name,
                                rec.ttl_secs,
                                serde_json::to_string(&rec.guards).unwrap_or_default()
                            );
                            let digest = sha256_digest(canonical.as_bytes());
                            rec.status = "proved".to_string();
                            rec.receipt = Some(digest.clone());
                            return Some(OadsHttpRouteResponse::json(
                                200,
                                json!({
                                    "name": rec.name,
                                    "status": rec.status,
                                    "receipt": digest,
                                    "verified": true,
                                }),
                            ));
                        }
                        "promote" => {
                            if rec.status != "proved" {
                                return Some(OadsHttpRouteResponse::json(
                                    409,
                                    json!({"error": "proposal must be proved before promote", "sqlstate": "ST003"}),
                                ));
                            }
                            rec.status = "promoted".to_string();
                            return Some(OadsHttpRouteResponse::json(200, json!(rec.clone())));
                        }
                        "revert" => {
                            rec.status = "reverted".to_string();
                            return Some(OadsHttpRouteResponse::json(200, json!(rec.clone())));
                        }
                        _ => {}
                    }
                }
            }
            None
        })
    }
}

// ── OADS-003 TrustTags Control-Plane Engine ──────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TrustPolicyRecord {
    name: String,
    mask: u16,
    protected_tables: Vec<String>,
}

/// Built-in `OADS-003 TrustTags` policy engine for `/v1/trusttags/*` conformance
/// (for full session taint tracking across SQL/MCP/PG wire use `trusttags-proxy`).
#[derive(Debug, Default)]
pub struct TrustTagsControlEngine {
    policies: RwLock<Vec<TrustPolicyRecord>>,
}

impl TrustTagsControlEngine {
    pub fn new() -> Self {
        Self::default()
    }

    fn evaluate(&self, session_mask: u16, table: &str) -> Option<String> {
        let norm = normalize_table_name(table);
        for p in self.policies.read().iter() {
            if (session_mask & p.mask) != 0
                && p.protected_tables
                    .iter()
                    .any(|t| normalize_table_name(t) == norm)
            {
                return Some(p.name.clone());
            }
        }
        None
    }
}

impl OadsHttpHook for TrustTagsControlEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let body = body.to_vec();
        let method = method.to_string();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/trusttags/policies" {
                let req: TrustPolicyRecord = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                let mut policies = self.policies.write();
                policies.retain(|p| p.name != req.name);
                policies.push(req.clone());
                return Some(OadsHttpRouteResponse::json(201, json!(req)));
            }
            if method == "GET" && clean == "/v1/trusttags/policies" {
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({"policies": self.policies.read().clone()}),
                ));
            }
            if method == "POST" && clean == "/v1/trusttags/check" {
                #[derive(Deserialize)]
                struct CheckReq {
                    session_mask: u16,
                    table: String,
                }
                let req: CheckReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                if let Some(policy_name) = self.evaluate(req.session_mask, &req.table) {
                    return Some(OadsHttpRouteResponse::json(
                        403,
                        json!({
                            "allowed": false,
                            "sqlstate": "TT001",
                            "policy": policy_name,
                            "error": format!("TT001: tainted write to '{}' blocked by policy '{}'", req.table, policy_name),
                        }),
                    ));
                }
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({"allowed": true, "table": req.table}),
                ));
            }
            None
        })
    }
}

// ── OADS-009 GhostBranch Engine ──────────────────────────────────────────────

/// Masking mode applied to outbound `DataRow` cells by [`GhostBranchEngine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum GhostMaskKind {
    Synthetic,
    Redact,
    Hash,
    Null,
    Tokenize,
}

/// Column masking rule for [`GhostBranchEngine`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GhostMaskRule {
    pub table: String,
    pub column: String,
    pub kind: GhostMaskKind,
}

/// Registered ghost branch with its masking rules.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GhostBranchRecord {
    pub name: String,
    pub parent: String,
    pub masks: Vec<GhostMaskRule>,
}

/// `OADS-009 GhostBranch` engine performing deterministic on-read PII masking.
pub struct GhostBranchEngine {
    signing_secret: Vec<u8>,
    branches: RwLock<HashMap<String, GhostBranchRecord>>,
    default_masks: RwLock<Vec<GhostMaskRule>>,
}

impl GhostBranchEngine {
    pub fn new(signing_secret: impl Into<Vec<u8>>) -> Self {
        Self {
            signing_secret: signing_secret.into(),
            branches: RwLock::new(HashMap::new()),
            default_masks: RwLock::new(Vec::new()),
        }
    }

    /// Add a global default masking rule applied even without an explicit ghost branch.
    pub fn add_default_mask(&self, rule: GhostMaskRule) {
        self.default_masks.write().push(rule);
    }

    /// Register a named ghost branch and its masking rules.
    pub fn register_branch(&self, rec: GhostBranchRecord) {
        self.branches.write().insert(rec.name.clone(), rec);
    }

    fn apply_mask(&self, kind: GhostMaskKind, column: &str, raw: &[u8]) -> Option<Vec<u8>> {
        match kind {
            GhostMaskKind::Redact => Some(b"[REDACTED]".to_vec()),
            GhostMaskKind::Null => None,
            GhostMaskKind::Hash => Some(sha256_digest(raw).into_bytes()),
            GhostMaskKind::Tokenize => {
                let tag = hmac_sha256_hex(&self.signing_secret, raw);
                Some(format!("tok_{}", &tag[..16]).into_bytes())
            }
            GhostMaskKind::Synthetic => {
                let tag = hmac_sha256_hex(&self.signing_secret, raw);
                let col_lc = column.to_ascii_lowercase();
                if col_lc.contains("email") {
                    Some(format!("user_{}@synthetic.invalid", &tag[..12]).into_bytes())
                } else if col_lc.contains("phone") {
                    let digits: u32 = u32::from_str_radix(&tag[..6], 16).unwrap_or(0) % 10_000;
                    Some(format!("+1-555-010-{digits:04}").into_bytes())
                } else {
                    Some(format!("syn_{}", &tag[..12]).into_bytes())
                }
            }
        }
    }

    fn active_rules_for(&self, ctx: &OadsRequestContext) -> Vec<GhostMaskRule> {
        let mut rules = self.default_masks.read().clone();
        if let Some(branch) = ctx
            .header("x-ghost-branch")
            .map(str::to_string)
            .or_else(|| ctx.session.attributes.read().get("ghost_branch").cloned())
        {
            if let Some(rec) = self.branches.read().get(&branch) {
                rules.extend(rec.masks.clone());
            }
        }
        rules
    }
}

impl OadsResponseHook for GhostBranchEngine {
    fn on_data_row(
        &self,
        ctx: &OadsRequestContext,
        tables: &[String],
        columns: &[OadsColumnMeta],
        row: &[Option<Vec<u8>>],
    ) -> OadsRowAction {
        let rules = self.active_rules_for(ctx);
        if rules.is_empty() || columns.is_empty() {
            return OadsRowAction::Keep;
        }
        let norm_tables: Vec<String> = tables.iter().map(|t| normalize_table_name(t)).collect();
        let mut out: Option<Vec<Option<Vec<u8>>>> = None;
        for (idx, col) in columns.iter().enumerate() {
            let col_lc = col.name.to_ascii_lowercase();
            let Some(rule) = rules.iter().find(|r| {
                r.column.eq_ignore_ascii_case(&col_lc)
                    && (r.table == "*"
                        || norm_tables.is_empty()
                        || norm_tables.contains(&normalize_table_name(&r.table)))
            }) else {
                continue;
            };
            let Some(Some(raw)) = row.get(idx) else {
                continue;
            };
            let masked = self.apply_mask(rule.kind, &col.name, raw);
            let target = out.get_or_insert_with(|| row.to_vec());
            if let Some(slot) = target.get_mut(idx) {
                *slot = masked;
            }
        }
        match out {
            Some(fields) => OadsRowAction::Transform(fields),
            None => OadsRowAction::Keep,
        }
    }
}

impl OadsHttpHook for GhostBranchEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let method = method.to_string();
        let body = body.to_vec();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/ghostbranch/branches" {
                #[derive(Deserialize)]
                struct Req {
                    name: String,
                    #[serde(default = "default_parent")]
                    parent: String,
                    #[serde(default)]
                    masks: Vec<GhostMaskRule>,
                }
                fn default_parent() -> String {
                    "main".to_string()
                }
                let req: Req = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                if req.name.trim().is_empty() {
                    return Some(OadsHttpRouteResponse::json(
                        400,
                        json!({"error": "ghost branch name required"}),
                    ));
                }
                let rec = GhostBranchRecord {
                    name: req.name,
                    parent: req.parent,
                    masks: req.masks,
                };
                self.register_branch(rec.clone());
                return Some(OadsHttpRouteResponse::json(201, json!(rec)));
            }
            if method == "GET" && clean == "/v1/ghostbranch/branches" {
                let items: Vec<GhostBranchRecord> =
                    self.branches.read().values().cloned().collect();
                return Some(OadsHttpRouteResponse::json(200, json!({"branches": items})));
            }
            None
        })
    }
}

// ── OADS-011 SemCacheWire Engine ─────────────────────────────────────────────

#[derive(Debug, Clone)]
struct SemCacheEntry {
    scope_key: String,
    cache_key: String,
    tokens: BTreeSet<String>,
    normalized_query: String,
    tables: Vec<String>,
    epochs_at_insert: HashMap<String, u64>,
    result: OadsSyntheticResult,
    inserted_at_unix: u64,
}

/// `OADS-011 SemCacheWire` engine implementing RLS/role/tenant-scoped intent
/// caching with monotonic per-table invalidation epochs.
pub struct SemCacheWireEngine {
    similarity_threshold: f32,
    ttl_secs: u64,
    max_entries: usize,
    entries: RwLock<VecDeque<SemCacheEntry>>,
    table_epochs: RwLock<HashMap<String, u64>>,
}

impl SemCacheWireEngine {
    pub fn new(similarity_threshold: f32, ttl_secs: u64) -> Self {
        Self {
            similarity_threshold: similarity_threshold.clamp(0.0, 1.0),
            ttl_secs,
            max_entries: 1024,
            entries: RwLock::new(VecDeque::new()),
            table_epochs: RwLock::new(HashMap::new()),
        }
    }

    fn normalize_query(q: &str) -> String {
        q.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_lowercase()
    }

    fn tokenize(q: &str) -> BTreeSet<String> {
        q.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .filter(|t| !t.is_empty())
            .map(|t| t.to_ascii_lowercase())
            .collect()
    }

    fn jaccard(a: &BTreeSet<String>, b: &BTreeSet<String>) -> f32 {
        if a.is_empty() && b.is_empty() {
            return 1.0;
        }
        let inter = a.intersection(b).count() as f32;
        let union = a.union(b).count() as f32;
        if union == 0.0 {
            0.0
        } else {
            inter / union
        }
    }

    fn scope_key(role: &str, tenant_id: &str, rls_scope: &str) -> String {
        format!("r={role}|t={tenant_id}|s={rls_scope}")
    }

    fn ctx_scope_key(ctx: &OadsRequestContext) -> String {
        let role = ctx
            .session
            .actor_role
            .read()
            .clone()
            .unwrap_or_else(|| ctx.user.clone());
        let tenant = ctx.header("x-tenant-id").unwrap_or("default");
        let rls = ctx.header("x-rls-scope").unwrap_or("default");
        Self::scope_key(&role, tenant, rls)
    }

    fn is_read_only_sql(sql: &str) -> bool {
        let lead = sql.trim_start().to_ascii_uppercase();
        lead.starts_with("SELECT ") || lead.starts_with("WITH ") || lead == "SELECT 1"
    }

    pub fn put_scoped(
        &self,
        role: &str,
        tenant_id: &str,
        rls_scope: &str,
        query: &str,
        tables: Vec<String>,
        result: OadsSyntheticResult,
    ) -> String {
        let scope_key = Self::scope_key(role, tenant_id, rls_scope);
        let normalized_query = Self::normalize_query(query);
        let tokens = Self::tokenize(&normalized_query);
        let cache_key = sha256_digest(format!("{scope_key}|{normalized_query}").as_bytes());
        let norm_tables: Vec<String> = tables.iter().map(|t| normalize_table_name(t)).collect();
        let epochs_read = self.table_epochs.read();
        let epochs_at_insert: HashMap<String, u64> = norm_tables
            .iter()
            .map(|t| (t.clone(), epochs_read.get(t).copied().unwrap_or(0)))
            .collect();
        drop(epochs_read);

        let entry = SemCacheEntry {
            scope_key,
            cache_key: cache_key.clone(),
            tokens,
            normalized_query,
            tables: norm_tables,
            epochs_at_insert,
            result,
            inserted_at_unix: now_unix_secs(),
        };
        let mut guard = self.entries.write();
        guard.retain(|e| e.cache_key != cache_key);
        if guard.len() >= self.max_entries {
            guard.pop_front();
        }
        guard.push_back(entry);
        cache_key
    }

    pub fn lookup_scoped(
        &self,
        role: &str,
        tenant_id: &str,
        rls_scope: &str,
        query: &str,
    ) -> Option<OadsSemCacheHit> {
        let scope_key = Self::scope_key(role, tenant_id, rls_scope);
        let normalized = Self::normalize_query(query);
        let q_tokens = Self::tokenize(&normalized);
        let now = now_unix_secs();
        let epochs = self.table_epochs.read();

        let mut best: Option<(f32, SemCacheEntry)> = None;
        for entry in self.entries.read().iter() {
            if entry.scope_key != scope_key {
                continue;
            }
            if self.ttl_secs > 0 && now.saturating_sub(entry.inserted_at_unix) > self.ttl_secs {
                continue;
            }
            let stale = entry
                .tables
                .iter()
                .any(|t| epochs.get(t).copied().unwrap_or(0) != entry.epochs_at_insert[t]);
            if stale {
                continue;
            }
            let sim = if entry.normalized_query == normalized {
                1.0
            } else {
                Self::jaccard(&q_tokens, &entry.tokens)
            };
            if sim >= self.similarity_threshold
                && best.as_ref().is_none_or(|(best_sim, _)| sim > *best_sim)
            {
                best = Some((sim, entry.clone()));
            }
        }
        best.map(|(similarity, entry)| OadsSemCacheHit {
            result: entry.result,
            similarity,
            cache_key: entry.cache_key,
        })
    }

    pub fn bump_tables(&self, tables: &[String]) {
        if tables.is_empty() {
            return;
        }
        let mut epochs = self.table_epochs.write();
        for t in tables {
            let norm = normalize_table_name(t);
            let slot = epochs.entry(norm).or_insert(0);
            *slot = slot.saturating_add(1);
        }
    }
}

impl OadsSemCacheHook for SemCacheWireEngine {
    fn lookup<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        sql: &'a str,
    ) -> OadsFuture<'a, Option<OadsSemCacheHit>> {
        let scope_key = Self::ctx_scope_key(ctx);
        let sql_owned = sql.to_string();
        Box::pin(async move {
            if !Self::is_read_only_sql(&sql_owned) {
                return None;
            }
            let normalized = Self::normalize_query(&sql_owned);
            let q_tokens = Self::tokenize(&normalized);
            let now = now_unix_secs();
            let epochs = self.table_epochs.read();
            let mut best: Option<(f32, SemCacheEntry)> = None;
            for entry in self.entries.read().iter() {
                if entry.scope_key != scope_key {
                    continue;
                }
                if self.ttl_secs > 0 && now.saturating_sub(entry.inserted_at_unix) > self.ttl_secs {
                    continue;
                }
                let stale = entry
                    .tables
                    .iter()
                    .any(|t| epochs.get(t).copied().unwrap_or(0) != entry.epochs_at_insert[t]);
                if stale {
                    continue;
                }
                let sim = if entry.normalized_query == normalized {
                    1.0
                } else {
                    Self::jaccard(&q_tokens, &entry.tokens)
                };
                if sim >= self.similarity_threshold
                    && best.as_ref().is_none_or(|(best_sim, _)| sim > *best_sim)
                {
                    best = Some((sim, entry.clone()));
                }
            }
            best.map(|(similarity, entry)| OadsSemCacheHit {
                result: entry.result,
                similarity,
                cache_key: entry.cache_key,
            })
        })
    }

    fn store<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        sql: &'a str,
        tables: &'a [String],
        result: &'a OadsSyntheticResult,
    ) -> OadsFuture<'a, ()> {
        let scope_key = Self::ctx_scope_key(ctx);
        let sql_owned = sql.to_string();
        let tables_owned = tables.to_vec();
        let result_owned = result.clone();
        Box::pin(async move {
            if !Self::is_read_only_sql(&sql_owned) {
                return;
            }
            let normalized_query = Self::normalize_query(&sql_owned);
            let tokens = Self::tokenize(&normalized_query);
            let cache_key = sha256_digest(format!("{scope_key}|{normalized_query}").as_bytes());
            let norm_tables: Vec<String> = tables_owned
                .iter()
                .map(|t| normalize_table_name(t))
                .collect();
            let epochs_read = self.table_epochs.read();
            let epochs_at_insert: HashMap<String, u64> = norm_tables
                .iter()
                .map(|t| (t.clone(), epochs_read.get(t).copied().unwrap_or(0)))
                .collect();
            drop(epochs_read);

            let mut guard = self.entries.write();
            guard.retain(|e| e.cache_key != cache_key);
            if guard.len() >= self.max_entries {
                guard.pop_front();
            }
            guard.push_back(SemCacheEntry {
                scope_key,
                cache_key,
                tokens,
                normalized_query,
                tables: norm_tables,
                epochs_at_insert,
                result: result_owned,
                inserted_at_unix: now_unix_secs(),
            });
        })
    }

    fn invalidate_tables(&self, tables: &[String]) {
        self.bump_tables(tables);
    }
}

impl OadsHttpHook for SemCacheWireEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let method = method.to_string();
        let body = body.to_vec();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/semcache/put" {
                #[derive(Deserialize)]
                struct PutReq {
                    role: String,
                    #[serde(default = "default_tenant")]
                    tenant_id: String,
                    #[serde(default = "default_tenant")]
                    rls_scope: String,
                    query: String,
                    response: String,
                    #[serde(default)]
                    tables: Vec<String>,
                }
                fn default_tenant() -> String {
                    "default".to_string()
                }
                let req: PutReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                let tables = if req.tables.is_empty() {
                    extract_referenced_tables(&req.query)
                } else {
                    req.tables
                };
                let synth = OadsSyntheticResult::single_text("response", req.response, "SELECT 1");
                let key = self.put_scoped(
                    &req.role,
                    &req.tenant_id,
                    &req.rls_scope,
                    &req.query,
                    tables,
                    synth,
                );
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({"status": "cached", "cache_key": key}),
                ));
            }
            if method == "POST" && clean == "/v1/semcache/get" {
                #[derive(Deserialize)]
                struct GetReq {
                    role: String,
                    #[serde(default = "default_tenant")]
                    tenant_id: String,
                    #[serde(default = "default_tenant")]
                    rls_scope: String,
                    query: String,
                }
                fn default_tenant() -> String {
                    "default".to_string()
                }
                let req: GetReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                return Some(
                    match self.lookup_scoped(&req.role, &req.tenant_id, &req.rls_scope, &req.query)
                    {
                        Some(hit) => OadsHttpRouteResponse::json(
                            200,
                            json!({
                                "hit": true,
                                "cache_key": hit.cache_key,
                                "similarity": hit.similarity,
                                "result": hit.result.to_http_json(false),
                            }),
                        ),
                        None => OadsHttpRouteResponse::json(404, json!({"hit": false})),
                    },
                );
            }
            if method == "POST" && clean == "/v1/semcache/invalidate" {
                #[derive(Deserialize)]
                struct InvReq {
                    #[serde(default)]
                    tables: Vec<String>,
                }
                let req: InvReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                self.bump_tables(&req.tables);
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({"invalidated": req.tables}),
                ));
            }
            None
        })
    }
}

// ── OADS-012 ContractSQL Engine ──────────────────────────────────────────────

/// Versioned schema contract registered with [`ContractSqlEngine`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaContract {
    pub name: String,
    pub version: u32,
    pub table: String,
    #[serde(default)]
    pub required_columns: Vec<String>,
    #[serde(default)]
    pub column_renames: BTreeMap<String, String>,
    #[serde(default)]
    pub table_rename: Option<String>,
}

/// `OADS-012 ContractSQL` engine applying rolling `v1`/`v2` virtual schema rewrite lenses.
#[derive(Debug, Default)]
pub struct ContractSqlEngine {
    contracts: RwLock<Vec<SchemaContract>>,
}

impl ContractSqlEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_contract(&self, contract: SchemaContract) {
        let mut guard = self.contracts.write();
        guard.retain(|c| !(c.name == contract.name && c.version == contract.version));
        guard.push(contract);
    }

    fn parse_version(raw: &str) -> Option<u32> {
        let trimmed = raw.trim().trim_start_matches(['v', 'V']);
        trimmed.parse::<u32>().ok()
    }

    fn replace_ident(sql: &str, from: &str, to: &str) -> String {
        let pat = format!(r"(?i)\b{}\b", regex::escape(from));
        Regex::new(&pat)
            .map(|re| re.replace_all(sql, to).into_owned())
            .unwrap_or_else(|_| sql.to_string())
    }
}

impl OadsContractRewriteHook for ContractSqlEngine {
    fn rewrite_for_contract<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        sql: &'a str,
        schema_version: Option<&'a str>,
    ) -> OadsFuture<'a, Result<Option<String>, OadsRefusal>> {
        let raw_ver = schema_version
            .map(str::to_string)
            .or_else(|| ctx.header("x-schema-version").map(str::to_string));
        let sql_owned = sql.to_string();
        Box::pin(async move {
            let Some(ver_str) = raw_ver else {
                return Ok(None);
            };
            let Some(ver) = Self::parse_version(&ver_str) else {
                return Err(OadsRefusal::new(
                    "CS001",
                    format!("invalid ContractSQL schema version: {ver_str}"),
                    400,
                ));
            };
            let contracts = self.contracts.read().clone();
            let matching: Vec<SchemaContract> =
                contracts.into_iter().filter(|c| c.version == ver).collect();
            if matching.is_empty() {
                return Ok(None);
            }
            let tables = extract_referenced_tables(&sql_owned);
            let norm_tables: Vec<String> = tables.iter().map(|t| normalize_table_name(t)).collect();
            let mut next = sql_owned.clone();
            for c in matching {
                if !norm_tables.contains(&normalize_table_name(&c.table)) {
                    continue;
                }
                for (from_col, to_col) in &c.column_renames {
                    next = Self::replace_ident(&next, from_col, to_col);
                }
                if let Some(target_table) = &c.table_rename {
                    next = Self::replace_ident(&next, &c.table, target_table);
                }
            }
            if next != sql_owned {
                Ok(Some(next))
            } else {
                Ok(None)
            }
        })
    }
}

impl OadsHttpHook for ContractSqlEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let method = method.to_string();
        let body = body.to_vec();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/contractsql/contracts" {
                let req: SchemaContract = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                if req.name.trim().is_empty() || req.table.trim().is_empty() {
                    return Some(OadsHttpRouteResponse::json(
                        400,
                        json!({"error": "contract name and table are required"}),
                    ));
                }
                self.register_contract(req.clone());
                return Some(OadsHttpRouteResponse::json(201, json!(req)));
            }
            if method == "GET" && clean == "/v1/contractsql/contracts" {
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({"contracts": self.contracts.read().clone()}),
                ));
            }
            None
        })
    }
}

// ── OADS-013 DataLease Engine ────────────────────────────────────────────────

/// Signed capability lease payload encoded inside `dl1.<payload_b64url>.<sig_hex>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataLeaseRecord {
    pub lease_id: String,
    pub principal: String,
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default = "default_max_rows")]
    pub max_rows: u64,
    #[serde(default = "default_lease_ttl")]
    pub ttl_secs: u64,
    #[serde(default)]
    pub expires_at_unix: u64,
    #[serde(default)]
    pub revoked: bool,
}

fn default_max_rows() -> u64 {
    1000
}

fn default_lease_ttl() -> u64 {
    300
}

/// `OADS-013 DataLease` engine minting and enforcing HMAC-SHA256 signed `dl1.*`
/// capability leases (`DL001` expired/invalid, `DL002` revoked, `DL003` table denied,
/// `DL004` row cap exceeded).
pub struct DataLeaseEngine {
    signing_secret: Vec<u8>,
    leases: RwLock<HashMap<String, DataLeaseRecord>>,
    row_counts: RwLock<HashMap<String, u64>>,
    require_lease: bool,
}

impl DataLeaseEngine {
    pub fn new(signing_secret: impl Into<Vec<u8>>, require_lease: bool) -> Self {
        Self {
            signing_secret: signing_secret.into(),
            leases: RwLock::new(HashMap::new()),
            row_counts: RwLock::new(HashMap::new()),
            require_lease,
        }
    }

    /// Mint a signed `dl1.<payload_b64url>.<sig_hex>` capability token and store the lease.
    pub fn issue_lease(&self, mut lease: DataLeaseRecord) -> String {
        if lease.expires_at_unix == 0 {
            lease.expires_at_unix = now_unix_secs().saturating_add(lease.ttl_secs);
        }
        let payload = serde_json::to_vec(&lease).unwrap_or_default();
        let encoded = URL_SAFE_NO_PAD.encode(&payload);
        let sig = hmac_sha256_hex(&self.signing_secret, encoded.as_bytes());
        self.leases.write().insert(lease.lease_id.clone(), lease);
        format!("dl1.{encoded}.{sig}")
    }

    /// Verify a `dl1.*` token and return its active lease record.
    pub fn verify_token(&self, token: &str) -> Result<DataLeaseRecord, Box<OadsRefusal>> {
        let rest = token.strip_prefix("dl1.").ok_or_else(|| {
            Box::new(OadsRefusal::new(
                "DL001",
                "invalid DataLease token prefix",
                401,
            ))
        })?;
        let (encoded, sig_hex) = rest
            .rsplit_once('.')
            .ok_or_else(|| Box::new(OadsRefusal::new("DL001", "malformed DataLease token", 401)))?;
        let expected_sig = hmac_sha256_hex(&self.signing_secret, encoded.as_bytes());
        if !constant_time_eq_bytes(expected_sig.as_bytes(), sig_hex.as_bytes()) {
            return Err(Box::new(OadsRefusal::new(
                "DL001",
                "DataLease signature verification failed",
                401,
            )));
        }
        let raw = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| {
            Box::new(OadsRefusal::new(
                "DL001",
                "invalid DataLease base64 payload",
                401,
            ))
        })?;
        let claimed: DataLeaseRecord = serde_json::from_slice(&raw).map_err(|_| {
            Box::new(OadsRefusal::new(
                "DL001",
                "invalid DataLease JSON payload",
                401,
            ))
        })?;
        if now_unix_secs() > claimed.expires_at_unix {
            return Err(Box::new(OadsRefusal::new(
                "DL001",
                "DataLease expired",
                401,
            )));
        }
        if let Some(stored) = self.leases.read().get(&claimed.lease_id) {
            if stored.revoked {
                return Err(Box::new(OadsRefusal::new(
                    "DL002",
                    "DataLease revoked",
                    403,
                )));
            }
            return Ok(stored.clone());
        }
        if claimed.revoked {
            return Err(Box::new(OadsRefusal::new(
                "DL002",
                "DataLease revoked",
                403,
            )));
        }
        Ok(claimed)
    }

    pub fn revoke(&self, lease_id: &str) -> bool {
        if let Some(rec) = self.leases.write().get_mut(lease_id) {
            rec.revoked = true;
            true
        } else {
            false
        }
    }

    fn resolve_active_lease(
        &self,
        ctx: &OadsRequestContext,
    ) -> Result<Option<DataLeaseRecord>, Box<OadsRefusal>> {
        if let Some(tok) = ctx.header("x-data-lease") {
            let lease = self.verify_token(tok)?;
            *ctx.session.lease_id.write() = Some(lease.lease_id.clone());
            ctx.session
                .lease_expires_at_unix
                .store(lease.expires_at_unix, Ordering::Release);
            return Ok(Some(lease));
        }
        if let Some(lid) = ctx.session.lease_id.read().clone() {
            if let Some(stored) = self.leases.read().get(&lid).cloned() {
                if stored.revoked {
                    return Err(Box::new(OadsRefusal::new(
                        "DL002",
                        "DataLease revoked",
                        403,
                    )));
                }
                if now_unix_secs() > stored.expires_at_unix {
                    return Err(Box::new(OadsRefusal::new(
                        "DL001",
                        "DataLease expired",
                        401,
                    )));
                }
                return Ok(Some(stored));
            }
        }
        if self.require_lease {
            Err(Box::new(OadsRefusal::new(
                "DL001",
                "DataLease required for this session",
                401,
            )))
        } else {
            Ok(None)
        }
    }
}

impl OadsAuthLeaseHook for DataLeaseEngine {
    fn on_startup<'a>(
        &'a self,
        startup: &'a OadsStartupContext,
    ) -> OadsFuture<'a, OadsStartupAction> {
        let token = startup.oads_params.get("oads.lease").cloned();
        Box::pin(async move {
            match token {
                Some(tok) => match self.verify_token(&tok) {
                    Ok(lease) => OadsStartupAction::Allow(OadsSessionAttributes {
                        lease_id: Some(lease.lease_id),
                        lease_expires_at_unix: lease.expires_at_unix,
                        actor_role: Some(lease.principal),
                        ..OadsSessionAttributes::default()
                    }),
                    Err(refusal) => OadsStartupAction::Deny(*refusal),
                },
                None if self.require_lease => OadsStartupAction::Deny(OadsRefusal::new(
                    "DL001",
                    "missing startup oads.lease parameter",
                    401,
                )),
                None => OadsStartupAction::Allow(OadsSessionAttributes::default()),
            }
        })
    }

    fn check_lease(&self, ctx: &OadsRequestContext) -> Result<(), Box<OadsRefusal>> {
        self.resolve_active_lease(ctx).map(|_| ())
    }
}

impl OadsQueryHook for DataLeaseEngine {
    fn pre_query<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        sql: &'a str,
    ) -> OadsFuture<'a, OadsPreQueryAction> {
        let sql_owned = sql.to_string();
        Box::pin(async move {
            let lease = match self.resolve_active_lease(ctx) {
                Ok(Some(l)) => l,
                Ok(None) => return OadsPreQueryAction::Forward,
                Err(refusal) => return OadsPreQueryAction::Refuse(*refusal),
            };
            if !lease.tables.is_empty() && !lease.tables.iter().any(|t| t == "*") {
                let allowed: Vec<String> = lease
                    .tables
                    .iter()
                    .map(|t| normalize_table_name(t))
                    .collect();
                for tbl in extract_referenced_tables(&sql_owned) {
                    let norm = normalize_table_name(&tbl);
                    if !allowed.contains(&norm) {
                        return OadsPreQueryAction::Refuse(OadsRefusal::new(
                            "DL003",
                            format!(
                                "DataLease '{}' does not permit table '{tbl}'",
                                lease.lease_id
                            ),
                            403,
                        ));
                    }
                }
            }
            OadsPreQueryAction::Forward
        })
    }
}

impl OadsResponseHook for DataLeaseEngine {
    fn on_data_row(
        &self,
        ctx: &OadsRequestContext,
        _tables: &[String],
        _columns: &[OadsColumnMeta],
        _row: &[Option<Vec<u8>>],
    ) -> OadsRowAction {
        let Some(lid) = ctx.session.lease_id.read().clone() else {
            return OadsRowAction::Keep;
        };
        let Some(max_rows) = self.leases.read().get(&lid).map(|l| l.max_rows) else {
            return OadsRowAction::Keep;
        };
        let mut counts = self.row_counts.write();
        let entry = counts.entry(lid).or_insert(0);
        if *entry >= max_rows {
            ctx.session
                .push_header("X-DataLease-Error", "DL004:max_rows_exceeded");
            return OadsRowAction::Drop;
        }
        *entry = entry.saturating_add(1);
        OadsRowAction::Keep
    }
}

impl OadsHttpHook for DataLeaseEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let method = method.to_string();
        let body = body.to_vec();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/datalease/leases" {
                let req: DataLeaseRecord = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                if req.lease_id.trim().is_empty() {
                    return Some(OadsHttpRouteResponse::json(
                        400,
                        json!({"error": "lease_id required"}),
                    ));
                }
                let lease_id = req.lease_id.clone();
                let max_rows = req.max_rows;
                let token = self.issue_lease(req);
                return Some(OadsHttpRouteResponse::json(
                    201,
                    json!({
                        "lease_id": lease_id,
                        "token": token,
                        "max_rows": max_rows,
                    }),
                ));
            }
            if method == "POST" && clean == "/v1/datalease/revoke" {
                #[derive(Deserialize)]
                struct RevokeReq {
                    lease_id: String,
                }
                let req: RevokeReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                let ok = self.revoke(&req.lease_id);
                return Some(OadsHttpRouteResponse::json(
                    if ok { 200 } else { 404 },
                    json!({"lease_id": req.lease_id, "revoked": ok}),
                ));
            }
            if method == "GET" && clean == "/v1/datalease/leases" {
                let items: Vec<DataLeaseRecord> = self.leases.read().values().cloned().collect();
                return Some(OadsHttpRouteResponse::json(200, json!({"leases": items})));
            }
            None
        })
    }
}

// ── OADS-016 CausalTrace Engine ──────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CausalTraceRecord {
    pub trace_id: String,
    pub span_id: String,
    pub traceparent: String,
    pub branch: String,
    pub sql: String,
    pub lsn: u64,
    pub rows: u64,
    pub digest: String,
    pub recorded_at_unix: u64,
}

/// `OADS-016 CausalTrace` engine propagating W3C `traceparent` headers and
/// recording bounded SHA-256 causal receipts.
pub struct CausalTraceEngine {
    max_spans: usize,
    spans: RwLock<VecDeque<CausalTraceRecord>>,
    seq: AtomicU64,
}

impl Default for CausalTraceEngine {
    fn default() -> Self {
        Self::new(1024)
    }
}

impl CausalTraceEngine {
    pub fn new(max_spans: usize) -> Self {
        Self {
            max_spans: max_spans.max(16),
            spans: RwLock::new(VecDeque::new()),
            seq: AtomicU64::new(1),
        }
    }

    fn parse_traceparent(header: &str) -> Option<(String, String)> {
        let mut parts = header.split('-');
        let version = parts.next()?;
        let trace_id = parts.next()?;
        let span_id = parts.next()?;
        if version.len() == 2 && trace_id.len() == 32 && span_id.len() == 16 {
            Some((trace_id.to_string(), span_id.to_string()))
        } else {
            None
        }
    }

    fn next_hex16(&self) -> String {
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        let h = Sha256::digest(format!("{n}:{}", now_unix_secs()).as_bytes());
        hex_encode(&h[..8])
    }

    fn record_entry(
        &self,
        trace_id: &str,
        span_id: &str,
        branch: &str,
        sql: &str,
        lsn: u64,
        rows: u64,
    ) -> CausalTraceRecord {
        let normalized_trace =
            if trace_id.len() == 32 && trace_id.bytes().all(|b| b.is_ascii_hexdigit()) {
                trace_id.to_ascii_lowercase()
            } else {
                hex_encode(&Sha256::digest(trace_id.as_bytes())[..16])
            };
        let normalized_span =
            if span_id.len() == 16 && span_id.bytes().all(|b| b.is_ascii_hexdigit()) {
                span_id.to_ascii_lowercase()
            } else {
                hex_encode(&Sha256::digest(span_id.as_bytes())[..8])
            };
        let traceparent = format!("00-{normalized_trace}-{normalized_span}-01");
        let digest = sha256_digest(
            format!("causal:v1:{trace_id}:{span_id}:{branch}:{lsn}:{rows}:{sql}").as_bytes(),
        );
        let rec = CausalTraceRecord {
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            traceparent,
            branch: branch.to_string(),
            sql: sql.to_string(),
            lsn,
            rows,
            digest,
            recorded_at_unix: now_unix_secs(),
        };
        let mut guard = self.spans.write();
        if guard.len() >= self.max_spans {
            guard.pop_front();
        }
        guard.push_back(rec.clone());
        rec
    }
}

impl OadsCausalTraceHook for CausalTraceEngine {
    fn on_span_start(&self, ctx: &OadsRequestContext, _sql: &str) -> OadsTraceSpan {
        let inbound_tp = ctx
            .header("traceparent")
            .map(str::to_string)
            .or_else(|| ctx.session.traceparent.read().clone());
        let (trace_id, parent_span_id) = inbound_tp
            .as_deref()
            .and_then(Self::parse_traceparent)
            .map(|(t, p)| (t, Some(p)))
            .unwrap_or_else(|| (hex_encode(uuid::Uuid::new_v4().as_bytes()), None));
        let span_id = self.next_hex16();
        let tp = format!("00-{trace_id}-{span_id}-01");
        *ctx.session.traceparent.write() = Some(tp);
        OadsTraceSpan {
            trace_id,
            span_id,
            parent_span_id,
        }
    }

    fn on_span_end(
        &self,
        ctx: &OadsRequestContext,
        span: OadsTraceSpan,
        lsn: u64,
        rows: u64,
        _error: Option<&str>,
    ) -> Vec<(String, String)> {
        let sql = ctx.session.current_sql.read().clone().unwrap_or_default();
        let rec = self.record_entry(&span.trace_id, &span.span_id, "main", &sql, lsn, rows);
        vec![
            ("traceparent".to_string(), rec.traceparent),
            ("X-Causal-Trace-Digest".to_string(), rec.digest),
        ]
    }
}

impl OadsHttpHook for CausalTraceEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let method = method.to_string();
        let body = body.to_vec();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/causaltrace/record" {
                #[derive(Deserialize)]
                struct RecordReq {
                    trace_id: String,
                    #[serde(default = "default_branch")]
                    branch: String,
                    sql: String,
                    #[serde(default)]
                    lsn: u64,
                    #[serde(default)]
                    rows: u64,
                }
                fn default_branch() -> String {
                    "main".to_string()
                }
                let req: RecordReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                let span_id = self.next_hex16();
                let rec = self.record_entry(
                    &req.trace_id,
                    &span_id,
                    &req.branch,
                    &req.sql,
                    req.lsn,
                    req.rows,
                );
                return Some(
                    OadsHttpRouteResponse::json(200, json!(rec))
                        .with_header("traceparent", &rec.traceparent)
                        .with_header("X-Causal-Trace-Digest", &rec.digest),
                );
            }
            if method == "GET" && clean == "/v1/causaltrace/spans" {
                let items: Vec<CausalTraceRecord> = self.spans.read().iter().cloned().collect();
                return Some(OadsHttpRouteResponse::json(200, json!({"spans": items})));
            }
            None
        })
    }
}

// ── OADS-017 BudgetSQL Engine ────────────────────────────────────────────────

/// `OADS-017 BudgetSQL` engine enforcing hard row/latency/cost caps.
///
/// Emits canonical SQLSTATE `BS001` with HTTP `429` by default (or HTTP `402`
/// when `ap2_mode` is enabled for agentic payment protocols).
pub struct BudgetSqlEngine {
    signing_secret: Vec<u8>,
    /// What a statement may cost when its request names no `Query-Budget`.
    default_budget: u64,
    total_spent: AtomicU64,
    default_max_rows: u64,
    ap2_mode: AtomicBool,
}

impl BudgetSqlEngine {
    pub fn new(
        signing_secret: impl Into<Vec<u8>>,
        default_budget: u64,
        default_max_rows: u64,
        ap2_mode: bool,
    ) -> Self {
        Self {
            signing_secret: signing_secret.into(),
            default_budget,
            total_spent: AtomicU64::new(0),
            default_max_rows,
            ap2_mode: AtomicBool::new(ap2_mode),
        }
    }

    /// The budget of the next statement. Each one has its own: what others
    /// have spent does not lower it.
    pub fn remaining(&self) -> u64 {
        self.default_budget
    }

    fn receipt_header(&self, resv_id: &str, cost: u64, remaining: u64) -> String {
        let sig = hmac_sha256_hex(
            &self.signing_secret,
            format!("{resv_id}:{cost}:{remaining}").as_bytes(),
        );
        format!(
            "id={resv_id};cost={cost};remaining={remaining};sig={}",
            &sig[..16]
        )
    }
}

impl OadsBudgetHook for BudgetSqlEngine {
    fn check_budget<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        _sql: &'a str,
        estimated_cost: u64,
    ) -> OadsFuture<'a, Result<OadsBudgetReservation, OadsRefusal>> {
        let header_cap = ctx
            .header("query-budget")
            .and_then(|v| v.trim().parse::<u64>().ok());
        Box::pin(async move {
            let status = if self.ap2_mode.load(Ordering::Acquire) {
                402
            } else {
                429
            };
            // A client can lower the budget, not raise it.
            let budget = header_cap.map_or(self.default_budget, |cap| cap.min(self.default_budget));
            let Some(remaining) = budget.checked_sub(estimated_cost) else {
                return Err(OadsRefusal::new(
                    "BS001",
                    format!("BS001: estimated cost {estimated_cost} exceeds Query-Budget {budget}"),
                    status,
                )
                .with_header("Query-Budget", budget.to_string()));
            };
            self.total_spent
                .fetch_add(estimated_cost, Ordering::Relaxed);
            let id = uuid::Uuid::new_v4().to_string();
            let receipt = self.receipt_header(&id, estimated_cost, remaining);
            Ok(OadsBudgetReservation {
                id,
                estimated_cost,
                remaining_budget: remaining,
                extra_headers: vec![
                    ("Query-Budget".to_string(), remaining.to_string()),
                    ("Query-Cost-Receipt".to_string(), receipt),
                ],
            })
        })
    }

    fn settle_budget<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        reservation: OadsBudgetReservation,
        actual_rows: u64,
        _elapsed_us: u64,
    ) -> OadsFuture<'a, Vec<(String, String)>> {
        Box::pin(async move {
            let receipt = format!(
                "{};actual_rows={actual_rows}",
                self.receipt_header(
                    &reservation.id,
                    reservation.estimated_cost,
                    reservation.remaining_budget
                )
            );
            vec![("Query-Cost-Receipt".to_string(), receipt)]
        })
    }
}

impl OadsHttpHook for BudgetSqlEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let method = method.to_string();
        let body = body.to_vec();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/budgetsql/evaluate" {
                #[derive(Deserialize)]
                struct EvalReq {
                    #[serde(default)]
                    max_latency_ms: u64,
                    #[serde(default)]
                    max_rows_scanned: Option<u64>,
                    #[serde(default)]
                    estimated_rows: u64,
                    #[serde(default)]
                    allow_approximate: bool,
                    #[serde(default)]
                    mode: Option<String>,
                }
                let req: EvalReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                let max_rows = req.max_rows_scanned.unwrap_or(self.default_max_rows);
                let ap2 = self.ap2_mode.load(Ordering::Acquire)
                    || req
                        .mode
                        .as_deref()
                        .is_some_and(|m| m.eq_ignore_ascii_case("ap2"));
                let deny_status = if ap2 { 402 } else { 429 };
                let exceeded = req.estimated_rows > max_rows && !req.allow_approximate;
                let id = uuid::Uuid::new_v4().to_string();
                let remaining = self.remaining();
                let receipt = self.receipt_header(&id, req.estimated_rows, remaining);
                if exceeded {
                    return Some(
                        OadsHttpRouteResponse::json(
                            deny_status,
                            json!({
                                "allowed": false,
                                "sqlstate": "BS001",
                                "error": format!("BS001: estimated_rows {} exceeds max_rows_scanned {max_rows}", req.estimated_rows),
                                "max_latency_ms": req.max_latency_ms,
                                "max_rows_scanned": max_rows,
                                "estimated_rows": req.estimated_rows,
                            }),
                        )
                        .with_header("Query-Budget", max_rows.to_string())
                        .with_header("Query-Cost-Receipt", receipt),
                    );
                }
                return Some(
                    OadsHttpRouteResponse::json(
                        200,
                        json!({
                            "allowed": true,
                            "approximate": req.estimated_rows > max_rows,
                            "max_latency_ms": req.max_latency_ms,
                            "max_rows_scanned": max_rows,
                            "estimated_rows": req.estimated_rows,
                            "remaining_budget": remaining,
                        }),
                    )
                    .with_header("Query-Budget", remaining.to_string())
                    .with_header("Query-Cost-Receipt", receipt),
                );
            }
            if method == "GET" && clean == "/v1/budgetsql/usage" {
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({
                        "remaining_budget": self.remaining(),
                        "total_spent": self.total_spent.load(Ordering::Acquire),
                        "ap2_mode": self.ap2_mode.load(Ordering::Acquire),
                    }),
                ));
            }
            None
        })
    }
}

// ── OADS-020 ShadowCut Engine ────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowCutRecord {
    pub cut_id: String,
    pub primary_branch: String,
    pub shadow_branch: String,
    pub status: String,
    pub created_at_unix: u64,
}

#[derive(Debug, Default)]
struct ShadowParityCounters {
    total: AtomicU64,
    row_count_matches: AtomicU64,
    row_hash_matches: AtomicU64,
    mismatches: AtomicU64,
    budget_exceeded: AtomicU64,
}

/// `OADS-020 ShadowCut` engine tracking live shadow parity metrics and gating
/// cutovers fail-closed with SQLSTATE `SH001`.
pub struct ShadowCutEngine {
    min_parity_pct: f64,
    min_validated_rows: u64,
    cuts: RwLock<HashMap<String, ShadowCutRecord>>,
    counters: ShadowParityCounters,
}

impl ShadowCutEngine {
    pub fn new(min_parity_pct: f64, min_validated_rows: u64) -> Self {
        Self {
            min_parity_pct: min_parity_pct.clamp(0.0, 100.0),
            min_validated_rows,
            cuts: RwLock::new(HashMap::new()),
            counters: ShadowParityCounters::default(),
        }
    }

    pub fn parity_pct(&self) -> f64 {
        let total = self.counters.total.load(Ordering::Acquire);
        if total == 0 {
            return 100.0;
        }
        let matched = self.counters.row_hash_matches.load(Ordering::Acquire);
        (matched as f64 / total as f64) * 100.0
    }
}

impl OadsShadowCutHook for ShadowCutEngine {
    fn on_shadow_parity(&self, event: &OadsShadowParityEvent) {
        self.counters.total.fetch_add(1, Ordering::AcqRel);
        if event.row_count_match {
            self.counters
                .row_count_matches
                .fetch_add(1, Ordering::AcqRel);
        }
        if event.both_succeeded && event.row_count_match && event.row_hash_match {
            self.counters
                .row_hash_matches
                .fetch_add(1, Ordering::AcqRel);
        } else {
            self.counters.mismatches.fetch_add(1, Ordering::AcqRel);
        }
        if event.budget_exceeded {
            self.counters.budget_exceeded.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn approve_cutover(
        &self,
        job_id: uuid::Uuid,
        _from_addr: &str,
        _to_addr: &str,
        validated_rows: u64,
    ) -> Result<(), Box<OadsRefusal>> {
        if validated_rows < self.min_validated_rows {
            return Err(Box::new(OadsRefusal::new(
                "SH001",
                format!(
                    "SH001: cutover {job_id} denied: validated_rows={validated_rows} < min={}",
                    self.min_validated_rows
                ),
                409,
            )));
        }
        let total = self.counters.total.load(Ordering::Acquire);
        let pct = self.parity_pct();
        if total > 0 && pct < self.min_parity_pct {
            return Err(Box::new(OadsRefusal::new(
                "SH001",
                format!(
                    "SH001: cutover {job_id} denied: parity={pct:.2}% < min={:.2}%",
                    self.min_parity_pct
                ),
                409,
            )));
        }
        Ok(())
    }
}

impl OadsHttpHook for ShadowCutEngine {
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        method: &'a str,
        path: &'a str,
        body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        let clean = strip_query(path).to_string();
        let method = method.to_string();
        let body = body.to_vec();
        Box::pin(async move {
            if method == "POST" && clean == "/v1/shadowcut/cuts" {
                #[derive(Deserialize)]
                struct CreateCutReq {
                    cut_id: String,
                    #[serde(default = "default_branch")]
                    primary_branch: String,
                    #[serde(default = "default_branch")]
                    shadow_branch: String,
                }
                fn default_branch() -> String {
                    "main".to_string()
                }
                let req: CreateCutReq = match parse_json_body(&body) {
                    Ok(v) => v,
                    Err(resp) => return Some(resp),
                };
                if req.cut_id.trim().is_empty() {
                    return Some(OadsHttpRouteResponse::json(
                        400,
                        json!({"error": "cut_id required"}),
                    ));
                }
                let rec = ShadowCutRecord {
                    cut_id: req.cut_id.clone(),
                    primary_branch: req.primary_branch,
                    shadow_branch: req.shadow_branch,
                    status: "mirroring".to_string(),
                    created_at_unix: now_unix_secs(),
                };
                self.cuts.write().insert(req.cut_id, rec.clone());
                return Some(OadsHttpRouteResponse::json(201, json!(rec)));
            }
            if method == "GET" && clean == "/v1/shadowcut/cuts" {
                let items: Vec<ShadowCutRecord> = self.cuts.read().values().cloned().collect();
                return Some(OadsHttpRouteResponse::json(
                    200,
                    json!({
                        "cuts": items,
                        "total_compared": self.counters.total.load(Ordering::Acquire),
                        "row_count_matches": self.counters.row_count_matches.load(Ordering::Acquire),
                        "row_hash_matches": self.counters.row_hash_matches.load(Ordering::Acquire),
                        "mismatches": self.counters.mismatches.load(Ordering::Acquire),
                        "budget_exceeded": self.counters.budget_exceeded.load(Ordering::Acquire),
                        "parity_pct": self.parity_pct(),
                    }),
                ));
            }
            None
        })
    }
}

// ── Conformance Bundle ───────────────────────────────────────────────────────

/// Bundle wiring `GET /v1/oads/standards` and all 9 Proxy OADS engines into an
/// [`OadsRegistryBuilder`].
pub struct OadsConformanceBundle {
    pub catalog: Arc<OadsCatalogHook>,
    pub spectx: Arc<SpecTxControlEngine>,
    pub trusttags: Arc<TrustTagsControlEngine>,
    pub ghostbranch: Arc<GhostBranchEngine>,
    pub semcache: Arc<SemCacheWireEngine>,
    pub contractsql: Arc<ContractSqlEngine>,
    pub datalease: Arc<DataLeaseEngine>,
    pub causaltrace: Arc<CausalTraceEngine>,
    pub budgetsql: Arc<BudgetSqlEngine>,
    pub shadowcut: Arc<ShadowCutEngine>,
}

impl OadsConformanceBundle {
    pub fn new(signing_secret: impl Into<Vec<u8>>) -> Self {
        let secret = signing_secret.into();
        Self {
            catalog: Arc::new(OadsCatalogHook),
            spectx: Arc::new(SpecTxControlEngine::new()),
            trusttags: Arc::new(TrustTagsControlEngine::new()),
            ghostbranch: Arc::new(GhostBranchEngine::new(secret.clone())),
            semcache: Arc::new(SemCacheWireEngine::new(0.8, 300)),
            contractsql: Arc::new(ContractSqlEngine::new()),
            datalease: Arc::new(DataLeaseEngine::new(secret.clone(), false)),
            causaltrace: Arc::new(CausalTraceEngine::new(1024)),
            budgetsql: Arc::new(BudgetSqlEngine::new(secret, 1_000_000, 100_000, false)),
            shadowcut: Arc::new(ShadowCutEngine::new(99.9, 1)),
        }
    }

    pub fn register_into(self, builder: OadsRegistryBuilder) -> OadsRegistryBuilder {
        builder
            .with_http_hook(self.catalog)
            .with_http_hook(self.spectx)
            .with_http_hook(self.trusttags)
            .with_response_hook(Arc::clone(&self.ghostbranch) as Arc<dyn OadsResponseHook>)
            .with_http_hook(self.ghostbranch)
            .with_sem_cache_hook(Arc::clone(&self.semcache) as Arc<dyn OadsSemCacheHook>)
            .with_http_hook(self.semcache)
            .with_contract_rewrite_hook(
                Arc::clone(&self.contractsql) as Arc<dyn OadsContractRewriteHook>
            )
            .with_http_hook(self.contractsql)
            .with_auth_lease_hook(Arc::clone(&self.datalease) as Arc<dyn OadsAuthLeaseHook>)
            .with_query_hook(Arc::clone(&self.datalease) as Arc<dyn OadsQueryHook>)
            .with_response_hook(Arc::clone(&self.datalease) as Arc<dyn OadsResponseHook>)
            .with_http_hook(self.datalease)
            .with_causal_trace_hook(Arc::clone(&self.causaltrace) as Arc<dyn OadsCausalTraceHook>)
            .with_http_hook(self.causaltrace)
            .with_budget_hook(Arc::clone(&self.budgetsql) as Arc<dyn OadsBudgetHook>)
            .with_http_hook(self.budgetsql)
            .with_shadow_cut_hook(Arc::clone(&self.shadowcut) as Arc<dyn OadsShadowCutHook>)
            .with_http_hook(self.shadowcut)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oads::session::{OadsProtocol, OadsSessionState};

    fn test_ctx(headers: Vec<(&str, &str)>) -> OadsRequestContext {
        let sess = Arc::new(OadsSessionState::new("sess-1", "127.0.0.1"));
        let mut map = HashMap::new();
        for (k, v) in headers {
            map.insert(k.to_ascii_lowercase(), v.to_string());
        }
        sess.request_context(OadsProtocol::HttpSql, map)
    }

    #[tokio::test]
    async fn ghostbranch_masks_pii_deterministically() {
        let eng = GhostBranchEngine::new(b"secret");
        eng.register_branch(GhostBranchRecord {
            name: "g1".into(),
            parent: "main".into(),
            masks: vec![
                GhostMaskRule {
                    table: "users".into(),
                    column: "email".into(),
                    kind: GhostMaskKind::Synthetic,
                },
                GhostMaskRule {
                    table: "users".into(),
                    column: "ssn".into(),
                    kind: GhostMaskKind::Redact,
                },
            ],
        });
        let ctx = test_ctx(vec![("x-ghost-branch", "g1")]);
        let cols = vec![
            OadsColumnMeta {
                name: "email".into(),
                table_oid: 0,
                column_attr: 1,
                type_oid: 25,
                format_code: 0,
            },
            OadsColumnMeta {
                name: "ssn".into(),
                table_oid: 0,
                column_attr: 2,
                type_oid: 25,
                format_code: 0,
            },
        ];
        let row = vec![
            Some(b"alice@example.com".to_vec()),
            Some(b"123-45".to_vec()),
        ];
        let OadsRowAction::Transform(next) = eng.on_data_row(&ctx, &["users".into()], &cols, &row)
        else {
            panic!("expected transform");
        };
        let email = String::from_utf8(next[0].clone().unwrap()).unwrap();
        assert!(email.ends_with("@synthetic.invalid"), "email={email}");
        assert_eq!(next[1].as_deref(), Some(b"[REDACTED]".as_slice()));
    }

    #[tokio::test]
    async fn semcache_isolates_tenant_and_invalidates_by_table_epoch() {
        let eng = SemCacheWireEngine::new(0.75, 60);
        let res = OadsSyntheticResult::single_text("v", "42", "SELECT 1");
        eng.put_scoped(
            "agent",
            "t1",
            "r1",
            "SELECT total FROM orders WHERE id = 1",
            vec!["orders".into()],
            res,
        );
        assert!(eng
            .lookup_scoped("agent", "t1", "r1", "SELECT total FROM orders WHERE id = 1")
            .is_some());
        assert!(eng
            .lookup_scoped("agent", "t2", "r1", "SELECT total FROM orders WHERE id = 1")
            .is_none());
        eng.bump_tables(&["orders".into()]);
        assert!(eng
            .lookup_scoped("agent", "t1", "r1", "SELECT total FROM orders WHERE id = 1")
            .is_none());
    }

    #[tokio::test]
    async fn contractsql_rewrites_by_schema_version() {
        let eng = ContractSqlEngine::new();
        let mut renames = BTreeMap::new();
        renames.insert("full_name".into(), "display_name".into());
        eng.register_contract(SchemaContract {
            name: "users_v1".into(),
            version: 1,
            table: "users".into(),
            required_columns: vec!["id".into()],
            column_renames: renames,
            table_rename: None,
        });
        let ctx = test_ctx(vec![]);
        let rewritten = eng
            .rewrite_for_contract(&ctx, "SELECT id, full_name FROM users", Some("v1"))
            .await
            .unwrap();
        assert_eq!(
            rewritten.as_deref(),
            Some("SELECT id, display_name FROM users")
        );
        assert!(eng
            .rewrite_for_contract(&ctx, "SELECT id, full_name FROM users", Some("v2"))
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn datalease_verifies_revokes_and_enforces_table_and_row_caps() {
        let eng = DataLeaseEngine::new(b"lease-key", false);
        let tok = eng.issue_lease(DataLeaseRecord {
            lease_id: "l1".into(),
            principal: "agent".into(),
            tables: vec!["orders".into()],
            max_rows: 1,
            ttl_secs: 60,
            expires_at_unix: 0,
            revoked: false,
        });
        let ctx = test_ctx(vec![("x-data-lease", &tok)]);
        assert!(matches!(
            eng.pre_query(&ctx, "SELECT * FROM orders").await,
            OadsPreQueryAction::Forward
        ));
        let OadsPreQueryAction::Refuse(r) = eng.pre_query(&ctx, "SELECT * FROM secrets").await
        else {
            panic!("expected DL003 refusal");
        };
        assert_eq!(r.sqlstate, "DL003");
        assert!(matches!(
            eng.on_data_row(&ctx, &[], &[], &[Some(b"1".to_vec())]),
            OadsRowAction::Keep
        ));
        assert!(matches!(
            eng.on_data_row(&ctx, &[], &[], &[Some(b"2".to_vec())]),
            OadsRowAction::Drop
        ));
        assert!(eng.revoke("l1"));
        assert_eq!(eng.verify_token(&tok).unwrap_err().sqlstate, "DL002");
    }

    /// A proxy does not stop serving because of the statements it has served.
    #[tokio::test]
    async fn each_statement_has_a_budget_of_its_own() {
        let budget = BudgetSqlEngine::new(b"bkey", 100, 10, false);
        let ctx = test_ctx(vec![]);
        for _ in 0..3 {
            let granted = budget.check_budget(&ctx, "SELECT 1", 60).await.unwrap();
            assert_eq!(granted.remaining_budget, 40);
        }
        let refused = budget.check_budget(&ctx, "SELECT 1", 101).await;
        assert_eq!(refused.unwrap_err().sqlstate, "BS001");
        let capped = test_ctx(vec![("query-budget", "50")]);
        let refused = budget.check_budget(&capped, "SELECT 1", 60).await;
        assert_eq!(refused.unwrap_err().sqlstate, "BS001");
        let raised = test_ctx(vec![("query-budget", "1000")]);
        let refused = budget.check_budget(&raised, "SELECT 1", 101).await;
        assert_eq!(refused.unwrap_err().sqlstate, "BS001");
        assert_eq!(budget.total_spent.load(Ordering::Relaxed), 180);
    }

    #[tokio::test]
    async fn budgetsql_returns_bs001_429_and_shadowcut_denies_sh001() {
        let budget = BudgetSqlEngine::new(b"bkey", 100, 10, false);
        let ctx = test_ctx(vec![]);
        let resp = budget
            .handle_custom_route(
                &ctx,
                "POST",
                "/v1/budgetsql/evaluate",
                br#"{"max_latency_ms":50,"max_rows_scanned":10,"estimated_rows":100,"allow_approximate":false}"#,
            )
            .await
            .expect("handled");
        assert_eq!(resp.status, 429);
        assert!(resp.body.to_string().contains("BS001"));

        let cut = ShadowCutEngine::new(99.9, 2);
        let err = cut
            .approve_cutover(uuid::Uuid::new_v4(), "a", "b", 1)
            .unwrap_err();
        assert_eq!(err.sqlstate, "SH001");
        cut.on_shadow_parity(&OadsShadowParityEvent {
            sql: "SELECT 1".into(),
            both_succeeded: true,
            row_count_match: true,
            row_hash_match: false,
            primary_elapsed_us: 10,
            shadow_elapsed_us: 12,
            budget_exceeded: false,
            primary_error: None,
            shadow_error: None,
        });
        let err = cut
            .approve_cutover(uuid::Uuid::new_v4(), "a", "b", 10)
            .unwrap_err();
        assert_eq!(err.sqlstate, "SH001");
    }

    #[test]
    fn standards_catalog_distinguishes_20_ids_from_9_builtin_engines() {
        assert_eq!(ALL_OADS_STANDARDS.len(), 20);
        assert_eq!(PROXY_OADS_STANDARDS.len(), 9);
        let payload = standards_catalog_json();
        assert_eq!(payload["standards"].as_array().unwrap().len(), 20);
        assert_eq!(payload["proxy_seams"].as_array().unwrap().len(), 9);
        for id in PROXY_OADS_STANDARDS {
            assert!(
                ALL_OADS_STANDARDS.contains(id),
                "proxy seam {id} missing from catalog"
            );
        }
    }
}
