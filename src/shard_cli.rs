//! Zero-boilerplate Sharding CLI (`heliosdb-proxy shard`, `PX-W09`).
//!
//! Strictly follows HeliosProxy's architectural boundary: data movement and
//! resharding belong to the underlying database (never the proxy). This CLI
//! automates `[sharding]` TOML generation, PostgreSQL `pg_catalog` schema
//! discovery, offline routing simulation (`explain` / `what-if`), live fleet
//! observability (`status` / `skew` / `advisor`), and S4 write-hold handover
//! signaling around database-driven migrations.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::backend::{tls::default_client_config, BackendClient, BackendConfig, TlsMode};
use crate::cluster_cli::parse_endpoints;
use crate::config::{
    KeyFamily, KeylessWritePolicy, ProxyConfig, ShardFunction, ShardGroupConfig, ShardKeyColumn,
    ShardedTableConfig, ShardingConfig, TableShardClass,
};
use crate::sharding::advisor::CandidateKeyRecommendation;
use crate::sharding::extractor::BindValue;
use crate::sharding::hash::{
    hdb_slot_v1, parse_datum_for_family_with_mode, pg_hash_slot, KeyDatum, ShardHashMode,
    HDB_SLOT_COUNT,
};
use crate::sharding::map::normalize_ident;
use crate::sharding::{RoutePlan, RoutingPlanCache, ShardAdvisor, ShardMap, ShardMapSnapshot};

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

const TENANT_CANDIDATE_COLUMNS: &[&str] = &[
    "tenant_id",
    "org_id",
    "organization_id",
    "account_id",
    "workspace_id",
    "customer_id",
    "user_id",
];

/// Top-level `heliosdb-proxy shard` arguments.
#[derive(Args, Debug, Clone)]
pub struct ShardArgs {
    /// Single proxy admin URL or `host:port` (used when `--endpoints` is unset).
    #[arg(long, default_value = "http://127.0.0.1:9090", global = true)]
    pub admin: String,

    /// Comma-separated admin endpoints (`HELIOS_CLUSTER_ENDPOINTS`).
    #[arg(long, global = true)]
    pub endpoints: Option<String>,

    /// Admin bearer token (`HELIOS_ADMIN_TOKEN`).
    #[arg(long, global = true)]
    pub token: Option<String>,

    /// HTTP timeout per endpoint in seconds.
    #[arg(long, default_value_t = 10, global = true)]
    pub timeout_secs: u64,

    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub action: ShardAction,
}

#[derive(Subcommand, Debug, Clone)]
pub enum ShardAction {
    /// Bootstrap a validated `proxy.toml` `[sharding]` topology with minimal input.
    Init(InitArgs),
    /// Interactive 4–5 prompt wizard generating a validated sharding config.
    Wizard(WizardArgs),
    /// Introspect PostgreSQL `pg_catalog` to recommend shard keys, colocations, and `[sharding]` TOML.
    Discover(DiscoverArgs),
    /// Register an empty shard node in `proxy.toml` (defaults to `slot_ranges = []`; DB moves data).
    AddShard(AddShardArgs),
    /// Remove a shard from `proxy.toml` (refuses while it owns slots unless `--force-clear-slots`).
    RemoveShard(RemoveShardArgs),
    /// Add (or replace) a table rule (`tbl:col[:family]`, `tbl:reference`, `tbl:local`) in `proxy.toml`.
    AddTable(AddTableArgs),
    /// Remove a table rule from `proxy.toml`.
    RemoveTable(RemoveTableArgs),
    /// Offline slot/shard explanation for a SQL query (`--sql`) or typed table key (`--table` + `--key`).
    Explain(ExplainArgs),
    /// Replay a workload file offline (or live via `--live`) against a `[sharding]` config.
    WhatIf(WhatIfArgs),
    /// Inspect `/api/sharding/status` across one or more proxies.
    Status,
    /// Inspect `/api/sharding/skew` slot histograms and skew ratio across proxies.
    Skew,
    /// Inspect `/api/sharding/advisor` recommendations and optionally merge into `proxy.toml`.
    Advisor(AdvisorArgs),
    /// Push `[sharding]` shards and tables from `proxy.toml` to live proxies (`POST /api/sharding/map`).
    Apply(ApplyArgs),
    /// Inspect all shards to find rows of unlisted tables (or used sequences) spread onto non-home shards.
    #[command(visible_alias = "check-home")]
    AuditUnlisted(AuditUnlistedArgs),
    /// Signal S4 handover write-hold (`begin` / `complete`) around database-driven slot moves.
    Handover(HandoverArgs),
    /// Audit sharded `text` and `auto` keys whose slot changes from `legacy_v1` to `strict_v2`.
    #[command(visible_alias = "audit-hash")]
    MigrateHash(MigrateHashArgs),
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardFunctionCli {
    #[value(name = "hdb_slot_v1")]
    HdbSlotV1,
    #[value(name = "pg_hash")]
    PgHash,
    #[value(name = "list")]
    List,
    #[value(name = "range")]
    Range,
    #[value(name = "schema")]
    Schema,
    #[value(name = "tenant")]
    Tenant,
}

impl From<ShardFunctionCli> for ShardFunction {
    fn from(v: ShardFunctionCli) -> Self {
        match v {
            ShardFunctionCli::HdbSlotV1 => ShardFunction::HdbSlotV1,
            ShardFunctionCli::PgHash => ShardFunction::PgHash,
            ShardFunctionCli::List => ShardFunction::List,
            ShardFunctionCli::Range => ShardFunction::Range,
            ShardFunctionCli::Schema => ShardFunction::Schema,
            ShardFunctionCli::Tenant => ShardFunction::Tenant,
        }
    }
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeylessWriteCli {
    #[value(name = "refuse")]
    Refuse,
    #[value(name = "fan_out")]
    FanOut,
}

impl From<KeylessWriteCli> for KeylessWritePolicy {
    fn from(v: KeylessWriteCli) -> Self {
        match v {
            KeylessWriteCli::Refuse => KeylessWritePolicy::Refuse,
            KeylessWriteCli::FanOut => KeylessWritePolicy::FanOut,
        }
    }
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableClassCli {
    #[value(name = "sharded")]
    Sharded,
    #[value(name = "reference")]
    Reference,
    #[value(name = "local")]
    Local,
}

impl From<TableClassCli> for TableShardClass {
    fn from(v: TableClassCli) -> Self {
        match v {
            TableClassCli::Sharded => TableShardClass::Sharded,
            TableClassCli::Reference => TableShardClass::Reference,
            TableClassCli::Local => TableShardClass::Local,
        }
    }
}

#[derive(Args, Debug, Clone)]
pub struct InitArgs {
    /// Shard nodes (`host[:port]`, `id=host[:port]`, or `id=primary+rep1+rep2`), CSV or repeatable.
    #[arg(long, value_delimiter = ',')]
    pub nodes: Vec<String>,

    /// Table specs (`tbl:col[:family]`, `tbl:c1:f1+c2:f2`, `tbl:col@coloc`, `tbl:reference`, `tbl:local`).
    #[arg(long = "table")]
    pub tables: Vec<String>,

    /// Reference table names (broadcast writes, local reads), CSV or repeatable.
    #[arg(long, value_delimiter = ',')]
    pub reference: Vec<String>,

    /// Local table names (bypass sharding / routed to primary shard), CSV or repeatable.
    #[arg(long, value_delimiter = ',')]
    pub local: Vec<String>,

    /// PostgreSQL URL (`postgres://user:pass@host:port/db`) for `pg_catalog` schema discovery.
    #[arg(long)]
    pub from_db: Option<String>,

    /// Schemas inspected by `--from-db` (default: `public`).
    #[arg(long, value_delimiter = ',')]
    pub schema: Vec<String>,

    /// Preferred shard-key column name when auto-discovering via `--from-db`.
    #[arg(long)]
    pub shard_key: Option<String>,

    /// Estimated row threshold at or below which un-linked PK tables classify as `reference`.
    #[arg(long, default_value_t = 1000)]
    pub reference_max_rows: i64,

    /// Default shard hash/placement function.
    #[arg(long = "function", value_enum, default_value_t = ShardFunctionCli::HdbSlotV1)]
    pub function: ShardFunctionCli,

    /// Policy when a write to a sharded table omits the shard key.
    #[arg(long, value_enum, default_value_t = KeylessWriteCli::Refuse)]
    pub keyless_write: KeylessWriteCli,

    /// Enable durable two-phase commit for cross-shard / split writes.
    #[arg(long)]
    pub two_phase_commit: bool,

    /// Directory for 2PC WAL journal segments.
    #[arg(long)]
    pub journal_dir: Option<PathBuf>,

    /// Proxy PostgreSQL listen address written when creating a fresh config.
    #[arg(long, default_value = "0.0.0.0:5432")]
    pub listen: String,

    /// Proxy admin HTTP listen address written when creating a fresh config.
    #[arg(long, default_value = "127.0.0.1:9090")]
    pub admin_listen: String,

    /// Output TOML config path.
    #[arg(short = 'o', long, default_value = "proxy.toml")]
    pub out: PathBuf,

    /// Update an existing `proxy.toml` in-place while preserving unrelated sections.
    #[arg(long, conflicts_with = "force")]
    pub in_place: bool,

    /// Overwrite an existing output file from scratch.
    #[arg(long, conflicts_with = "in_place")]
    pub force: bool,

    /// Print the generated TOML/JSON without writing to disk.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Args, Debug, Clone)]
pub struct WizardArgs {
    /// Output TOML config path.
    #[arg(short = 'o', long, default_value = "proxy.toml")]
    pub out: PathBuf,

    /// Overwrite an existing config file.
    #[arg(long)]
    pub force: bool,

    /// Print the generated config without writing to disk.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Args, Debug, Clone)]
pub struct DiscoverArgs {
    /// PostgreSQL connection URL (`postgres://[user[:pass]@]host[:port]/db`).
    #[arg(long)]
    pub from_db: String,

    /// Schemas to introspect (default: `public`).
    #[arg(long, value_delimiter = ',')]
    pub schema: Vec<String>,

    /// Preferred shard-key column name if present on tables.
    #[arg(long)]
    pub shard_key: Option<String>,

    /// Estimated row threshold at or below which standalone lookup tables default to `reference`.
    #[arg(long, default_value_t = 1000)]
    pub reference_max_rows: i64,

    /// Default shard function used in the emitted `[sharding]` snippet.
    #[arg(long = "function", value_enum, default_value_t = ShardFunctionCli::HdbSlotV1)]
    pub function: ShardFunctionCli,
}

#[derive(Args, Debug, Clone)]
pub struct AddShardArgs {
    /// Path to `proxy.toml`.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// Primary backend `host[:port]` for this shard.
    pub primary: String,

    /// Explicit shard ID (defaults to next `sN`).
    #[arg(long)]
    pub id: Option<String>,

    /// Replica `host[:port]` (repeatable).
    #[arg(long = "replica")]
    pub replicas: Vec<String>,

    /// Explicit slot range `START..END` or `START..=END` (repeatable). Default empty.
    #[arg(long = "slots", conflicts_with = "rebalance_bootstrap")]
    pub slots: Vec<String>,

    /// Re-partition `0..=16383` evenly across all shards (initial empty-cluster bootstrap only; never moves live data).
    #[arg(long)]
    pub rebalance_bootstrap: bool,

    /// Also push updated shard map to live proxy(s) via `POST /api/sharding/map`.
    #[arg(long)]
    pub push: bool,
}

#[derive(Args, Debug, Clone)]
pub struct RemoveShardArgs {
    /// Path to `proxy.toml`.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// Shard ID to remove.
    pub id: String,

    /// Allow removing a shard that still owns slot ranges or list/range/schema/tenant routes.
    #[arg(long)]
    pub force_clear_slots: bool,

    /// Also push updated shard map to live proxy(s) via `POST /api/sharding/map`.
    #[arg(long)]
    pub push: bool,
}

#[derive(Args, Debug, Clone)]
pub struct AddTableArgs {
    /// Path to `proxy.toml`.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// Table spec (`tbl:col[:family]`, `tbl:c1:f1+c2:f2`, `tbl:col@coloc`, `tbl:reference`, `tbl:local`, or `tbl`).
    pub spec: String,

    /// Explicit table shard class override.
    #[arg(long, value_enum)]
    pub class: Option<TableClassCli>,

    /// Per-table shard function override.
    #[arg(long = "function", value_enum)]
    pub function: Option<ShardFunctionCli>,

    /// Explicit colocation group override.
    #[arg(long)]
    pub colocation: Option<String>,

    /// Per-table keyless-write policy override.
    #[arg(long, value_enum)]
    pub keyless_write: Option<KeylessWriteCli>,

    /// Optional data-residency column name.
    #[arg(long)]
    pub residency_column: Option<String>,

    /// Replace existing table rule with the same normalized name instead of failing.
    #[arg(long)]
    pub replace: bool,

    /// Also push updated tables to live proxy(s) via `POST /api/sharding/map`.
    #[arg(long)]
    pub push: bool,
}

#[derive(Args, Debug, Clone)]
pub struct RemoveTableArgs {
    /// Path to `proxy.toml`.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// Table name to remove.
    pub name: String,

    /// Also push updated tables to live proxy(s) via `POST /api/sharding/map`.
    #[arg(long)]
    pub push: bool,
}

#[derive(Args, Debug, Clone)]
pub struct ExplainArgs {
    /// Path to `proxy.toml`.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// SQL statement to route and explain offline.
    #[arg(long, conflicts_with = "table")]
    pub sql: Option<String>,

    /// Bound parameter value for `$1..$N` (repeatable, used with `--sql`; `"NULL"` for SQL NULL).
    #[arg(long = "bind")]
    pub binds: Vec<String>,

    /// Configured table name for direct key hashing/lookup.
    #[arg(long, requires = "keys", conflicts_with = "sql")]
    pub table: Option<String>,

    /// Shard key column value (repeatable for composite keys; `"NULL"` for SQL NULL).
    #[arg(long = "key")]
    pub keys: Vec<String>,

    /// Optional session tenant identifier for `function = "tenant"`.
    #[arg(long)]
    pub tenant: Option<String>,

    /// Optional session `SET helios.shard = ...` override (`<id>` or `all`).
    #[arg(long)]
    pub shard_override: Option<String>,
}

#[derive(Args, Debug, Clone)]
pub struct WhatIfArgs {
    /// Path to `proxy.toml`.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// Path to SQL file (one statement per line or `;`-delimited).
    #[arg(long)]
    pub queries: PathBuf,

    /// Evaluate via `POST /api/sharding/what_if` on the live proxy instead of locally.
    #[arg(long)]
    pub live: bool,
}

#[derive(Args, Debug, Clone)]
pub struct AdvisorArgs {
    /// Merge high-confidence advisor candidate keys and colocation groups into `proxy.toml`.
    #[arg(long, requires = "config")]
    pub apply: bool,

    /// Path to `proxy.toml` when `--apply` is used.
    #[arg(short = 'c', long)]
    pub config: Option<PathBuf>,

    /// Minimum `single_shard_ratio` (`0.0..=1.0`) required to adopt a candidate column.
    #[arg(long, default_value_t = 0.8)]
    pub min_ratio: f64,

    /// Minimum observed query hits before adopting a candidate column.
    #[arg(long, default_value_t = 1)]
    pub min_hits: u64,

    /// Show recommended config updates without writing `proxy.toml`.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Args, Debug, Clone)]
pub struct ApplyArgs {
    /// Path to validated `proxy.toml` whose `[sharding]` map will be pushed live.
    #[arg(short = 'c', long)]
    pub config: PathBuf,
}

#[derive(Args, Debug, Clone)]
pub struct AuditUnlistedArgs {
    /// Path to `proxy.toml` describing `[sharding]` shards and listed tables.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// Explicit home shard ID (defaults to the lowest-ID shard when omitted).
    #[arg(long)]
    pub home_shard: Option<String>,

    /// PostgreSQL user used to connect to shard primaries (defaults to `[health]`/`[topology]` user or `postgres`).
    #[arg(long)]
    pub user: Option<String>,

    /// PostgreSQL password (falls back to `PGPASSWORD` or `[health]`/`[topology]` password).
    #[arg(long)]
    pub password: Option<String>,

    /// PostgreSQL database name (defaults to `[health]`/`[topology]` database or `postgres`).
    #[arg(long)]
    pub database: Option<String>,

    /// Comma-separated schemas to audit for unlisted tables and sequences.
    #[arg(long, default_value = "public")]
    pub schemas: String,

    /// Outbound TLS policy when connecting to shard primaries (`disable`, `prefer`, `require`).
    #[arg(long, default_value = "prefer")]
    pub tls_mode: String,

    /// Use `pg_class.reltuples` estimates instead of exact `SELECT count(*)` scans.
    #[arg(long)]
    pub fast_estimates: bool,
}

/// Non-home shard holding rows for an unlisted table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NonHomeShardRows {
    pub shard_id: String,
    pub primary: String,
    pub rows: i64,
}

/// Unlisted table found with rows spread onto one or more non-home shards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpreadUnlistedTable {
    pub schema: String,
    pub table: String,
    pub home_rows: i64,
    pub non_home_shards: Vec<NonHomeShardRows>,
    pub total_non_home_rows: i64,
}

/// Sequence already advanced on a non-home shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpreadUnlistedSequence {
    pub schema: String,
    pub sequence: String,
    pub shard_id: String,
    pub primary: String,
    pub last_value: i64,
}

/// Report produced by `heliosdb-proxy shard audit-unlisted`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditUnlistedReport {
    pub status: String,
    pub home_shard: String,
    pub shards_inspected: Vec<String>,
    pub spread_tables: Vec<SpreadUnlistedTable>,
    pub clean_unlisted_tables: Vec<String>,
    pub spread_sequences: Vec<SpreadUnlistedSequence>,
}

/// Arguments for `heliosdb-proxy shard migrate-hash` (`audit-hash`).
#[derive(Args, Debug, Clone)]
pub struct MigrateHashArgs {
    /// Path to `proxy.toml`.
    #[arg(short = 'c', long)]
    pub config: PathBuf,

    /// Optional table name filter (matches configured `[[sharding.tables]]` name).
    #[arg(long)]
    pub table: Option<String>,

    /// Offline key value to audit (repeatable).
    #[arg(long = "key")]
    pub keys: Vec<String>,

    /// Optional file containing one offline key value per line (blank lines skipped).
    #[arg(long = "keys-file")]
    pub keys_file: Option<PathBuf>,

    /// Connect to every configured shard primary and scan `text` / `auto` sharded tables.
    #[arg(long)]
    pub live: bool,

    /// Optional path to write deterministic per-shard move & verification SQL for affected keys.
    #[arg(long = "emit-sql")]
    pub emit_sql: Option<PathBuf>,

    /// Override database user for `--live` (defaults to `[health] user` / `[topology] user`).
    #[arg(long)]
    pub user: Option<String>,

    /// Override database password for `--live` (defaults to `PGPASSWORD` or config).
    #[arg(long)]
    pub password: Option<String>,

    /// Override database name for `--live` (defaults to `[health] database` / `[topology] database`).
    #[arg(long)]
    pub database: Option<String>,

    /// TLS mode for `--live` (`disable`, `prefer`, `require`).
    #[arg(long, default_value = "prefer")]
    pub tls_mode: String,
}

/// Per-key migration comparison between `legacy_v1` and `strict_v2`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HashMigrationEntry {
    pub table: String,
    pub column: String,
    pub key: String,
    pub legacy_slot: u16,
    pub legacy_shard: Option<String>,
    pub strict_slot: u16,
    pub strict_shard: Option<String>,
    pub slot_changed: bool,
    pub moved: bool,
}

/// Report emitted by `heliosdb-proxy shard migrate-hash`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HashMigrationReport {
    pub status: String,
    pub configured_hash_mode: String,
    pub tables_checked: Vec<String>,
    pub keys_checked: usize,
    pub slots_changed: usize,
    pub rows_to_move: usize,
    pub entries: Vec<HashMigrationEntry>,
    pub emitted_sql_path: Option<String>,
}

#[derive(Args, Debug, Clone)]
pub struct HandoverArgs {
    #[command(subcommand)]
    pub op: HandoverOp,
}

#[derive(Subcommand, Debug, Clone)]
pub enum HandoverOp {
    /// Transition a slot range `Idle -> Preparing` before starting the write hold (`S4`).
    Prepare {
        /// Source shard ID currently owning the slot range.
        #[arg(long)]
        from: String,
        /// Optional planned destination shard ID.
        #[arg(long)]
        to: Option<String>,
        /// Inclusive slot range `START..END` (or `START..=END`).
        #[arg(long)]
        slots: String,
        /// Optional diagnostic reason recorded in durable handover state.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Pause writes on a migrating slot range (`Preparing -> Holding`, or `Idle -> Preparing -> Holding`).
    Begin {
        /// Source shard ID currently owning the slot range.
        #[arg(long)]
        shard: String,
        /// Inclusive slot range `START..END` (or `START..=END`).
        #[arg(long)]
        slots: String,
    },
    /// Transition a held slot range `Holding -> Cutover` while the backend switches ownership.
    Cutover {
        /// Destination shard ID taking ownership.
        #[arg(long)]
        to: String,
        /// Inclusive slot range `START..END` (or `START..=END`).
        #[arg(long)]
        slots: String,
        /// Optional expected monotonic handover generation for optimistic locking.
        #[arg(long)]
        generation: Option<u64>,
    },
    /// Confirm `Cutover -> Finalized` with explicit map-version/epoch confirmation and release held writes to the new owner.
    Confirm {
        /// Source shard ID (optional; used with `-c/--config` when syncing local `proxy.toml`).
        #[arg(long)]
        from: Option<String>,
        /// Destination shard ID taking ownership.
        #[arg(long)]
        to: String,
        /// Inclusive slot range `START..END` (or `START..=END`).
        #[arg(long)]
        slots: String,
        /// Optional expected monotonic handover generation for optimistic locking.
        #[arg(long)]
        generation: Option<u64>,
        /// Optional confirmed `shard_map_version` reported by the database cluster.
        #[arg(long)]
        map_version: Option<u64>,
        /// Optional confirmed shard `authority_epoch` reported by the database cluster.
        #[arg(long)]
        authority_epoch: Option<u64>,
        /// Optional `proxy.toml` to keep local `slot_ranges` and `authority_epoch` in sync.
        #[arg(short = 'c', long)]
        config: Option<PathBuf>,
    },
    /// Explicitly abort an in-flight handover (`Preparing|Holding|Cutover -> Aborted`) and release held writes to the old owner.
    Abort {
        /// Inclusive slot range `START..END` (or `START..=END`).
        #[arg(long)]
        slots: String,
        /// Optional expected monotonic handover generation for optimistic locking.
        #[arg(long)]
        generation: Option<u64>,
        /// Optional diagnostic abort reason recorded in durable handover state.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Inspect live handover state across admin endpoints (`GET /api/sharding/status`).
    Status,
    /// Cut traffic over to the destination shard after the database completes migration (`S4`).
    Complete {
        /// Source shard ID that previously owned the slot range.
        #[arg(long)]
        from: String,
        /// Destination shard ID taking ownership.
        #[arg(long)]
        to: String,
        /// Inclusive slot range `START..END` (or `START..=END`).
        #[arg(long)]
        slots: String,
        /// Optional `proxy.toml` to keep local `slot_ranges` and `authority_epoch` in sync.
        #[arg(short = 'c', long)]
        config: Option<PathBuf>,
    },
}

// =============================================================================
// Parsers, Slot Partitioning, and PG URL Handling
// =============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedPgUrl {
    host: String,
    port: u16,
    user: String,
    password: Option<String>,
    database: Option<String>,
    tls_mode: TlsMode,
}

fn percent_decode(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(format!("incomplete percent-escape in URL: {input:?}"));
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                .map_err(|_| format!("invalid UTF-8 escape in URL: {input:?}"))?;
            let val = u8::from_str_radix(hex, 16)
                .map_err(|_| format!("invalid hex escape %{hex} in URL"))?;
            out.push(val);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "decoded URL component is not valid UTF-8".to_string())
}

fn parse_pg_url(raw: &str) -> Result<ParsedPgUrl, String> {
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("postgresql://")
        .or_else(|| trimmed.strip_prefix("postgres://"))
        .ok_or_else(|| format!("expected postgres:// or postgresql:// URL, got {trimmed:?}"))?;

    let (before_q, query) = match rest.split_once('?') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    let (authority, db_raw) = match before_q.split_once('/') {
        Some((a, d)) => (a, Some(d)),
        None => (before_q, None),
    };
    let (creds_opt, host_port) = match authority.rsplit_once('@') {
        Some((c, h)) => (Some(c), h),
        None => (None, authority),
    };
    let (user, password) = if let Some(creds) = creds_opt {
        match creds.split_once(':') {
            Some((u, p)) => (
                percent_decode(u)?,
                (!p.is_empty()).then(|| percent_decode(p)).transpose()?,
            ),
            None => (percent_decode(creds)?, None),
        }
    } else {
        ("postgres".to_string(), None)
    };
    if user.is_empty() {
        return Err("PostgreSQL URL user must be non-empty".to_string());
    }

    let (host, port) = parse_host_port(host_port, 5432)?;
    let database = match db_raw {
        Some(d) if !d.is_empty() => Some(percent_decode(d)?),
        _ => None,
    };

    let mut tls_mode = TlsMode::Prefer;
    if let Some(q) = query {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k.eq_ignore_ascii_case("sslmode") {
                    tls_mode = match v.to_ascii_lowercase().as_str() {
                        "disable" => TlsMode::Disable,
                        "allow" | "prefer" => TlsMode::Prefer,
                        "require" | "verify-ca" | "verify-full" => TlsMode::Require,
                        other => return Err(format!("unsupported sslmode {other:?}")),
                    };
                }
            }
        }
    }

    Ok(ParsedPgUrl {
        host,
        port,
        user,
        password,
        database,
        tls_mode,
    })
}

fn parse_host_port(raw: &str, default_port: u16) -> Result<(String, u16), String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("host[:port] must be non-empty".to_string());
    }
    if let Some(inner) = s.strip_prefix('[') {
        let (host, rest) = inner
            .split_once(']')
            .ok_or_else(|| format!("unclosed IPv6 bracket in {s:?}"))?;
        if host.is_empty() {
            return Err(format!("empty IPv6 host in {s:?}"));
        }
        let port = if let Some(port_str) = rest.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port in {s:?}"))?
        } else if rest.is_empty() {
            default_port
        } else {
            return Err(format!("unexpected suffix in {s:?}"));
        };
        return Ok((format!("[{host}]"), port));
    }
    if let Some((host, port_str)) = s.rsplit_once(':') {
        if !host.contains(':') {
            if host.is_empty() {
                return Err(format!("empty host in {s:?}"));
            }
            let port = port_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port in {s:?}"))?;
            return Ok((host.to_string(), port));
        }
    }
    Ok((s.to_string(), default_port))
}

fn normalize_host_port(raw: &str, default_port: u16) -> Result<String, String> {
    let (h, p) = parse_host_port(raw, default_port)?;
    Ok(format!("{h}:{p}"))
}

/// Partition `0..16384` evenly across `n` shards as contiguous inclusive ranges.
pub fn partition_slots_evenly(n: usize) -> Result<Vec<(u16, u16)>, String> {
    let total = HDB_SLOT_COUNT as usize;
    if n == 0 || n > total {
        return Err(format!("shard count {n} must be between 1 and {total}"));
    }
    let base = total / n;
    let rem = total % n;
    let mut out = Vec::with_capacity(n);
    let mut cur = 0usize;
    for i in 0..n {
        let len = base + usize::from(i < rem);
        let start = cur as u16;
        let end = (cur + len - 1) as u16;
        out.push((start, end));
        cur += len;
    }
    Ok(out)
}

fn parse_slot_range(raw: &str) -> Result<(u16, u16), String> {
    let s = raw.trim();
    let (a, b) = if let Some((l, r)) = s.split_once("..=") {
        (l, r)
    } else if let Some((l, r)) = s.split_once("..") {
        (l, r)
    } else if let Some((l, r)) = s.split_once('-') {
        (l, r)
    } else {
        let single = s
            .parse::<u16>()
            .map_err(|_| format!("invalid slot {raw:?}: expected START..END"))?;
        if single as u64 >= HDB_SLOT_COUNT {
            return Err(format!("slot {single} out of range 0..=16383"));
        }
        return Ok((single, single));
    };
    let start: u16 = a
        .trim()
        .parse()
        .map_err(|_| format!("invalid start slot in {raw:?}"))?;
    let end: u16 = b
        .trim()
        .parse()
        .map_err(|_| format!("invalid end slot in {raw:?}"))?;
    if start > end || (end as u64) >= HDB_SLOT_COUNT {
        return Err(format!(
            "invalid slot range ({start}, {end}) outside 0..=16383"
        ));
    }
    Ok((start, end))
}

fn parse_node_spec(raw: &str, idx: usize) -> Result<ShardGroupConfig, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty node spec".to_string());
    }
    let (id, addrs_part) = if let Some((id_raw, rest)) = trimmed.split_once('=') {
        let id = id_raw.trim();
        if id.is_empty() {
            return Err(format!("empty shard id in node spec {raw:?}"));
        }
        (id.to_string(), rest.trim())
    } else {
        (format!("s{idx}"), trimmed)
    };

    let mut parts = addrs_part
        .split('+')
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let primary_raw = parts
        .next()
        .ok_or_else(|| format!("missing primary address in node spec {raw:?}"))?;
    let primary = normalize_host_port(primary_raw, 5432)?;
    let replicas = parts
        .map(|r| normalize_host_port(r, 5432))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ShardGroupConfig {
        id,
        primary,
        replicas,
        ..Default::default()
    })
}

fn parse_key_family(raw: &str) -> Result<KeyFamily, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(KeyFamily::Auto),
        "null" => Ok(KeyFamily::Null),
        "bool" | "boolean" => Ok(KeyFamily::Boolean),
        "int" | "int2" | "int4" | "int8" | "bigint" | "smallint" | "integer" | "serial"
        | "bigserial" => Ok(KeyFamily::Integer),
        "float" | "float4" | "float8" | "real" | "double" => Ok(KeyFamily::Float),
        "numeric" | "decimal" => Ok(KeyFamily::Numeric),
        "text" | "varchar" | "char" | "string" | "str" => Ok(KeyFamily::Text),
        "bytes" | "bytea" | "blob" => Ok(KeyFamily::Bytes),
        "date" => Ok(KeyFamily::Date),
        "timestamp" | "timestamptz" | "datetime" => Ok(KeyFamily::Timestamp),
        "time" | "timetz" => Ok(KeyFamily::Time),
        "uuid" => Ok(KeyFamily::Uuid),
        other => Err(format!(
            "unknown key family {other:?}; expected auto|integer|text|uuid|boolean|float|numeric|bytes|date|timestamp|time"
        )),
    }
}

fn infer_key_family_from_col(col: &str) -> KeyFamily {
    let lower = col.trim().to_ascii_lowercase();
    if lower == "uuid" || lower == "guid" || lower.ends_with("_uuid") || lower.ends_with("_guid") {
        KeyFamily::Uuid
    } else if lower == "id" || lower.ends_with("_id") {
        KeyFamily::Integer
    } else if lower.ends_with("_at") || lower.ends_with("_ts") || lower.starts_with("timestamp") {
        KeyFamily::Timestamp
    } else if lower == "date" || lower.ends_with("_date") {
        KeyFamily::Date
    } else if lower.starts_with("is_") || lower.starts_with("has_") {
        KeyFamily::Boolean
    } else {
        KeyFamily::Text
    }
}

/// Parse table shorthand: `tbl:col`, `tbl:col:family`, `tbl:c1:f1+c2:f2`,
/// `tbl:col@coloc_group`, `tbl:reference`, `tbl:local`.
fn parse_table_spec(raw: &str) -> Result<ShardedTableConfig, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("table spec must be non-empty".to_string());
    }
    let (body, coloc) = match trimmed.rsplit_once('@') {
        Some((left, grp)) => {
            let g = grp.trim();
            if g.is_empty() {
                return Err(format!("empty colocation group after '@' in {raw:?}"));
            }
            (left.trim(), Some(g.to_string()))
        }
        None => (trimmed, None),
    };

    let (name_raw, rest) = body.split_once(':').ok_or_else(|| {
        format!("table spec {raw:?} requires `:` (e.g. orders:tenant_id or currencies:reference)")
    })?;
    let name = name_raw.trim();
    if name.is_empty() {
        return Err(format!("missing table name in {raw:?}"));
    }
    let spec = rest.trim();
    if spec.eq_ignore_ascii_case("reference") || spec.eq_ignore_ascii_case("ref") {
        return Ok(ShardedTableConfig {
            name: name.to_string(),
            class: TableShardClass::Reference,
            colocation_group: coloc,
            ..Default::default()
        });
    }
    if spec.eq_ignore_ascii_case("local") {
        return Ok(ShardedTableConfig {
            name: name.to_string(),
            class: TableShardClass::Local,
            colocation_group: coloc,
            ..Default::default()
        });
    }

    let mut key_columns = Vec::new();
    for part in spec.split('+').map(str::trim).filter(|s| !s.is_empty()) {
        let (col, fam) = match part.split_once(':') {
            Some((c, f)) => (c.trim(), parse_key_family(f)?),
            None => (part, infer_key_family_from_col(part)),
        };
        if col.is_empty() {
            return Err(format!("empty shard key column in {raw:?}"));
        }
        key_columns.push(ShardKeyColumn {
            name: col.to_string(),
            family: fam,
        });
    }
    if key_columns.is_empty() {
        return Err(format!("no shard key columns parsed in {raw:?}"));
    }

    Ok(ShardedTableConfig {
        name: name.to_string(),
        class: TableShardClass::Sharded,
        key_columns,
        colocation_group: coloc,
        ..Default::default()
    })
}

fn pg_type_to_key_family(data_type: &str) -> KeyFamily {
    let lower = data_type.trim().to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    match base {
        "smallint" | "integer" | "bigint" | "int2" | "int4" | "int8" | "smallserial" | "serial"
        | "bigserial" => KeyFamily::Integer,
        "uuid" => KeyFamily::Uuid,
        "boolean" | "bool" => KeyFamily::Boolean,
        "real" | "double precision" | "float4" | "float8" => KeyFamily::Float,
        "numeric" | "decimal" => KeyFamily::Numeric,
        "bytea" => KeyFamily::Bytes,
        "date" => KeyFamily::Date,
        t if t.starts_with("timestamp") => KeyFamily::Timestamp,
        t if t.starts_with("time") => KeyFamily::Time,
        _ => KeyFamily::Text,
    }
}

// =============================================================================
// PostgreSQL `pg_catalog` Schema Discovery & Heuristic Classification
// =============================================================================

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredColumn {
    pub name: String,
    pub pg_type: String,
    pub family: KeyFamily,
    pub is_pk: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredFk {
    pub column: String,
    pub target_schema: String,
    pub target_table: String,
    pub target_column: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredTable {
    pub schema: String,
    pub name: String,
    pub qualified_name: String,
    pub est_rows: i64,
    pub columns: Vec<DiscoveredColumn>,
    pub foreign_keys: Vec<DiscoveredFk>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableClassificationReason {
    pub table: String,
    pub class: TableShardClass,
    pub key_columns: Vec<ShardKeyColumn>,
    pub colocation_group: Option<String>,
    pub est_rows: i64,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveryReport {
    pub schemas: Vec<String>,
    pub table_count: usize,
    pub sharded_count: usize,
    pub reference_count: usize,
    pub local_count: usize,
    pub reasons: Vec<TableClassificationReason>,
    pub tables: Vec<ShardedTableConfig>,
}

/// Deterministic, pure schema classifier mapping discovered PG tables/PKs/FKs
/// into `ShardedTableConfig` entries with colocation inheritance.
pub fn classify_discovered_schema(
    discovered: &[DiscoveredTable],
    preferred_shard_key: Option<&str>,
    reference_max_rows: i64,
) -> (Vec<ShardedTableConfig>, Vec<TableClassificationReason>) {
    let pref = preferred_shard_key
        .map(normalize_ident)
        .filter(|s| !s.is_empty());

    let mut by_qname: HashMap<String, &DiscoveredTable> = HashMap::new();
    let mut by_short: HashMap<String, Vec<String>> = HashMap::new();
    for t in discovered {
        by_qname.insert(t.qualified_name.to_ascii_lowercase(), t);
        by_short
            .entry(t.name.to_ascii_lowercase())
            .or_default()
            .push(t.qualified_name.to_ascii_lowercase());
    }

    let use_qualified = by_short.values().any(|v| v.len() > 1);
    let config_name = |t: &DiscoveredTable| -> String {
        if use_qualified || t.schema != "public" {
            t.qualified_name.clone()
        } else {
            t.name.clone()
        }
    };

    // Pass 1: find direct root shard keys (`--shard-key` or common tenant columns).
    #[derive(Clone)]
    struct Decision {
        class: TableShardClass,
        key_cols: Vec<ShardKeyColumn>,
        coloc: Option<String>,
        reason: String,
    }

    let mut decisions: HashMap<String, Decision> = HashMap::new();

    for t in discovered {
        let qk = t.qualified_name.to_ascii_lowercase();
        if let Some(ref pcol) = pref {
            if let Some(col) = t.columns.iter().find(|c| c.name.eq_ignore_ascii_case(pcol)) {
                decisions.insert(
                    qk,
                    Decision {
                        class: TableShardClass::Sharded,
                        key_cols: vec![ShardKeyColumn {
                            name: col.name.clone(),
                            family: col.family,
                        }],
                        coloc: Some(format!("{}_g", normalize_ident(&t.name))),
                        reason: format!("matched explicit --shard-key `{}`", col.name),
                    },
                );
                continue;
            }
        }
        if let Some(col) = TENANT_CANDIDATE_COLUMNS
            .iter()
            .find_map(|cand| t.columns.iter().find(|c| c.name.eq_ignore_ascii_case(cand)))
        {
            decisions.insert(
                qk,
                Decision {
                    class: TableShardClass::Sharded,
                    key_cols: vec![ShardKeyColumn {
                        name: col.name.clone(),
                        family: col.family,
                    }],
                    coloc: Some("tenant_g".to_string()),
                    reason: format!("detected tenant/owner column `{}`", col.name),
                },
            );
        }
    }

    // Pass 2: assign PKs or classify small lookup tables so FK children can link to parents.
    let mut fk_inbound: HashSet<String> = HashSet::new();
    for t in discovered {
        for fk in &t.foreign_keys {
            fk_inbound
                .insert(format!("{}.{}", fk.target_schema, fk.target_table).to_ascii_lowercase());
        }
    }

    for t in discovered {
        let qk = t.qualified_name.to_ascii_lowercase();
        if decisions.contains_key(&qk) {
            continue;
        }
        let pk_cols: Vec<&DiscoveredColumn> = t.columns.iter().filter(|c| c.is_pk).collect();
        let has_fk = !t.foreign_keys.is_empty();
        // Lookup heuristic: small table referenced by FKs (or tiny standalone table without FK parent).
        if t.est_rows >= 0 && t.est_rows <= reference_max_rows && !has_fk {
            decisions.insert(
                qk,
                Decision {
                    class: TableShardClass::Reference,
                    key_cols: Vec::new(),
                    coloc: None,
                    reason: if fk_inbound.contains(&t.qualified_name.to_ascii_lowercase()) {
                        format!(
                            "small lookup table (est_rows={}) referenced by FKs",
                            t.est_rows
                        )
                    } else {
                        format!(
                            "small table (est_rows={} <= reference_max_rows={})",
                            t.est_rows, reference_max_rows
                        )
                    },
                },
            );
            continue;
        }
        if !has_fk {
            if let Some(pk0) = pk_cols.first() {
                if pk_cols.len() == 1 {
                    decisions.insert(
                        qk,
                        Decision {
                            class: TableShardClass::Sharded,
                            key_cols: vec![ShardKeyColumn {
                                name: pk0.name.clone(),
                                family: pk0.family,
                            }],
                            coloc: Some(format!("{}_g", normalize_ident(&t.name))),
                            reason: format!("single-column primary key `{}`", pk0.name),
                        },
                    );
                }
            }
        }
    }

    // Pass 3: fixed-point propagation along FKs to sharded parents (`colocation_group` inheritance).
    for _ in 0..=discovered.len() {
        let mut changed = false;
        for t in discovered {
            let qk = t.qualified_name.to_ascii_lowercase();
            if decisions.contains_key(&qk) {
                continue;
            }
            for fk in &t.foreign_keys {
                let target_qk =
                    format!("{}.{}", fk.target_schema, fk.target_table).to_ascii_lowercase();
                if let Some(parent_dec) = decisions.get(&target_qk).cloned() {
                    if parent_dec.class == TableShardClass::Sharded {
                        let parent_pk_matches = by_qname.get(&target_qk).is_some_and(|p| {
                            p.columns.iter().any(|c| {
                                c.name.eq_ignore_ascii_case(&fk.target_column)
                                    && parent_dec
                                        .key_cols
                                        .first()
                                        .is_some_and(|kc| kc.name.eq_ignore_ascii_case(&c.name))
                            })
                        });
                        if parent_pk_matches || parent_dec.key_cols.len() == 1 {
                            let fam = t
                                .columns
                                .iter()
                                .find(|c| c.name.eq_ignore_ascii_case(&fk.column))
                                .map(|c| c.family)
                                .unwrap_or(KeyFamily::Integer);
                            decisions.insert(
                                qk.clone(),
                                Decision {
                                    class: TableShardClass::Sharded,
                                    key_cols: vec![ShardKeyColumn {
                                        name: fk.column.clone(),
                                        family: fam,
                                    }],
                                    coloc: parent_dec.coloc.clone(),
                                    reason: format!(
                                        "FK `{}` -> `{}.{}` (colocated)",
                                        fk.column, fk.target_table, fk.target_column
                                    ),
                                },
                            );
                            changed = true;
                            break;
                        }
                    }
                }
            }
        }
        if !changed {
            break;
        }
    }

    // Pass 4: remaining tables (composite PK fallback, tiny lookup -> reference, keyless -> local).
    let mut configs = Vec::with_capacity(discovered.len());
    let mut reasons = Vec::with_capacity(discovered.len());

    for t in discovered {
        let qk = t.qualified_name.to_ascii_lowercase();
        let dec = decisions.remove(&qk).unwrap_or_else(|| {
            let pk_cols: Vec<&DiscoveredColumn> = t.columns.iter().filter(|c| c.is_pk).collect();
            if let Some(pk0) = pk_cols.first() {
                Decision {
                    class: TableShardClass::Sharded,
                    key_cols: vec![ShardKeyColumn {
                        name: pk0.name.clone(),
                        family: pk0.family,
                    }],
                    coloc: Some(format!("{}_g", normalize_ident(&t.name))),
                    reason: format!("leading primary key column `{}`", pk0.name),
                }
            } else if t.est_rows >= 0 && t.est_rows <= reference_max_rows {
                Decision {
                    class: TableShardClass::Reference,
                    key_cols: Vec::new(),
                    coloc: None,
                    reason: format!(
                        "small keyless table (est_rows={} <= {}) -> reference",
                        t.est_rows, reference_max_rows
                    ),
                }
            } else {
                Decision {
                    class: TableShardClass::Local,
                    key_cols: Vec::new(),
                    coloc: None,
                    reason: "no primary/FK/tenant key detected -> local".to_string(),
                }
            }
        });

        let name = config_name(t);
        configs.push(ShardedTableConfig {
            name: name.clone(),
            class: dec.class,
            key_columns: dec.key_cols.clone(),
            colocation_group: dec.coloc.clone(),
            ..Default::default()
        });
        reasons.push(TableClassificationReason {
            table: name,
            class: dec.class,
            key_columns: dec.key_cols,
            colocation_group: dec.coloc,
            est_rows: t.est_rows,
            reason: dec.reason,
        });
    }

    (configs, reasons)
}

fn quote_sql_string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

async fn introspect_postgres_schema(
    pg_url: &str,
    schemas: &[String],
) -> Result<(Vec<String>, Vec<DiscoveredTable>), String> {
    let parsed = parse_pg_url(pg_url)?;
    let eff_schemas: Vec<String> = if schemas.is_empty() {
        vec!["public".to_string()]
    } else {
        schemas
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    };
    if eff_schemas.is_empty() {
        return Err("schema list must be non-empty".to_string());
    }
    let schema_list_sql = eff_schemas
        .iter()
        .map(|s| quote_sql_string_literal(s))
        .collect::<Vec<_>>()
        .join(", ");

    let cfg = BackendConfig {
        host: parsed.host.trim_matches(['[', ']']).to_string(),
        port: parsed.port,
        user: parsed.user,
        password: parsed.password,
        database: parsed.database,
        application_name: Some("heliosdb-proxy-shard-discover".to_string()),
        tls_mode: parsed.tls_mode,
        connect_timeout: Duration::from_secs(10),
        query_timeout: Duration::from_secs(15),
        tls_config: default_client_config(),
    };
    let mut client = BackendClient::connect(&cfg)
        .await
        .map_err(|e| format!("failed to connect to {pg_url}: {e}"))?;

    let tables_sql = format!(
        "SELECT n.nspname::text, c.relname::text, COALESCE(c.reltuples::bigint, 0)::text \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition \
         AND n.nspname IN ({schema_list_sql}) \
         ORDER BY n.nspname, c.relname"
    );
    let tables_res = client
        .simple_query(&tables_sql)
        .await
        .map_err(|e| format!("failed to list tables: {e}"))?;

    let mut tables = Vec::with_capacity(tables_res.rows.len());
    let mut index_by_qname = HashMap::new();
    for row in &tables_res.rows {
        let schema = row
            .first()
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let name = row
            .get(1)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let est_rows = row
            .get(2)
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        if schema.is_empty() || name.is_empty() {
            continue;
        }
        let qualified_name = format!("{schema}.{name}");
        index_by_qname.insert(qualified_name.to_ascii_lowercase(), tables.len());
        tables.push(DiscoveredTable {
            schema,
            name,
            qualified_name,
            est_rows,
            columns: Vec::new(),
            foreign_keys: Vec::new(),
        });
    }

    if tables.is_empty() {
        return Ok((eff_schemas, tables));
    }

    let cols_sql = format!(
        "SELECT n.nspname::text, c.relname::text, a.attname::text, \
                pg_catalog.format_type(a.atttypid, a.atttypmod)::text, \
                CASE WHEN i.indisprimary AND a.attnum = ANY(i.indkey) THEN 't' ELSE 'f' END \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
         LEFT JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary \
         WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition \
           AND a.attnum > 0 AND NOT a.attisdropped \
           AND n.nspname IN ({schema_list_sql}) \
         ORDER BY n.nspname, c.relname, a.attnum"
    );
    let cols_res = client
        .simple_query(&cols_sql)
        .await
        .map_err(|e| format!("failed to list columns: {e}"))?;
    for row in &cols_res.rows {
        let schema = row.first().and_then(|v| v.as_str()).unwrap_or("");
        let tbl = row.get(1).and_then(|v| v.as_str()).unwrap_or("");
        let col = row.get(2).and_then(|v| v.as_str()).unwrap_or("");
        let pg_type = row.get(3).and_then(|v| v.as_str()).unwrap_or("text");
        let is_pk = matches!(row.get(4).and_then(|v| v.as_str()), Some("t" | "true"));
        let qk = format!("{schema}.{tbl}").to_ascii_lowercase();
        if let Some(&idx) = index_by_qname.get(&qk) {
            tables[idx].columns.push(DiscoveredColumn {
                name: col.to_string(),
                pg_type: pg_type.to_string(),
                family: pg_type_to_key_family(pg_type),
                is_pk,
            });
        }
    }

    let fk_sql = format!(
        "SELECT ns_child.nspname::text, c_child.relname::text, a_child.attname::text, \
                ns_parent.nspname::text, c_parent.relname::text, a_parent.attname::text \
         FROM pg_catalog.pg_constraint con \
         JOIN pg_catalog.pg_class c_child ON c_child.oid = con.conrelid \
         JOIN pg_catalog.pg_namespace ns_child ON ns_child.oid = c_child.relnamespace \
         JOIN pg_catalog.pg_class c_parent ON c_parent.oid = con.confrelid \
         JOIN pg_catalog.pg_namespace ns_parent ON ns_parent.oid = c_parent.relnamespace \
         JOIN pg_catalog.pg_attribute a_child ON a_child.attrelid = con.conrelid AND a_child.attnum = con.conkey[1] \
         JOIN pg_catalog.pg_attribute a_parent ON a_parent.attrelid = con.confrelid AND a_parent.attnum = con.confkey[1] \
         WHERE con.contype = 'f' AND pg_catalog.array_length(con.conkey, 1) = 1 \
           AND ns_child.nspname IN ({schema_list_sql}) \
         ORDER BY ns_child.nspname, c_child.relname, a_child.attname"
    );
    let fk_res = client
        .simple_query(&fk_sql)
        .await
        .map_err(|e| format!("failed to list foreign keys: {e}"))?;
    for row in &fk_res.rows {
        let schema = row.first().and_then(|v| v.as_str()).unwrap_or("");
        let tbl = row.get(1).and_then(|v| v.as_str()).unwrap_or("");
        let col = row.get(2).and_then(|v| v.as_str()).unwrap_or("");
        let t_schema = row.get(3).and_then(|v| v.as_str()).unwrap_or("");
        let t_tbl = row.get(4).and_then(|v| v.as_str()).unwrap_or("");
        let t_col = row.get(5).and_then(|v| v.as_str()).unwrap_or("");
        let qk = format!("{schema}.{tbl}").to_ascii_lowercase();
        if let Some(&idx) = index_by_qname.get(&qk) {
            tables[idx].foreign_keys.push(DiscoveredFk {
                column: col.to_string(),
                target_schema: t_schema.to_string(),
                target_table: t_tbl.to_string(),
                target_column: t_col.to_string(),
            });
        }
    }

    Ok((eff_schemas, tables))
}

// =============================================================================
// TOML Config Manipulation + Validation + Atomic Rename
// =============================================================================

fn load_toml_table(path: &Path) -> Result<toml::Table, String> {
    let raw = fs::read_to_string(path)
        .map_err(|e| format!("failed to read config {}: {e}", path.display()))?;
    toml::from_str::<toml::Table>(&raw)
        .map_err(|e| format!("failed to parse TOML in {}: {e}", path.display()))
}

fn sharding_from_table(doc: &toml::Table) -> Result<ShardingConfig, String> {
    let Some(val) = doc.get("sharding") else {
        return Ok(ShardingConfig::default());
    };
    val.clone()
        .try_into::<ShardingConfig>()
        .map_err(|e| format!("invalid [sharding] section: {e}"))
}

fn load_validated_sharding(path: &Path) -> Result<(toml::Table, ShardingConfig), String> {
    let doc = load_toml_table(path)?;
    let sh = sharding_from_table(&doc)?;
    Ok((doc, sh))
}

fn sync_nodes_into_doc(doc: &mut toml::Table, shards: &[ShardGroupConfig]) -> Result<(), String> {
    let entry = doc
        .entry("nodes".to_string())
        .or_insert_with(|| toml::Value::Array(Vec::new()));
    let arr = entry
        .as_array_mut()
        .ok_or_else(|| "top-level `nodes` must be an array of tables".to_string())?;

    let mut existing = HashSet::new();
    for item in arr.iter() {
        if let Some(tbl) = item.as_table() {
            if let Some(h) = tbl.get("host").and_then(|v| v.as_str()) {
                let p = tbl
                    .get("port")
                    .and_then(|v| v.as_integer())
                    .unwrap_or(5432)
                    .clamp(1, u16::MAX as i64) as u16;
                existing.insert(format!("{h}:{p}"));
            }
        }
    }

    for (idx, shard) in shards.iter().enumerate() {
        let mut push_node = |addr: &str, role: &str, suffix: Option<usize>| -> Result<(), String> {
            let (host, port) = parse_host_port(addr, 5432)?;
            let clean_host = host.trim_matches(['[', ']']).to_string();
            let norm = format!("{clean_host}:{port}");
            if !existing.insert(norm) {
                return Ok(());
            }
            let mut tbl = toml::Table::new();
            let name = match suffix {
                Some(ri) => format!("{}-replica-{}", shard.id, ri + 1),
                None if !shard.id.is_empty() => shard.id.clone(),
                None => format!("node-{idx}"),
            };
            tbl.insert("name".to_string(), toml::Value::String(name));
            tbl.insert("host".to_string(), toml::Value::String(clean_host));
            tbl.insert("port".to_string(), toml::Value::Integer(port as i64));
            tbl.insert("role".to_string(), toml::Value::String(role.to_string()));
            arr.push(toml::Value::Table(tbl));
            Ok(())
        };

        push_node(&shard.primary, "primary", None)?;
        for (ri, rep) in shard.replicas.iter().enumerate() {
            push_node(rep, "standby", Some(ri))?;
        }
    }

    Ok(())
}

fn write_sharding_into_doc(doc: &mut toml::Table, sh: &ShardingConfig) -> Result<(), String> {
    let val = toml::Value::try_from(sh)
        .map_err(|e| format!("failed to serialize [sharding] section: {e}"))?;
    doc.insert("sharding".to_string(), val);
    Ok(())
}

fn render_validated_toml_str(
    doc: &toml::Table,
    existing_path: Option<&Path>,
) -> Result<String, String> {
    let sh = sharding_from_table(doc)?;
    if sh.enabled {
        sh.validate().map_err(|e| e.to_string())?;
    }
    let rendered =
        toml::to_string_pretty(doc).map_err(|e| format!("failed to encode TOML: {e}"))?;
    // Verify the exact serialized text passes strict ProxyConfig validation using a
    // sibling file in the output directory (zero shared `/tmp` usage).
    let parent = existing_path
        .and_then(|p| p.parent())
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    validate_toml_via_sibling(parent, &rendered, false)?;
    Ok(rendered)
}

fn sibling_temp_path(parent: &Path, target_name: &str) -> PathBuf {
    let pid = std::process::id();
    let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    parent.join(format!(".{target_name}.tmp.{pid}.{seq}"))
}

fn validate_toml_via_sibling(
    parent: &Path,
    rendered: &str,
    keep_path: bool,
) -> Result<Option<PathBuf>, String> {
    if !parent.exists() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create directory {}: {e}", parent.display()))?;
    }
    let tmp = sibling_temp_path(parent, "helios-shard-cfg");
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .map_err(|e| format!("failed to create temp config {}: {e}", tmp.display()))?;
        f.write_all(rendered.as_bytes())
            .and_then(|()| f.sync_all())
            .map_err(|e| {
                let _ = fs::remove_file(&tmp);
                format!("failed to write temp config {}: {e}", tmp.display())
            })?;
    }
    let cfg_res = ProxyConfig::from_file(&tmp.to_string_lossy());
    match cfg_res {
        Ok(cfg) => {
            if !cfg.ignored_keys.is_empty() {
                let _ = fs::remove_file(&tmp);
                return Err(format!(
                    "generated config contains unrecognized keys: {:?}",
                    cfg.ignored_keys
                ));
            }
            if keep_path {
                Ok(Some(tmp))
            } else {
                let _ = fs::remove_file(&tmp);
                Ok(None)
            }
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp);
            Err(format!("config validation failed: {e}"))
        }
    }
}

fn write_config_atomic(
    doc: &toml::Table,
    out_path: &Path,
    preserve_perms_from: Option<&Path>,
) -> Result<(), String> {
    let sh = sharding_from_table(doc)?;
    if sh.enabled {
        sh.validate().map_err(|e| e.to_string())?;
    }
    let rendered =
        toml::to_string_pretty(doc).map_err(|e| format!("failed to encode TOML: {e}"))?;
    let parent = out_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let tmp = validate_toml_via_sibling(parent, &rendered, true)?
        .ok_or_else(|| "internal error: missing validated temp file".to_string())?;

    #[cfg(unix)]
    if let Some(src) = preserve_perms_from {
        if let Ok(meta) = fs::metadata(src) {
            let _ = fs::set_permissions(&tmp, meta.permissions());
        }
    }
    let _ = preserve_perms_from;

    fs::rename(&tmp, out_path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        format!("failed to replace {}: {e}", out_path.display())
    })
}

// =============================================================================
// HTTP / Admin Helpers (Reusing `parse_endpoints` from `cluster_cli`)
// =============================================================================

fn resolve_endpoints(args: &ShardArgs) -> Result<Vec<String>, String> {
    let env_eps = std::env::var("HELIOS_CLUSTER_ENDPOINTS").ok();
    let raw = args
        .endpoints
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| env_eps.as_deref().filter(|s| !s.trim().is_empty()))
        .unwrap_or(args.admin.as_str());
    parse_endpoints(Some(raw))
}

fn build_http_client(timeout_secs: u64) -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs.max(1)))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

#[derive(Debug, Clone, Serialize)]
struct AdminCallResult {
    endpoint: String,
    ok: bool,
    status: Option<u16>,
    body: Option<Value>,
    error: Option<String>,
}

async fn call_admin(
    client: &reqwest::Client,
    base: &str,
    method: &str,
    path: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> AdminCallResult {
    let url = format!("{base}{path}");
    let mut builder = match method {
        "POST" => client.post(&url),
        _ => client.get(&url),
    };
    if let Some(tok) = token.filter(|t| !t.is_empty()) {
        builder = builder.header("Authorization", format!("Bearer {tok}"));
    }
    if let Some(payload) = body {
        builder = builder.json(&payload);
    }
    match builder.send().await {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let ok = resp.status().is_success();
            let text = resp.text().await.unwrap_or_default();
            let parsed = serde_json::from_str::<Value>(&text)
                .ok()
                .or_else(|| (!text.is_empty()).then_some(Value::String(text)));
            AdminCallResult {
                endpoint: base.to_string(),
                ok,
                status: Some(status),
                body: parsed,
                error: (!ok).then(|| format!("HTTP {status}")),
            }
        }
        Err(e) => AdminCallResult {
            endpoint: base.to_string(),
            ok: false,
            status: None,
            body: None,
            error: Some(e.to_string()),
        },
    }
}

async fn fanout_admin(
    args: &ShardArgs,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> Result<Vec<AdminCallResult>, String> {
    let endpoints = resolve_endpoints(args)?;
    let client = build_http_client(args.timeout_secs);
    let env_tok = std::env::var("HELIOS_ADMIN_TOKEN").ok();
    let tok = args
        .token
        .as_deref()
        .or(env_tok.as_deref())
        .filter(|s| !s.is_empty());
    let mut results = Vec::with_capacity(endpoints.len());
    for ep in &endpoints {
        results.push(call_admin(&client, ep, method, path, body.clone(), tok).await);
    }
    Ok(results)
}

async fn push_sharding_map(
    args: &ShardArgs,
    sh: &ShardingConfig,
) -> Result<Vec<AdminCallResult>, String> {
    let payload = json!({
        "shards": sh.shards,
        "tables": sh.tables,
    });
    fanout_admin(args, "POST", "/api/sharding/map", Some(payload)).await
}

// =============================================================================
// Subcommand Implementations
// =============================================================================

async fn build_init_config(
    init: &InitArgs,
) -> Result<(toml::Table, ShardingConfig, Option<DiscoveryReport>), String> {
    if init.nodes.is_empty() {
        return Err("`shard init` requires at least one node via `--nodes`".to_string());
    }
    let mut shards = Vec::with_capacity(init.nodes.len());
    for (idx, spec) in init.nodes.iter().enumerate() {
        shards.push(parse_node_spec(spec, idx)?);
    }

    let fn_mode: ShardFunction = init.function.into();
    if matches!(fn_mode, ShardFunction::HdbSlotV1 | ShardFunction::PgHash) {
        let ranges = partition_slots_evenly(shards.len())?;
        for (s, range) in shards.iter_mut().zip(ranges) {
            s.slot_ranges = vec![range];
        }
    }

    let mut tables = Vec::new();
    let mut discovery_report = None;

    if let Some(ref url) = init.from_db {
        let (eff_schemas, discovered) = introspect_postgres_schema(url, &init.schema).await?;
        let (dtbls, reasons) = classify_discovered_schema(
            &discovered,
            init.shard_key.as_deref(),
            init.reference_max_rows,
        );
        discovery_report = Some(DiscoveryReport {
            schemas: eff_schemas,
            table_count: reasons.len(),
            sharded_count: reasons
                .iter()
                .filter(|r| r.class == TableShardClass::Sharded)
                .count(),
            reference_count: reasons
                .iter()
                .filter(|r| r.class == TableShardClass::Reference)
                .count(),
            local_count: reasons
                .iter()
                .filter(|r| r.class == TableShardClass::Local)
                .count(),
            reasons,
            tables: dtbls.clone(),
        });
        tables.extend(dtbls);
    }

    // Apply explicit `--table`, `--reference`, and `--local` overrides after `--from-db`.
    let mut explicit_tables = Vec::new();
    for spec in &init.tables {
        explicit_tables.push(parse_table_spec(spec)?);
    }
    for name in &init.reference {
        let n = name.trim();
        if !n.is_empty() {
            explicit_tables.push(ShardedTableConfig {
                name: n.to_string(),
                class: TableShardClass::Reference,
                ..Default::default()
            });
        }
    }
    for name in &init.local {
        let n = name.trim();
        if !n.is_empty() {
            explicit_tables.push(ShardedTableConfig {
                name: n.to_string(),
                class: TableShardClass::Local,
                ..Default::default()
            });
        }
    }
    for tbl in explicit_tables {
        let norm = normalize_ident(&tbl.name);
        if let Some(pos) = tables.iter().position(|t| normalize_ident(&t.name) == norm) {
            tables[pos] = tbl;
        } else {
            tables.push(tbl);
        }
    }

    let sharding = ShardingConfig {
        enabled: true,
        default_function: fn_mode,
        keyless_write: init.keyless_write.into(),
        two_phase_commit: init.two_phase_commit,
        two_phase_journal_dir: init.journal_dir.clone(),
        shards,
        tables,
        ..ShardingConfig::default()
    };
    sharding.validate().map_err(|e| e.to_string())?;

    let mut doc = if init.in_place && init.out.exists() {
        load_toml_table(&init.out)?
    } else {
        let mut fresh = toml::Table::new();
        fresh.insert(
            "listen_address".to_string(),
            toml::Value::String(init.listen.clone()),
        );
        fresh.insert(
            "admin_address".to_string(),
            toml::Value::String(init.admin_listen.clone()),
        );
        fresh
    };
    sync_nodes_into_doc(&mut doc, &sharding.shards)?;
    write_sharding_into_doc(&mut doc, &sharding)?;

    Ok((doc, sharding, discovery_report))
}

async fn execute_init(init: &InitArgs, json_out: bool) -> (i32, String) {
    if init.out.exists() && !init.in_place && !init.force && !init.dry_run {
        return render_err(
            json_out,
            format!(
                "refusing to overwrite existing {}: pass `--in-place` to merge or `--force` to replace",
                init.out.display()
            ),
        );
    }
    if init.in_place && !init.out.exists() {
        return render_err(
            json_out,
            format!(
                "--in-place requires existing config file: {} not found",
                init.out.display()
            ),
        );
    }

    let (doc, sharding, disc) = match build_init_config(init).await {
        Ok(v) => v,
        Err(e) => return render_err(json_out, e),
    };

    let preview = match render_validated_toml_str(&doc, Some(&init.out)) {
        Ok(s) => s,
        Err(e) => return render_err(json_out, e),
    };

    if !init.dry_run {
        let preserve = init.in_place.then_some(init.out.as_path());
        if let Err(e) = write_config_atomic(&doc, &init.out, preserve) {
            return render_err(json_out, e);
        }
    }

    if json_out {
        return (
            0,
            serde_json::to_string_pretty(&json!({
                "ok": true,
                "dry_run": init.dry_run,
                "out": init.out,
                "shards": sharding.shards.len(),
                "tables": sharding.tables.len(),
                "discovery": disc,
                "toml": preview,
            }))
            .unwrap_or_default(),
        );
    }

    let mut summary = String::new();
    if init.dry_run {
        summary.push_str(&format!("[dry-run] validated {}:\n", init.out.display()));
    } else {
        summary.push_str(&format!(
            "wrote validated sharding config to {} ({} shards, {} tables)\n",
            init.out.display(),
            sharding.shards.len(),
            sharding.tables.len()
        ));
    }
    for s in &sharding.shards {
        let slots = if s.slot_ranges.is_empty() {
            "unassigned (managed externally)".to_string()
        } else {
            s.slot_ranges
                .iter()
                .map(|(a, b)| format!("{a}..={b}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        summary.push_str(&format!(
            "  shard {} ({}) slots=[{}]\n",
            s.id, s.primary, slots
        ));
    }
    if init.dry_run {
        summary.push('\n');
        summary.push_str(&preview);
    }
    (0, summary.trim_end().to_string())
}

fn read_prompt_line<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    prompt: &str,
) -> io::Result<String> {
    write!(writer, "{prompt}")?;
    writer.flush()?;
    let mut line = String::new();
    reader.read_line(&mut line)?;
    Ok(line.trim().to_string())
}

/// Testable IO entrypoint for `heliosdb-proxy shard wizard`.
pub async fn run_wizard_io<R: BufRead, W: Write>(
    args: &WizardArgs,
    json_out: bool,
    reader: &mut R,
    writer: &mut W,
) -> (i32, String) {
    let nodes_line = match read_prompt_line(
        reader,
        writer,
        "Shard nodes (comma-separated host:port, id=host:port, or primary+replica): ",
    ) {
        Ok(s) => s,
        Err(e) => return render_err(json_out, format!("failed reading nodes input: {e}")),
    };
    let nodes: Vec<String> = nodes_line
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if nodes.is_empty() {
        return render_err(json_out, "at least one shard node is required".to_string());
    }

    let fn_line = match read_prompt_line(
        reader,
        writer,
        "Shard function [hdb_slot_v1|pg_hash|list|range|schema|tenant] (hdb_slot_v1): ",
    ) {
        Ok(s) => s,
        Err(e) => return render_err(json_out, format!("failed reading function input: {e}")),
    };
    let function = if fn_line.is_empty() {
        ShardFunctionCli::HdbSlotV1
    } else {
        match ShardFunctionCli::from_str(&fn_line, true) {
            Ok(f) => f,
            Err(e) => return render_err(json_out, format!("invalid shard function: {e}")),
        }
    };

    let db_line = match read_prompt_line(
        reader,
        writer,
        "PostgreSQL URL to auto-discover tables (leave blank for manual specs): ",
    ) {
        Ok(s) => s,
        Err(e) => return render_err(json_out, format!("failed reading URL input: {e}")),
    };
    let from_db = (!db_line.is_empty()).then_some(db_line);

    let mut tables = Vec::new();
    let mut reference_max_rows = 1000i64;
    if from_db.is_none() {
        let tbl_line = match read_prompt_line(
            reader,
            writer,
            "Tables (`tbl:col[:family]` or `tbl:reference`, comma-separated): ",
        ) {
            Ok(s) => s,
            Err(e) => return render_err(json_out, format!("failed reading tables input: {e}")),
        };
        tables = tbl_line
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
    } else {
        let row_line = match read_prompt_line(
            reader,
            writer,
            "Reference-table est_rows threshold (1000): ",
        ) {
            Ok(s) => s,
            Err(e) => return render_err(json_out, format!("failed reading threshold input: {e}")),
        };
        if !row_line.is_empty() {
            match row_line.parse::<i64>() {
                Ok(v) => reference_max_rows = v,
                Err(_) => {
                    return render_err(json_out, format!("invalid integer threshold: {row_line:?}"))
                }
            }
        }
    }

    let kw_line = match read_prompt_line(
        reader,
        writer,
        "Keyless write policy [refuse|fan_out] (refuse): ",
    ) {
        Ok(s) => s,
        Err(e) => return render_err(json_out, format!("failed reading keyless policy: {e}")),
    };
    let keyless_write = if kw_line.is_empty() {
        KeylessWriteCli::Refuse
    } else {
        match KeylessWriteCli::from_str(&kw_line, true) {
            Ok(k) => k,
            Err(e) => return render_err(json_out, format!("invalid keyless policy: {e}")),
        }
    };

    let tpc_line = match read_prompt_line(reader, writer, "Enable two-phase commit? [y/N]: ") {
        Ok(s) => s,
        Err(e) => return render_err(json_out, format!("failed reading 2PC choice: {e}")),
    };
    let two_phase_commit = matches!(
        tpc_line.to_ascii_lowercase().as_str(),
        "y" | "yes" | "true" | "1"
    );

    let init = InitArgs {
        nodes,
        tables,
        reference: Vec::new(),
        local: Vec::new(),
        from_db,
        schema: vec!["public".to_string()],
        shard_key: None,
        reference_max_rows,
        function,
        keyless_write,
        two_phase_commit,
        journal_dir: None,
        listen: "0.0.0.0:5432".to_string(),
        admin_listen: "127.0.0.1:9090".to_string(),
        out: args.out.clone(),
        in_place: false,
        force: args.force,
        dry_run: args.dry_run,
    };
    execute_init(&init, json_out).await
}

async fn execute_discover(args: &DiscoverArgs, json_out: bool) -> (i32, String) {
    let (eff_schemas, discovered) =
        match introspect_postgres_schema(&args.from_db, &args.schema).await {
            Ok(v) => v,
            Err(e) => return render_err(json_out, e),
        };
    let (tables, reasons) = classify_discovered_schema(
        &discovered,
        args.shard_key.as_deref(),
        args.reference_max_rows,
    );
    let report = DiscoveryReport {
        schemas: eff_schemas,
        table_count: reasons.len(),
        sharded_count: reasons
            .iter()
            .filter(|r| r.class == TableShardClass::Sharded)
            .count(),
        reference_count: reasons
            .iter()
            .filter(|r| r.class == TableShardClass::Reference)
            .count(),
        local_count: reasons
            .iter()
            .filter(|r| r.class == TableShardClass::Local)
            .count(),
        reasons,
        tables: tables.clone(),
    };

    let snippet_cfg = ShardingConfig {
        enabled: true,
        default_function: args.function.into(),
        tables,
        ..ShardingConfig::default()
    };
    let mut snippet_doc = toml::Table::new();
    let _ = write_sharding_into_doc(&mut snippet_doc, &snippet_cfg);
    let snippet_toml = toml::to_string_pretty(&snippet_doc).unwrap_or_default();

    if json_out {
        return (
            0,
            serde_json::to_string_pretty(&json!({
                "ok": true,
                "report": report,
                "toml": snippet_toml,
            }))
            .unwrap_or_default(),
        );
    }

    let mut out = format!(
        "discovered {} tables across {:?} (sharded={}, reference={}, local={}):\n",
        report.table_count,
        report.schemas,
        report.sharded_count,
        report.reference_count,
        report.local_count
    );
    for r in &report.reasons {
        let keys = if r.key_columns.is_empty() {
            "-".to_string()
        } else {
            r.key_columns
                .iter()
                .map(|k| {
                    format!(
                        "{}:{}",
                        k.name,
                        crate::sharding::map::key_family_label(k.family)
                    )
                })
                .collect::<Vec<_>>()
                .join("+")
        };
        let coloc = r.colocation_group.as_deref().unwrap_or("-");
        out.push_str(&format!(
            "  {:<28} class={:?} key={} coloc={} est_rows={} ({})\n",
            r.table, r.class, keys, coloc, r.est_rows, r.reason
        ));
    }
    out.push_str("\n# Generated [sharding] table snippet:\n");
    out.push_str(&snippet_toml);
    (0, out.trim_end().to_string())
}

async fn execute_add_shard(top: &ShardArgs, args: &AddShardArgs) -> (i32, String) {
    let (mut doc, mut sh) = match load_validated_sharding(&args.config) {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };
    let primary = match normalize_host_port(&args.primary, 5432) {
        Ok(p) => p,
        Err(e) => return render_err(top.json, e),
    };
    let replicas = match args
        .replicas
        .iter()
        .map(|r| normalize_host_port(r, 5432))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(r) => r,
        Err(e) => return render_err(top.json, e),
    };
    let slot_ranges = match args
        .slots
        .iter()
        .map(|s| parse_slot_range(s))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(r) => r,
        Err(e) => return render_err(top.json, e),
    };

    let existing_ids: HashSet<String> = sh.shards.iter().map(|s| s.id.clone()).collect();
    let shard_id = if let Some(ref id) = args.id {
        let clean = id.trim();
        if clean.is_empty() {
            return render_err(top.json, "shard id must be non-empty".to_string());
        }
        if existing_ids.contains(clean) {
            return render_err(top.json, format!("shard id {clean:?} already exists"));
        }
        clean.to_string()
    } else {
        let mut n = sh.shards.len();
        loop {
            let cand = format!("s{n}");
            if !existing_ids.contains(&cand) {
                break cand;
            }
            n += 1;
        }
    };

    sh.shards.push(ShardGroupConfig {
        id: shard_id.clone(),
        primary,
        replicas,
        slot_ranges,
        ..Default::default()
    });
    if args.rebalance_bootstrap {
        let ranges = match partition_slots_evenly(sh.shards.len()) {
            Ok(r) => r,
            Err(e) => return render_err(top.json, e),
        };
        for (s, range) in sh.shards.iter_mut().zip(ranges) {
            s.slot_ranges = vec![range];
        }
    }
    sh.enabled = true;

    if let Err(e) = sync_nodes_into_doc(&mut doc, &sh.shards)
        .and_then(|()| write_sharding_into_doc(&mut doc, &sh))
        .and_then(|()| write_config_atomic(&doc, &args.config, Some(&args.config)))
    {
        return render_err(top.json, e);
    }

    let push_res = if args.push {
        match push_sharding_map(top, &sh).await {
            Ok(v) => Some(v),
            Err(e) => return render_err(top.json, e),
        }
    } else {
        None
    };

    let push_ok = push_res
        .as_ref()
        .map(|v| !v.is_empty() && v.iter().all(|r| r.ok))
        .unwrap_or(true);
    let code = if push_ok { 0 } else { 1 };

    if top.json {
        return (
            code,
            serde_json::to_string_pretty(&json!({
                "ok": push_ok,
                "config": args.config,
                "added_shard": shard_id,
                "shards": sh.shards.len(),
                "push_results": push_res,
            }))
            .unwrap_or_default(),
        );
    }
    let note = if args.rebalance_bootstrap {
        "slot map evenly partitioned for fresh bootstrap (no live data copied)"
    } else if args.slots.is_empty() {
        "slot_ranges = [] (DB owns slot moves; use `shard handover` to follow)"
    } else {
        "explicit slot_ranges attached"
    };
    (
        code,
        format!(
            "added shard `{shard_id}` to {}; {note}",
            args.config.display()
        ),
    )
}

async fn execute_remove_shard(top: &ShardArgs, args: &RemoveShardArgs) -> (i32, String) {
    let (mut doc, mut sh) = match load_validated_sharding(&args.config) {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };
    let Some(pos) = sh.shards.iter().position(|s| s.id == args.id) else {
        return render_err(
            top.json,
            format!("shard {:?} not found in {}", args.id, args.config.display()),
        );
    };
    let target = &sh.shards[pos];
    let has_routes = !target.slot_ranges.is_empty()
        || !target.list_values.is_empty()
        || target.range_bounds.is_some()
        || !target.tenants.is_empty()
        || !target.schemas.is_empty();
    if has_routes && !args.force_clear_slots {
        return render_err(
            top.json,
            format!(
                "refusing to remove shard {:?}: still owns slots/routes ({} slot range(s)); drain via database move first or pass `--force-clear-slots`",
                args.id,
                target.slot_ranges.len()
            ),
        );
    }
    if sh.enabled && sh.shards.len() <= 1 {
        return render_err(
            top.json,
            "cannot remove the last shard while `[sharding] enabled = true`".to_string(),
        );
    }
    sh.shards.remove(pos);

    if let Err(e) = write_sharding_into_doc(&mut doc, &sh)
        .and_then(|()| write_config_atomic(&doc, &args.config, Some(&args.config)))
    {
        return render_err(top.json, e);
    }

    let push_res = if args.push {
        match push_sharding_map(top, &sh).await {
            Ok(v) => Some(v),
            Err(e) => return render_err(top.json, e),
        }
    } else {
        None
    };
    let push_ok = push_res
        .as_ref()
        .map(|v| !v.is_empty() && v.iter().all(|r| r.ok))
        .unwrap_or(true);
    let code = if push_ok { 0 } else { 1 };
    if top.json {
        return (
            code,
            serde_json::to_string_pretty(&json!({
                "ok": push_ok,
                "config": args.config,
                "removed_shard": args.id,
                "shards": sh.shards.len(),
                "push_results": push_res,
            }))
            .unwrap_or_default(),
        );
    }
    (
        code,
        format!("removed shard `{}` from {}", args.id, args.config.display()),
    )
}

async fn execute_add_table(top: &ShardArgs, args: &AddTableArgs) -> (i32, String) {
    let (mut doc, mut sh) = match load_validated_sharding(&args.config) {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };

    let mut tbl = if args.spec.contains(':') {
        match parse_table_spec(&args.spec) {
            Ok(t) => t,
            Err(e) => return render_err(top.json, e),
        }
    } else {
        let name = args.spec.trim();
        if name.is_empty() {
            return render_err(top.json, "table name must be non-empty".to_string());
        }
        ShardedTableConfig {
            name: name.to_string(),
            class: args
                .class
                .map(Into::into)
                .unwrap_or(TableShardClass::Reference),
            ..Default::default()
        }
    };
    if let Some(c) = args.class {
        tbl.class = c.into();
    }
    if let Some(f) = args.function {
        tbl.function = Some(f.into());
    }
    if let Some(ref c) = args.colocation {
        tbl.colocation_group = Some(c.clone());
    }
    if let Some(kw) = args.keyless_write {
        tbl.keyless_write = Some(kw.into());
    }
    if let Some(ref r) = args.residency_column {
        tbl.residency_column = Some(r.clone());
    }

    let norm = normalize_ident(&tbl.name);
    let existing = sh
        .tables
        .iter()
        .position(|t| normalize_ident(&t.name) == norm);
    if let Some(pos) = existing {
        if !args.replace {
            return render_err(
                top.json,
                format!(
                    "table {:?} already exists in {} (pass `--replace` to update)",
                    tbl.name,
                    args.config.display()
                ),
            );
        }
        sh.tables[pos] = tbl.clone();
    } else {
        sh.tables.push(tbl.clone());
    }

    if let Err(e) = write_sharding_into_doc(&mut doc, &sh)
        .and_then(|()| write_config_atomic(&doc, &args.config, Some(&args.config)))
    {
        return render_err(top.json, e);
    }

    let push_res = if args.push {
        match push_sharding_map(top, &sh).await {
            Ok(v) => Some(v),
            Err(e) => return render_err(top.json, e),
        }
    } else {
        None
    };
    let push_ok = push_res
        .as_ref()
        .map(|v| !v.is_empty() && v.iter().all(|r| r.ok))
        .unwrap_or(true);
    let code = if push_ok { 0 } else { 1 };
    if top.json {
        return (
            code,
            serde_json::to_string_pretty(&json!({
                "ok": push_ok,
                "config": args.config,
                "table": tbl,
                "push_results": push_res,
            }))
            .unwrap_or_default(),
        );
    }
    (
        code,
        format!(
            "{} table `{}` ({:?}) in {}",
            if existing.is_some() {
                "updated"
            } else {
                "added"
            },
            tbl.name,
            tbl.class,
            args.config.display()
        ),
    )
}

async fn execute_remove_table(top: &ShardArgs, args: &RemoveTableArgs) -> (i32, String) {
    let (mut doc, mut sh) = match load_validated_sharding(&args.config) {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };
    let norm = normalize_ident(&args.name);
    let Some(pos) = sh
        .tables
        .iter()
        .position(|t| normalize_ident(&t.name) == norm)
    else {
        return render_err(
            top.json,
            format!(
                "table {:?} not found in {}",
                args.name,
                args.config.display()
            ),
        );
    };
    sh.tables.remove(pos);

    if let Err(e) = write_sharding_into_doc(&mut doc, &sh)
        .and_then(|()| write_config_atomic(&doc, &args.config, Some(&args.config)))
    {
        return render_err(top.json, e);
    }

    let push_res = if args.push {
        match push_sharding_map(top, &sh).await {
            Ok(v) => Some(v),
            Err(e) => return render_err(top.json, e),
        }
    } else {
        None
    };
    let push_ok = push_res
        .as_ref()
        .map(|v| !v.is_empty() && v.iter().all(|r| r.ok))
        .unwrap_or(true);
    let code = if push_ok { 0 } else { 1 };
    if top.json {
        return (
            code,
            serde_json::to_string_pretty(&json!({
                "ok": push_ok,
                "config": args.config,
                "removed_table": args.name,
                "tables": sh.tables.len(),
                "push_results": push_res,
            }))
            .unwrap_or_default(),
        );
    }
    (
        code,
        format!(
            "removed table `{}` from {}",
            args.name,
            args.config.display()
        ),
    )
}

fn strip_explain_shard_prefix(sql: &str) -> &str {
    let trimmed = sql.trim();
    if trimmed.len() >= 13 && crate::protocol::starts_with_ci(trimmed, "EXPLAIN") {
        let after = trimmed[7..].trim_start();
        if after.len() >= 6 && crate::protocol::starts_with_ci(after, "SHARD") {
            let rest = &after[5..];
            if rest.is_empty() || rest.starts_with(char::is_whitespace) {
                return rest.trim_start();
            }
        }
    }
    trimmed
}

fn execute_explain(args: &ExplainArgs, json_out: bool) -> (i32, String) {
    let (_doc, sh) = match load_validated_sharding(&args.config) {
        Ok(v) => v,
        Err(e) => return render_err(json_out, e),
    };
    let snap = ShardMapSnapshot::from_config(&sh);

    if let Some(ref raw_sql) = args.sql {
        let sql = strip_explain_shard_prefix(raw_sql);
        let binds: Vec<BindValue> = args
            .binds
            .iter()
            .map(|b| {
                if b.eq_ignore_ascii_case("NULL") {
                    BindValue::Null
                } else {
                    BindValue::Text(b.clone())
                }
            })
            .collect();
        let plan = RoutingPlanCache::new().plan(
            sql,
            &binds,
            &snap,
            args.shard_override.as_deref(),
            args.tenant.as_deref(),
        );
        return render_route_plan(&plan, &snap, sql, json_out);
    }

    let Some(ref table_name) = args.table else {
        return render_err(
            json_out,
            "`shard explain` requires either `--sql <SQL>` or `--table <T> --key <VAL>`"
                .to_string(),
        );
    };
    let Some(policy) = snap.table(table_name) else {
        return render_err(
            json_out,
            format!(
                "table {:?} is not configured in `[sharding]` of {}",
                table_name,
                args.config.display()
            ),
        );
    };

    if policy.class == TableShardClass::Reference {
        return render_key_explain_json(
            json_out,
            table_name,
            &format!("table `{table_name}` is class=reference (local read, 2PC broadcast write)"),
            json!({
                "ok": true,
                "table": policy.name,
                "class": "reference",
                "read_target": snap.shards.first().map(|s| s.id.as_str()),
                "write_shards": snap.shards.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
            }),
        );
    }
    if policy.class == TableShardClass::Local {
        return render_key_explain_json(
            json_out,
            table_name,
            &format!("table `{table_name}` is class=local (primary shard only)"),
            json!({
                "ok": true,
                "table": policy.name,
                "class": "local",
                "shard": snap.shards.first().map(|s| s.id.as_str()),
            }),
        );
    }

    match policy.function {
        ShardFunction::HdbSlotV1 | ShardFunction::PgHash => {
            if args.keys.len() != policy.key_columns.len() {
                return render_err(
                    json_out,
                    format!(
                        "table {:?} requires {} key value(s) ({:?}), got {}",
                        policy.name,
                        policy.key_columns.len(),
                        policy
                            .key_columns
                            .iter()
                            .map(|k| k.name.as_str())
                            .collect::<Vec<_>>(),
                        args.keys.len()
                    ),
                );
            }
            let mut datums: Vec<KeyDatum> = Vec::with_capacity(args.keys.len());
            for (raw_val, col) in args.keys.iter().zip(&policy.key_columns) {
                match parse_datum_for_family_with_mode(col.family, raw_val, snap.hash_mode) {
                    Ok(d) => datums.push(d),
                    Err(e) => return render_err(json_out, e.to_string()),
                }
            }
            let (hash_u64, slot) = match policy.function {
                ShardFunction::HdbSlotV1 => match hdb_slot_v1(&datums) {
                    Ok((h, s)) => (Some(h), s),
                    Err(e) => return render_err(json_out, e.to_string()),
                },
                ShardFunction::PgHash => (None, pg_hash_slot(&datums)),
                _ => unreachable!(),
            };
            let shard = snap
                .shard_for_slot(slot)
                .and_then(|idx| snap.shards.get(idx));
            let msg = match shard {
                Some(s) => format!(
                    "table={} function={:?} slot={} hash={} -> shard={} ({})",
                    policy.name,
                    policy.function,
                    slot,
                    hash_u64
                        .map(|h| format!("0x{h:016x}"))
                        .unwrap_or_else(|| "pg_hash".to_string()),
                    s.id,
                    s.primary
                ),
                None => format!(
                    "table={} function={:?} slot={} -> UNASSIGNED (no shard owns slot {slot})",
                    policy.name, policy.function, slot
                ),
            };
            render_key_explain_json(
                json_out,
                &policy.name,
                &msg,
                json!({
                    "ok": true,
                    "table": policy.name,
                    "function": policy.function,
                    "slot": slot,
                    "hash": hash_u64.map(|h| format!("0x{h:016x}")),
                    "shard_id": shard.map(|s| s.id.as_str()),
                    "primary": shard.map(|s| s.primary.as_str()),
                }),
            )
        }
        ShardFunction::List => {
            let key = args
                .keys
                .first()
                .map(|s| s.trim().to_ascii_lowercase())
                .unwrap_or_default();
            let shard = snap
                .list_map
                .get(&key)
                .and_then(|&idx| snap.shards.get(idx));
            render_key_explain_json(
                json_out,
                &policy.name,
                &format!(
                    "table={} function=list key={:?} -> shard={:?}",
                    policy.name,
                    key,
                    shard.map(|s| s.id.as_str())
                ),
                json!({
                    "ok": true,
                    "table": policy.name,
                    "function": "list",
                    "key": key,
                    "shard_id": shard.map(|s| s.id.as_str()),
                    "primary": shard.map(|s| s.primary.as_str()),
                }),
            )
        }
        ShardFunction::Range => {
            let key = args.keys.first().map(|s| s.trim()).unwrap_or("");
            let shard = snap
                .shard_for_range_key(key)
                .and_then(|idx| snap.shards.get(idx));
            render_key_explain_json(
                json_out,
                &policy.name,
                &format!(
                    "table={} function=range key={:?} -> shard={:?}",
                    policy.name,
                    key,
                    shard.map(|s| s.id.as_str())
                ),
                json!({
                    "ok": true,
                    "table": policy.name,
                    "function": "range",
                    "key": key,
                    "shard_id": shard.map(|s| s.id.as_str()),
                    "primary": shard.map(|s| s.primary.as_str()),
                }),
            )
        }
        ShardFunction::Schema => {
            let schema_key = args
                .keys
                .first()
                .map(|s| s.trim().to_ascii_lowercase())
                .unwrap_or_default();
            let shard = snap
                .schema_map
                .get(&schema_key)
                .and_then(|&idx| snap.shards.get(idx));
            render_key_explain_json(
                json_out,
                &policy.name,
                &format!(
                    "table={} function=schema key={:?} -> shard={:?}",
                    policy.name,
                    schema_key,
                    shard.map(|s| s.id.as_str())
                ),
                json!({
                    "ok": true,
                    "table": policy.name,
                    "function": "schema",
                    "key": schema_key,
                    "shard_id": shard.map(|s| s.id.as_str()),
                    "primary": shard.map(|s| s.primary.as_str()),
                }),
            )
        }
        ShardFunction::Tenant => {
            let tkey = args
                .tenant
                .as_deref()
                .or_else(|| args.keys.first().map(String::as_str))
                .map(str::trim)
                .unwrap_or("");
            let shard = snap
                .tenant_map
                .get(tkey)
                .and_then(|&idx| snap.shards.get(idx));
            render_key_explain_json(
                json_out,
                &policy.name,
                &format!(
                    "table={} function=tenant tenant={:?} -> shard={:?}",
                    policy.name,
                    tkey,
                    shard.map(|s| s.id.as_str())
                ),
                json!({
                    "ok": true,
                    "table": policy.name,
                    "function": "tenant",
                    "tenant": tkey,
                    "shard_id": shard.map(|s| s.id.as_str()),
                    "primary": shard.map(|s| s.primary.as_str()),
                }),
            )
        }
    }
}

fn render_key_explain_json(
    json_out: bool,
    _label: &str,
    human: &str,
    payload: Value,
) -> (i32, String) {
    if json_out {
        (
            0,
            serde_json::to_string_pretty(&payload).unwrap_or_default(),
        )
    } else {
        (0, human.to_string())
    }
}

fn shard_ids_for_indices(snap: &ShardMapSnapshot, indices: &[usize]) -> Vec<String> {
    indices
        .iter()
        .filter_map(|&idx| snap.shards.get(idx).map(|s| s.id.clone()))
        .collect()
}

fn render_route_plan(
    plan: &RoutePlan,
    snap: &ShardMapSnapshot,
    sql: &str,
    json_out: bool,
) -> (i32, String) {
    let reason = plan.reason().as_str();
    let (human, payload) = match plan {
        RoutePlan::SingleShard {
            shard_id,
            target_addr,
            slot,
            table,
            is_write,
            set_broadcaster_guc,
            ..
        } => (
            format!(
                "plan=single_shard shard={shard_id} target={target_addr} slot={} table={} write={is_write} reason={reason}",
                slot.map(|s| s.to_string()).unwrap_or_else(|| "-".to_string()),
                table.as_deref().unwrap_or("-"),
            ),
            json!({
                "ok": true,
                "sql": sql,
                "plan": "single_shard",
                "reason": reason,
                "shard_id": shard_id,
                "target_addr": target_addr,
                "slot": slot,
                "table": table,
                "is_write": is_write,
                "set_broadcaster_guc": set_broadcaster_guc,
            }),
        ),
        RoutePlan::ScatterRead {
            shard_indices,
            table,
            ..
        } => {
            let ids = shard_ids_for_indices(snap, shard_indices);
            (
                format!(
                    "plan=scatter_read shards={ids:?} table={} reason={reason}",
                    table.as_deref().unwrap_or("-")
                ),
                json!({
                    "ok": true,
                    "sql": sql,
                    "plan": "scatter_read",
                    "reason": reason,
                    "shards": ids,
                    "table": table,
                }),
            )
        }
        RoutePlan::BroadcastWrite {
            shard_indices,
            table,
            set_broadcaster_guc,
            ..
        } => {
            let ids = shard_ids_for_indices(snap, shard_indices);
            (
                format!(
                    "plan=broadcast_write shards={ids:?} table={} guc={set_broadcaster_guc} reason={reason}",
                    table.as_deref().unwrap_or("-")
                ),
                json!({
                    "ok": true,
                    "sql": sql,
                    "plan": "broadcast_write",
                    "reason": reason,
                    "shards": ids,
                    "table": table,
                    "set_broadcaster_guc": set_broadcaster_guc,
                }),
            )
        }
        RoutePlan::MultiRowInsertSplit {
            table,
            per_shard_rows,
            ..
        } => {
            let mut per_shard = BTreeMap::new();
            for (&idx, rows) in per_shard_rows {
                let id = snap
                    .shards
                    .get(idx)
                    .map(|s| s.id.clone())
                    .unwrap_or_else(|| format!("shard#{idx}"));
                per_shard.insert(id, rows.len());
            }
            (
                format!("plan=multi_row_insert_split table={table} per_shard={per_shard:?} reason={reason}"),
                json!({
                    "ok": true,
                    "sql": sql,
                    "plan": "multi_row_insert_split",
                    "reason": reason,
                    "table": table,
                    "per_shard_row_counts": per_shard,
                }),
            )
        }
        RoutePlan::CopySplit {
            table,
            columns,
            is_csv,
            has_header,
            ..
        } => (
            format!("plan=copy_split table={table} columns={columns:?} csv={is_csv} header={has_header} reason={reason}"),
            json!({
                "ok": true,
                "sql": sql,
                "plan": "copy_split",
                "reason": reason,
                "table": table,
                "columns": columns,
                "is_csv": is_csv,
                "has_header": has_header,
            }),
        ),
        RoutePlan::DdlFanOut {
            shard_indices,
            tables,
            ..
        } => {
            let ids = shard_ids_for_indices(snap, shard_indices);
            (
                format!("plan=ddl_fan_out shards={ids:?} tables={tables:?} reason={reason}"),
                json!({
                    "ok": true,
                    "sql": sql,
                    "plan": "ddl_fan_out",
                    "reason": reason,
                    "shards": ids,
                    "tables": tables,
                }),
            )
        }
        RoutePlan::Refuse {
            sqlstate, message, ..
        } => (
            format!("plan=refuse sqlstate={sqlstate} reason={reason} message={message:?}"),
            json!({
                "ok": true,
                "sql": sql,
                "plan": "refuse",
                "reason": reason,
                "sqlstate": sqlstate,
                "message": message,
            }),
        ),
        RoutePlan::Passthrough => (
            format!("plan=passthrough reason={reason}"),
            json!({
                "ok": true,
                "sql": sql,
                "plan": "passthrough",
                "reason": reason,
            }),
        ),
    };
    render_key_explain_json(json_out, "explain", &human, payload)
}

fn read_queries_file(path: &Path) -> Result<Vec<String>, String> {
    let raw = fs::read_to_string(path)
        .map_err(|e| format!("failed to read queries file {}: {e}", path.display()))?;
    let mut queries = Vec::new();
    for line in raw.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with("--") {
            continue;
        }
        queries.push(t.to_string());
    }
    if queries.is_empty() {
        return Err(format!(
            "queries file {} contains no SQL statements",
            path.display()
        ));
    }
    Ok(queries)
}

async fn execute_what_if(top: &ShardArgs, args: &WhatIfArgs) -> (i32, String) {
    let (_doc, sh) = match load_validated_sharding(&args.config) {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };
    let queries = match read_queries_file(&args.queries) {
        Ok(q) => q,
        Err(e) => return render_err(top.json, e),
    };

    if args.live {
        let payload = json!({ "sharding": sh, "queries": queries });
        match fanout_admin(top, "POST", "/api/sharding/what_if", Some(payload)).await {
            Ok(results) => return render_admin_results(top.json, "what_if", results),
            Err(e) => return render_err(top.json, e),
        }
    }

    let report = ShardAdvisor::new().what_if(&sh, &queries);
    if top.json {
        return (
            0,
            serde_json::to_string_pretty(&json!({
                "ok": true,
                "mode": "offline",
                "report": report,
            }))
            .unwrap_or_default(),
        );
    }
    (
        0,
        format!(
            "what-if simulation ({} queries): single_shard={} ({:.1}%), scatter_fanout={}, refused={}, passthrough={}\n  per_shard={:?}\n  reasons={:?}",
            report.total_queries,
            report.single_shard,
            report.single_shard_pct,
            report.scatter_fanout,
            report.refused,
            report.passthrough,
            report.per_shard,
            report.reasons,
        ),
    )
}

#[derive(Debug, Deserialize)]
struct AdvisorJsonBody {
    #[serde(default)]
    candidate_keys: Vec<AdvisorCandidateJson>,
    #[serde(default)]
    colocation_recommendations: Vec<AdvisorColocJson>,
}

#[derive(Debug, Deserialize)]
struct AdvisorCandidateJson {
    table: String,
    column: String,
    single_shard_hits: u64,
    total_hits: u64,
    single_shard_ratio: f64,
}

#[derive(Debug, Deserialize)]
struct AdvisorColocJson {
    table_a: String,
    table_b: String,
    co_occurrences: u64,
}

async fn execute_advisor(top: &ShardArgs, args: &AdvisorArgs) -> (i32, String) {
    let results = match fanout_admin(top, "GET", "/api/sharding/advisor", None).await {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };
    if !args.apply {
        return render_admin_results(top.json, "advisor", results);
    }

    let Some(ref cfg_path) = args.config else {
        return render_err(top.json, "`--apply` requires `-c <PATH>`".to_string());
    };
    let Some(first_ok) = results.iter().find(|r| r.ok && r.body.is_some()) else {
        return render_admin_results(top.json, "advisor", results);
    };
    let parsed: AdvisorJsonBody =
        match serde_json::from_value(first_ok.body.clone().unwrap_or(Value::Null)) {
            Ok(v) => v,
            Err(e) => return render_err(top.json, format!("unexpected advisor payload: {e}")),
        };

    let (mut doc, mut sh) = match load_validated_sharding(cfg_path) {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };

    // Pick top qualifying candidate column per table.
    let mut best_by_table: HashMap<String, CandidateKeyRecommendation> = HashMap::new();
    for c in &parsed.candidate_keys {
        if c.total_hits < args.min_hits || c.single_shard_ratio < args.min_ratio {
            continue;
        }
        let norm_t = normalize_ident(&c.table);
        let replace = best_by_table.get(&norm_t).is_none_or(|cur| {
            c.single_shard_hits > cur.single_shard_hits
                || (c.single_shard_hits == cur.single_shard_hits
                    && c.single_shard_ratio > cur.single_shard_ratio)
        });
        if replace {
            best_by_table.insert(
                norm_t,
                CandidateKeyRecommendation {
                    table: c.table.clone(),
                    column: c.column.clone(),
                    single_shard_hits: c.single_shard_hits,
                    total_hits: c.total_hits,
                    single_shard_ratio: c.single_shard_ratio,
                },
            );
        }
    }

    let mut applied_tables = Vec::new();
    let mut keys: Vec<String> = best_by_table.keys().cloned().collect();
    keys.sort();
    for tnorm in keys {
        let rec = &best_by_table[&tnorm];
        if sh.tables.iter().any(|t| normalize_ident(&t.name) == tnorm) {
            continue;
        }
        sh.tables.push(ShardedTableConfig {
            name: rec.table.clone(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: rec.column.clone(),
                family: KeyFamily::Integer,
            }],
            ..Default::default()
        });
        applied_tables.push(format!("{}:{}", rec.table, rec.column));
    }

    // Apply colocation group links between pairs where one side already belongs to a group.
    let mut applied_colocs = Vec::new();
    for pair in &parsed.colocation_recommendations {
        if pair.co_occurrences == 0 {
            continue;
        }
        let na = normalize_ident(&pair.table_a);
        let nb = normalize_ident(&pair.table_b);
        let ia = sh
            .tables
            .iter()
            .position(|t| normalize_ident(&t.name) == na);
        let ib = sh
            .tables
            .iter()
            .position(|t| normalize_ident(&t.name) == nb);
        if let (Some(ia), Some(ib)) = (ia, ib) {
            if sh.tables[ia].class == TableShardClass::Sharded
                && sh.tables[ib].class == TableShardClass::Sharded
            {
                let grp = sh.tables[ia]
                    .colocation_group
                    .clone()
                    .or_else(|| sh.tables[ib].colocation_group.clone())
                    .unwrap_or_else(|| format!("{na}_g"));
                if sh.tables[ia].colocation_group.is_none()
                    || sh.tables[ib].colocation_group.is_none()
                {
                    sh.tables[ia].colocation_group = Some(grp.clone());
                    sh.tables[ib].colocation_group = Some(grp.clone());
                    applied_colocs.push(format!("{}<->{}@{grp}", pair.table_a, pair.table_b));
                }
            }
        }
    }

    if let Err(e) = write_sharding_into_doc(&mut doc, &sh) {
        return render_err(top.json, e);
    }
    if args.dry_run {
        if let Err(e) = render_validated_toml_str(&doc, Some(cfg_path)) {
            return render_err(top.json, e);
        }
    } else if let Err(e) = write_config_atomic(&doc, cfg_path, Some(cfg_path)) {
        return render_err(top.json, e);
    }

    if top.json {
        return (
            0,
            serde_json::to_string_pretty(&json!({
                "ok": true,
                "dry_run": args.dry_run,
                "config": cfg_path,
                "added_tables": applied_tables,
                "colocations": applied_colocs,
            }))
            .unwrap_or_default(),
        );
    }
    (
        0,
        format!(
            "{}advisor recommendations on {}: added_tables={applied_tables:?}, colocations={applied_colocs:?}",
            if args.dry_run { "[dry-run] " } else { "" },
            cfg_path.display()
        ),
    )
}

async fn execute_apply(top: &ShardArgs, args: &ApplyArgs) -> (i32, String) {
    let (_doc, sh) = match load_validated_sharding(&args.config) {
        Ok(v) => v,
        Err(e) => return render_err(top.json, e),
    };
    if let Err(e) = sh.validate() {
        return render_err(top.json, e.to_string());
    }
    match push_sharding_map(top, &sh).await {
        Ok(res) => render_admin_results(top.json, "apply", res),
        Err(e) => render_err(top.json, e),
    }
}

fn quote_sql_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn parse_audit_tls_mode(raw: &str) -> Result<TlsMode, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "disable" | "off" => Ok(TlsMode::Disable),
        "prefer" => Ok(TlsMode::Prefer),
        "require" => Ok(TlsMode::Require),
        other => Err(format!(
            "unsupported --tls-mode {other:?}; expected disable, prefer, or require"
        )),
    }
}

/// Compute `legacy_v1` vs `strict_v2` slot and shard placement for a single
/// configured table key.
pub fn audit_key_migration(
    table: &str,
    key: &str,
    snap: &ShardMapSnapshot,
) -> Result<HashMigrationEntry, String> {
    audit_key_migration_with_resolved_family(table, key, snap, None)
}

/// Compute `legacy_v1` vs `4.0.0` (`strict_v2` + resolved column family) slot
/// and shard placement for a single configured table key.
///
/// When a hash table key column is configured as `family = "auto"` and
/// `resolved_family` supplies the actual backend column type (for example
/// [`KeyFamily::Text`]), `legacy_slot` uses `(LegacyV1, Auto)` — matching how
/// `3.6.x` routed numeric text literals and text parameters as `Int8` — while
/// `strict_slot` uses `(StrictV2, resolved_family)`.
pub fn audit_key_migration_with_resolved_family(
    table: &str,
    key: &str,
    snap: &ShardMapSnapshot,
    resolved_family: Option<KeyFamily>,
) -> Result<HashMigrationEntry, String> {
    let policy = snap
        .table(table)
        .ok_or_else(|| format!("table {table:?} is not configured in [sharding]"))?;
    if policy.class != TableShardClass::Sharded {
        return Err(format!(
            "table {table:?} is class {:?}; only sharded tables are hashed",
            policy.class
        ));
    }
    if policy.key_columns.len() != 1 {
        return Err(format!(
            "table {table:?} has {} key columns; migrate-hash audits single-column text/auto keys",
            policy.key_columns.len()
        ));
    }
    let col = &policy.key_columns[0];
    let (legacy_family, strict_family) = match (col.family, resolved_family) {
        (KeyFamily::Auto, Some(KeyFamily::Text)) => (KeyFamily::Auto, KeyFamily::Text),
        (KeyFamily::Auto, Some(KeyFamily::Uuid)) => (KeyFamily::Auto, KeyFamily::Uuid),
        (KeyFamily::Auto, Some(other)) => (other, other),
        (fam, _) => (fam, fam),
    };
    let slot_for = |family: KeyFamily, mode: ShardHashMode| -> Result<u16, String> {
        let datum = parse_datum_for_family_with_mode(family, key, mode)
            .map_err(|e| format!("{table}.{}: {e}", col.name))?;
        match policy.function {
            ShardFunction::HdbSlotV1 => hdb_slot_v1(&[datum]).map(|(_, s)| s).map_err(|e| e.to_string()),
            ShardFunction::PgHash => Ok(pg_hash_slot(&[datum])),
            other => Err(format!(
                "table {table:?} uses non-hash function {other:?}; migrate-hash applies to hdb_slot_v1/pg_hash"
            )),
        }
    };
    let legacy_slot = slot_for(legacy_family, ShardHashMode::LegacyV1)?;
    let strict_slot = slot_for(strict_family, ShardHashMode::StrictV2)?;
    let shard_id = |slot: u16| {
        snap.shard_for_slot(slot)
            .and_then(|idx| snap.shards.get(idx))
            .map(|s| s.id.clone())
    };
    let legacy_shard = shard_id(legacy_slot);
    let strict_shard = shard_id(strict_slot);
    let slot_changed = legacy_slot != strict_slot;
    let moved = legacy_shard != strict_shard;
    Ok(HashMigrationEntry {
        table: policy.name.clone(),
        column: col.name.clone(),
        key: key.to_string(),
        legacy_slot,
        legacy_shard,
        strict_slot,
        strict_shard,
        slot_changed,
        moved,
    })
}

/// Render deterministic, commented per-shard move & verification SQL for rows
/// whose owning shard changes from `legacy_v1` to `strict_v2`.
pub fn render_migrate_hash_sql(report: &HashMigrationReport) -> String {
    let mut out = String::new();
    out.push_str("-- HeliosProxy shard migrate-hash (legacy_v1 -> strict_v2)\n");
    out.push_str(&format!(
        "-- Keys checked: {} | Slots changed: {} | Rows moving shards: {}\n",
        report.keys_checked, report.slots_changed, report.rows_to_move
    ));
    out.push_str(
        "-- Review carefully and run under a maintenance window or shard handover hold.\n\n",
    );
    let moving: Vec<&HashMigrationEntry> = report.entries.iter().filter(|e| e.moved).collect();
    if moving.is_empty() {
        out.push_str("-- No rows require cross-shard movement.\n");
        return out;
    }
    for e in moving {
        let from = e.legacy_shard.as_deref().unwrap_or("UNASSIGNED");
        let to = e.strict_shard.as_deref().unwrap_or("UNASSIGNED");
        let lit = quote_sql_string_literal(&e.key);
        let tbl = e
            .table
            .split('.')
            .map(quote_sql_ident)
            .collect::<Vec<_>>()
            .join(".");
        let col = quote_sql_ident(&e.column);
        out.push_str(&format!(
            "-- table={} key={} slot {} -> {} shard {} -> {}\n",
            e.table, e.key, e.legacy_slot, e.strict_slot, from, to
        ));
        out.push_str(&format!(
            "-- [source shard {from}] Verify & export row before delete:\n"
        ));
        out.push_str(&format!("--   SELECT * FROM {tbl} WHERE {col} = {lit};\n"));
        out.push_str(&format!(
            "-- [target shard {to}] Import row inside transaction, then verify:\n"
        ));
        out.push_str(&format!(
            "--   SELECT count(*) FROM {tbl} WHERE {col} = {lit};\n"
        ));
        out.push_str(&format!(
            "-- [source shard {from}] Delete old copy only after target verification:\n"
        ));
        out.push_str(&format!("--   DELETE FROM {tbl} WHERE {col} = {lit};\n\n"));
    }
    out
}

fn qualify_table_sql(name: &str) -> String {
    name.split('.')
        .map(quote_sql_ident)
        .collect::<Vec<_>>()
        .join(".")
}

async fn execute_migrate_hash(top: &ShardArgs, args: &MigrateHashArgs) -> (i32, String) {
    let cfg_path = args.config.to_string_lossy();
    let cfg = match ProxyConfig::from_file(&cfg_path) {
        Ok(c) => c,
        Err(e) => return render_err(top.json, format!("failed to load config: {e}")),
    };
    if !cfg.sharding.enabled || cfg.sharding.shards.is_empty() {
        return render_err(
            top.json,
            "configuration has no enabled [sharding] shards".to_string(),
        );
    }
    let snap = ShardMapSnapshot::from_config(&cfg.sharding);

    let mut target_tables: Vec<&crate::sharding::map::TablePlacement> = snap
        .tables
        .values()
        .filter(|p| {
            p.class == TableShardClass::Sharded
                && matches!(p.function, ShardFunction::HdbSlotV1 | ShardFunction::PgHash)
                && p.key_columns.len() == 1
                && matches!(p.key_columns[0].family, KeyFamily::Text | KeyFamily::Auto)
        })
        .collect();
    target_tables.sort_by(|a, b| a.name.cmp(&b.name));

    if let Some(ref filter) = args.table {
        let want = normalize_ident(filter);
        target_tables.retain(|p| p.name == want || p.name.ends_with(&format!(".{want}")));
        if target_tables.is_empty() {
            return render_err(
                top.json,
                format!("table {filter:?} not found or is not a single-column text/auto hash-sharded table"),
            );
        }
    }

    let mut offline_keys: Vec<String> = args.keys.clone();
    if let Some(ref keys_file) = args.keys_file {
        let content = match fs::read_to_string(keys_file) {
            Ok(c) => c,
            Err(e) => {
                return render_err(
                    top.json,
                    format!("failed to read --keys-file {}: {e}", keys_file.display()),
                )
            }
        };
        for line in content.lines() {
            // Preserve leading/trailing spaces on non-empty lines so padded keys are audited verbatim.
            if !line.is_empty() {
                offline_keys.push(line.to_string());
            }
        }
    }

    if !args.live && offline_keys.is_empty() {
        return render_err(
            top.json,
            "`shard migrate-hash` requires --live or at least one --key / --keys-file entry"
                .to_string(),
        );
    }

    let mut entries = Vec::new();
    let mut tables_checked = Vec::new();
    for policy in &target_tables {
        tables_checked.push(policy.name.clone());
    }

    for policy in &target_tables {
        for k in &offline_keys {
            match audit_key_migration(&policy.name, k, &snap) {
                Ok(entry) => entries.push(entry),
                Err(e) => return render_err(top.json, e),
            }
        }
    }

    let mut resolved_families: HashMap<(String, String), KeyFamily> = HashMap::new();
    let mut offline_auto_int_warning = false;
    if args.live {
        let tls_mode = match parse_audit_tls_mode(&args.tls_mode) {
            Ok(m) => m,
            Err(e) => return render_err(top.json, e),
        };
        let timeout = Duration::from_secs(top.timeout_secs.max(1));
        let user = args
            .user
            .clone()
            .or_else(|| cfg.health.user.clone())
            .unwrap_or_else(|| cfg.topology.user.clone());
        let password = args
            .password
            .clone()
            .or_else(|| std::env::var("PGPASSWORD").ok())
            .or_else(|| cfg.health.password.clone())
            .or_else(|| cfg.topology.password.clone());
        let database = args
            .database
            .clone()
            .or_else(|| cfg.health.database.clone())
            .unwrap_or_else(|| cfg.topology.database.clone());
        let tls_config = default_client_config();

        resolved_families = match crate::sharding::resolve_key_families_from_shards(
            &cfg.sharding,
            None,
            &user,
            password.as_deref(),
            Some(database.as_str()),
            tls_mode,
            tls_config.clone(),
            |addr| cfg.node_tls_sni(addr).map(str::to_string),
            timeout,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => return render_err(top.json, e),
        };

        for shard in &snap.shards {
            let Some((host, port_str)) = shard.primary.rsplit_once(':') else {
                return render_err(
                    top.json,
                    format!(
                        "invalid primary address {:?} on shard {:?}",
                        shard.primary, shard.id
                    ),
                );
            };
            let Ok(port) = port_str.parse::<u16>() else {
                return render_err(
                    top.json,
                    format!(
                        "invalid port in {:?} on shard {:?}",
                        shard.primary, shard.id
                    ),
                );
            };
            let bcfg = BackendConfig {
                host: host.to_string(),
                port,
                user: user.clone(),
                password: password.clone(),
                database: Some(database.clone()),
                application_name: Some("heliosdb-proxy-shard-migrate-hash".into()),
                tls_mode,
                connect_timeout: timeout,
                query_timeout: timeout,
                tls_config: tls_config.clone(),
            };
            let mut client = match BackendClient::connect(&bcfg).await {
                Ok(c) => c,
                Err(e) => {
                    return render_err(
                        top.json,
                        format!(
                            "failed to connect to shard {:?} ({}): {e}",
                            shard.id, shard.primary
                        ),
                    )
                }
            };
            for policy in &target_tables {
                let col = &policy.key_columns[0];
                let resolved_fam = resolved_families
                    .get(&(policy.name.clone(), normalize_ident(&col.name)))
                    .copied();
                let effective_fam = match (col.family, resolved_fam) {
                    (KeyFamily::Auto, Some(f)) => f,
                    (fam, _) => fam,
                };
                let col_q = quote_sql_ident(&col.name);
                let tbl_q = qualify_table_sql(&policy.name);
                let predicate = match (col.family, effective_fam) {
                    (KeyFamily::Auto, KeyFamily::Text) => format!(
                        "{col_q}::text <> btrim({col_q}::text) \
                         OR lower(btrim({col_q}::text)) = 'null' \
                         OR {col_q}::text ~ '^[+-]?[0-9]+$' \
                         OR {col_q}::text ~* '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'"
                    ),
                    (KeyFamily::Text, _) => format!(
                        "{col_q} <> btrim({col_q}) OR lower(btrim({col_q})) = 'null'"
                    ),
                    (KeyFamily::Auto, KeyFamily::Integer) => continue,
                    (KeyFamily::Auto, KeyFamily::Uuid) => format!(
                        "{col_q}::text ~* '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'"
                    ),
                    (KeyFamily::Auto, _) => format!(
                        "{col_q}::text <> btrim({col_q}::text) \
                         OR lower(btrim({col_q}::text)) = 'null' \
                         OR {col_q}::text ~ '^[+-]?[0-9]+$' \
                         OR {col_q}::text ~* '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'"
                    ),
                    _ => continue,
                };
                let sql = format!(
                    "SELECT DISTINCT {col_q}::text FROM {tbl_q} WHERE {col_q} IS NOT NULL AND ({predicate})"
                );
                let res = match client.simple_query(&sql).await {
                    Ok(r) => r,
                    Err(e) => {
                        client.close().await;
                        return render_err(
                            top.json,
                            format!(
                                "failed to scan {}.{} on shard {:?}: {e}",
                                policy.name, col.name, shard.id
                            ),
                        );
                    }
                };
                for row in res.rows {
                    let Some(key_val) = row.first().and_then(|v| v.as_str()) else {
                        continue;
                    };
                    match audit_key_migration_with_resolved_family(
                        &policy.name,
                        key_val,
                        &snap,
                        resolved_fam,
                    ) {
                        Ok(entry) => {
                            if entry.slot_changed || entry.moved {
                                entries.push(entry);
                            }
                        }
                        Err(e) => {
                            client.close().await;
                            return render_err(top.json, e);
                        }
                    }
                }
            }
            client.close().await;
        }
    } else {
        for policy in &target_tables {
            if policy.key_columns[0].family == KeyFamily::Auto
                && offline_keys.iter().any(|k| k.parse::<i64>().is_ok())
            {
                offline_auto_int_warning = true;
            }
        }
    }
    let _ = &resolved_families;

    let keys_checked = entries.len();
    let slots_changed = entries.iter().filter(|e| e.slot_changed).count();
    let rows_to_move = entries.iter().filter(|e| e.moved).count();
    let status = if rows_to_move == 0 && slots_changed == 0 {
        "clean"
    } else {
        "migration_required"
    }
    .to_string();

    let mut report = HashMigrationReport {
        status,
        configured_hash_mode: snap.hash_mode.as_str().to_string(),
        tables_checked,
        keys_checked,
        slots_changed,
        rows_to_move,
        entries,
        emitted_sql_path: None,
    };

    if let Some(ref sql_path) = args.emit_sql {
        let sql_text = render_migrate_hash_sql(&report);
        if let Err(e) = fs::write(sql_path, sql_text) {
            return render_err(
                top.json,
                format!("failed to write --emit-sql {}: {e}", sql_path.display()),
            );
        }
        report.emitted_sql_path = Some(sql_path.display().to_string());
    }

    let exit_code = if report.rows_to_move > 0 { 2 } else { 0 };
    if top.json {
        return (
            exit_code,
            serde_json::to_string_pretty(&report).unwrap_or_default(),
        );
    }
    let mut out = format!(
        "configured hash_mode={} | tables={} | keys_checked={} | slots_changed={} | rows_to_move={}\n",
        report.configured_hash_mode,
        report.tables_checked.join(", "),
        report.keys_checked,
        report.slots_changed,
        report.rows_to_move,
    );
    if report.slots_changed == 0 && report.rows_to_move == 0 {
        out.push_str("CLEAN: no affected keys change slot or shard under strict_v2.");
    } else {
        for e in report.entries.iter().filter(|e| e.slot_changed || e.moved) {
            out.push_str(&format!(
                "  - {}.{} key={:?}: slot {} ({}) -> {} ({}) [moved={}]\n",
                e.table,
                e.column,
                e.key,
                e.legacy_slot,
                e.legacy_shard.as_deref().unwrap_or("UNASSIGNED"),
                e.strict_slot,
                e.strict_shard.as_deref().unwrap_or("UNASSIGNED"),
                e.moved
            ));
        }
    }
    if offline_auto_int_warning {
        out.push_str(
            "\nNOTE: integer-looking key(s) on family = \"auto\" require --live \
             (or explicit family = \"text\") to determine whether the backend column is TEXT or INTEGER.",
        );
    }
    if let Some(ref p) = report.emitted_sql_path {
        out.push_str(&format!("\nSQL written to {p}"));
    }
    (exit_code, out)
}

/// Inspect every configured shard primary to detect rows of unlisted tables (and
/// sequences already advanced) residing on non-home shards.
pub async fn audit_unlisted_shards(
    cfg: &ProxyConfig,
    args: &AuditUnlistedArgs,
    timeout: Duration,
) -> Result<AuditUnlistedReport, String> {
    if !cfg.sharding.enabled || cfg.sharding.shards.is_empty() {
        return Err("configuration has no enabled [sharding] shards".to_string());
    }
    if let Some(ref wanted) = args.home_shard {
        let trimmed = wanted.trim();
        if !trimmed.is_empty() && !cfg.sharding.shards.iter().any(|s| s.id == trimmed) {
            return Err(format!(
                "--home-shard {trimmed:?} does not match any shard in [[sharding.shards]]"
            ));
        }
    }
    let tls_mode = parse_audit_tls_mode(&args.tls_mode)?;
    let snap = ShardMapSnapshot::from_config(&cfg.sharding)
        .with_home_preference(args.home_shard.as_deref());
    let home_idx = snap
        .home_shard
        .ok_or_else(|| "cannot resolve fixed home shard from empty shard list".to_string())?;
    let home_shard_id = snap.shards[home_idx].id.clone();

    let user = args
        .user
        .clone()
        .or_else(|| cfg.health.user.clone())
        .unwrap_or_else(|| cfg.topology.user.clone());
    let password = args
        .password
        .clone()
        .or_else(|| std::env::var("PGPASSWORD").ok())
        .or_else(|| cfg.health.password.clone())
        .or_else(|| cfg.topology.password.clone());
    let database = args
        .database
        .clone()
        .or_else(|| cfg.health.database.clone())
        .unwrap_or_else(|| cfg.topology.database.clone());

    let schemas: Vec<String> = args
        .schemas
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if schemas.is_empty() {
        return Err("--schemas must list at least one schema".to_string());
    }
    let schema_in = schemas
        .iter()
        .map(|s| quote_sql_string_literal(s))
        .collect::<Vec<_>>()
        .join(", ");

    let tables_sql = format!(
        "SELECT n.nspname::text, c.relname::text, GREATEST(c.reltuples::bigint, 0) \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind IN ('r', 'p') AND n.nspname IN ({schema_in}) \
         ORDER BY n.nspname, c.relname"
    );
    let seqs_sql = format!(
        "SELECT n.nspname::text, c.relname::text \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind = 'S' AND n.nspname IN ({schema_in}) \
         ORDER BY n.nspname, c.relname"
    );

    let tls_config = default_client_config();
    // Map `(schema, table) -> (home_rows, non_home_entries)`.
    let mut table_counts: BTreeMap<(String, String), (i64, Vec<NonHomeShardRows>)> =
        BTreeMap::new();
    let mut spread_sequences = Vec::new();
    let mut shards_inspected = Vec::with_capacity(snap.shards.len());

    for (idx, shard) in snap.shards.iter().enumerate() {
        let is_home = idx == home_idx;
        let (host, port_str) = shard.primary.rsplit_once(':').ok_or_else(|| {
            format!(
                "invalid primary address {:?} on shard {:?}",
                shard.primary, shard.id
            )
        })?;
        let port: u16 = port_str.parse().map_err(|_| {
            format!(
                "invalid port in {:?} on shard {:?}",
                shard.primary, shard.id
            )
        })?;
        let bcfg = BackendConfig {
            host: host.to_string(),
            port,
            user: user.clone(),
            password: password.clone(),
            database: Some(database.clone()),
            application_name: Some("heliosdb-proxy-shard-audit".into()),
            tls_mode,
            connect_timeout: timeout,
            query_timeout: timeout,
            tls_config: tls_config.clone(),
        };
        let mut client = BackendClient::connect(&bcfg).await.map_err(|e| {
            format!(
                "failed to connect to shard {:?} ({}): {e}",
                shard.id, shard.primary
            )
        })?;
        shards_inspected.push(shard.id.clone());

        let tbl_res = client.simple_query(&tables_sql).await.map_err(|e| {
            format!(
                "failed to list tables on shard {:?} ({}): {e}",
                shard.id, shard.primary
            )
        })?;
        for row in tbl_res.rows {
            let Some(schema) = row.first().and_then(|v| v.as_str()).map(str::to_string) else {
                continue;
            };
            let Some(table) = row.get(1).and_then(|v| v.as_str()).map(str::to_string) else {
                continue;
            };
            let est_rows = row
                .get(2)
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            let qualified = format!("{schema}.{table}");
            if snap.table(&qualified).is_some() || snap.table(&table).is_some() {
                continue;
            }
            let count = if args.fast_estimates {
                est_rows
            } else {
                let count_sql = format!(
                    "SELECT count(*)::bigint FROM {}.{}",
                    quote_sql_ident(&schema),
                    quote_sql_ident(&table)
                );
                let val = client.query_scalar(&count_sql).await.map_err(|e| {
                    format!(
                        "failed to count rows of {}.{} on shard {:?}: {e}",
                        schema, table, shard.id
                    )
                })?;
                val.as_i64("count")
                    .map_err(|e| format!("invalid count result on shard {:?}: {e}", shard.id))?
                    .unwrap_or(0)
            };
            let entry = table_counts
                .entry((schema, table))
                .or_insert_with(|| (0, Vec::new()));
            if is_home {
                entry.0 = count;
            } else if count > 0 {
                entry.1.push(NonHomeShardRows {
                    shard_id: shard.id.clone(),
                    primary: shard.primary.clone(),
                    rows: count,
                });
            }
        }

        if !is_home {
            if let Ok(seq_res) = client.simple_query(&seqs_sql).await {
                for row in seq_res.rows {
                    let Some(schema) = row.first().and_then(|v| v.as_str()).map(str::to_string)
                    else {
                        continue;
                    };
                    let Some(seq) = row.get(1).and_then(|v| v.as_str()).map(str::to_string) else {
                        continue;
                    };
                    let seq_q = format!(
                        "SELECT last_value::bigint, is_called FROM {}.{}",
                        quote_sql_ident(&schema),
                        quote_sql_ident(&seq)
                    );
                    if let Ok(val_res) = client.simple_query(&seq_q).await {
                        if let Some(srow) = val_res.rows.first() {
                            let is_called = srow
                                .get(1)
                                .and_then(|v| v.as_bool("is_called").ok().flatten())
                                .unwrap_or(false);
                            let last_val = srow
                                .first()
                                .and_then(|v| v.as_i64("last_value").ok().flatten())
                                .unwrap_or(0);
                            if is_called {
                                spread_sequences.push(SpreadUnlistedSequence {
                                    schema,
                                    sequence: seq,
                                    shard_id: shard.id.clone(),
                                    primary: shard.primary.clone(),
                                    last_value: last_val,
                                });
                            }
                        }
                    }
                }
            }
        }
        client.close().await;
    }

    let mut spread_tables = Vec::new();
    let mut clean_unlisted_tables = Vec::new();
    for ((schema, table), (home_rows, non_home_shards)) in table_counts {
        if non_home_shards.is_empty() {
            clean_unlisted_tables.push(format!("{schema}.{table}"));
        } else {
            let total_non_home_rows: i64 = non_home_shards.iter().map(|s| s.rows).sum();
            spread_tables.push(SpreadUnlistedTable {
                schema,
                table,
                home_rows,
                non_home_shards,
                total_non_home_rows,
            });
        }
    }

    let status = if spread_tables.is_empty() && spread_sequences.is_empty() {
        "clean".to_string()
    } else {
        "spread_detected".to_string()
    };
    Ok(AuditUnlistedReport {
        status,
        home_shard: home_shard_id,
        shards_inspected,
        spread_tables,
        clean_unlisted_tables,
        spread_sequences,
    })
}

async fn execute_audit_unlisted(top: &ShardArgs, args: &AuditUnlistedArgs) -> (i32, String) {
    let cfg_path = args.config.to_string_lossy();
    let cfg = match ProxyConfig::from_file(&cfg_path) {
        Ok(c) => c,
        Err(e) => return render_err(top.json, format!("failed to load config: {e}")),
    };
    let timeout = Duration::from_secs(top.timeout_secs.max(1));
    let report = match audit_unlisted_shards(&cfg, args, timeout).await {
        Ok(r) => r,
        Err(e) => return render_err(top.json, e),
    };
    let exit_code = if report.status == "clean" { 0 } else { 2 };
    if top.json {
        return (
            exit_code,
            serde_json::to_string_pretty(&report).unwrap_or_default(),
        );
    }
    let mut out = String::new();
    out.push_str(&format!(
        "Home shard: {} (inspected shards: {})\n",
        report.home_shard,
        report.shards_inspected.join(", ")
    ));
    if report.spread_tables.is_empty() && report.spread_sequences.is_empty() {
        out.push_str(&format!(
            "CLEAN: no rows of unlisted tables or advanced sequences found on non-home shards ({} clean unlisted table(s)).",
            report.clean_unlisted_tables.len()
        ));
        return (0, out);
    }
    if !report.spread_tables.is_empty() {
        out.push_str(&format!(
            "SPREAD DETECTED: {} unlisted table(s) have rows on non-home shards:\n",
            report.spread_tables.len()
        ));
        for t in &report.spread_tables {
            let locs: Vec<String> = t
                .non_home_shards
                .iter()
                .map(|s| format!("{}({})={} rows", s.shard_id, s.primary, s.rows))
                .collect();
            out.push_str(&format!(
                "  - {}.{} (home={}): {}\n",
                t.schema,
                t.table,
                t.home_rows,
                locs.join(", ")
            ));
        }
    }
    if !report.spread_sequences.is_empty() {
        out.push_str(&format!(
            "SEQUENCES ADVANCED ON NON-HOME SHARDS ({}):\n",
            report.spread_sequences.len()
        ));
        for s in &report.spread_sequences {
            out.push_str(&format!(
                "  - {}.{} on {}({}): last_value={}\n",
                s.schema, s.sequence, s.shard_id, s.primary, s.last_value
            ));
        }
    }
    out.push_str(
        "Action: add these tables to [[sharding.tables]] or consolidate non-home rows onto the home shard.",
    );
    (exit_code, out)
}

fn sync_local_move_config(
    cfg_path: &Path,
    from: &str,
    to: &str,
    start_slot: u16,
    end_slot: u16,
) -> Result<(), String> {
    let (mut doc, mut sh) = load_validated_sharding(cfg_path)?;
    let map = ShardMap::from_config(&sh);
    map.move_slot_range(from, to, start_slot, end_slot)?;
    let snap = map.snapshot();
    for s in &mut sh.shards {
        if let Some(&idx) = snap.by_id.get(&s.id) {
            s.slot_ranges = snap.shards[idx].slot_ranges.clone();
            s.authority_epoch = snap.shards[idx].authority_epoch;
        }
    }
    write_sharding_into_doc(&mut doc, &sh)
        .and_then(|()| write_config_atomic(&doc, cfg_path, Some(cfg_path)))
}

async fn execute_handover(top: &ShardArgs, args: &HandoverArgs) -> (i32, String) {
    match &args.op {
        HandoverOp::Prepare {
            from,
            to,
            slots,
            reason,
        } => {
            let (start_slot, end_slot) = match parse_slot_range(slots) {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let payload = json!({
                "action": "prepare_handover",
                "from_shard": from,
                "to_shard": to,
                "start_slot": start_slot,
                "end_slot": end_slot,
                "reason": reason,
            });
            match fanout_admin(top, "POST", "/api/sharding/map", Some(payload)).await {
                Ok(res) => render_admin_results(top.json, "handover.prepare", res),
                Err(e) => render_err(top.json, e),
            }
        }
        HandoverOp::Begin { shard, slots } => {
            let (start_slot, end_slot) = match parse_slot_range(slots) {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let payload = json!({
                "action": "begin_handover",
                "shard_id": shard,
                "start_slot": start_slot,
                "end_slot": end_slot,
            });
            match fanout_admin(top, "POST", "/api/sharding/map", Some(payload)).await {
                Ok(res) => render_admin_results(top.json, "handover.begin", res),
                Err(e) => render_err(top.json, e),
            }
        }
        HandoverOp::Cutover {
            to,
            slots,
            generation,
        } => {
            let (start_slot, end_slot) = match parse_slot_range(slots) {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let payload = json!({
                "action": "cutover_handover",
                "to_shard": to,
                "start_slot": start_slot,
                "end_slot": end_slot,
                "generation": generation,
            });
            match fanout_admin(top, "POST", "/api/sharding/map", Some(payload)).await {
                Ok(res) => render_admin_results(top.json, "handover.cutover", res),
                Err(e) => render_err(top.json, e),
            }
        }
        HandoverOp::Confirm {
            from,
            to,
            slots,
            generation,
            map_version,
            authority_epoch,
            config,
        } => {
            let (start_slot, end_slot) = match parse_slot_range(slots) {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let payload = json!({
                "action": "confirm_handover",
                "to_shard": to,
                "start_slot": start_slot,
                "end_slot": end_slot,
                "generation": generation,
                "version": map_version,
                "authority_epoch": authority_epoch,
            });
            let results = match fanout_admin(top, "POST", "/api/sharding/map", Some(payload)).await
            {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let all_ok = !results.is_empty() && results.iter().all(|r| r.ok);
            if !all_ok {
                return render_admin_results(top.json, "handover.confirm", results);
            }

            if let Some(cfg_path) = config {
                let resolved_from = from.clone().or_else(|| {
                    results.iter().find_map(|r| {
                        r.body
                            .as_ref()
                            .and_then(|b| b.get("from_shard"))
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                    })
                });
                let Some(src) = resolved_from else {
                    return render_err(
                        top.json,
                        "pass --from <shard_id> when syncing -c/--config on handover confirm"
                            .into(),
                    );
                };
                if let Err(e) = sync_local_move_config(cfg_path, &src, to, start_slot, end_slot) {
                    return render_err(top.json, e);
                }
            }

            render_admin_results(top.json, "handover.confirm", results)
        }
        HandoverOp::Abort {
            slots,
            generation,
            reason,
        } => {
            let (start_slot, end_slot) = match parse_slot_range(slots) {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let payload = json!({
                "action": "abort_handover",
                "start_slot": start_slot,
                "end_slot": end_slot,
                "generation": generation,
                "reason": reason,
            });
            match fanout_admin(top, "POST", "/api/sharding/map", Some(payload)).await {
                Ok(res) => render_admin_results(top.json, "handover.abort", res),
                Err(e) => render_err(top.json, e),
            }
        }
        HandoverOp::Status => match fanout_admin(top, "GET", "/api/sharding/status", None).await {
            Ok(res) => render_admin_results(top.json, "handover.status", res),
            Err(e) => render_err(top.json, e),
        },
        HandoverOp::Complete {
            from,
            to,
            slots,
            config,
        } => {
            let (start_slot, end_slot) = match parse_slot_range(slots) {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let payload = json!({
                "action": "complete_move",
                "from_shard": from,
                "to_shard": to,
                "start_slot": start_slot,
                "end_slot": end_slot,
            });
            let results = match fanout_admin(top, "POST", "/api/sharding/map", Some(payload)).await
            {
                Ok(r) => r,
                Err(e) => return render_err(top.json, e),
            };
            let all_ok = !results.is_empty() && results.iter().all(|r| r.ok);
            if !all_ok {
                return render_admin_results(top.json, "handover.complete", results);
            }

            if let Some(cfg_path) = config {
                if let Err(e) = sync_local_move_config(cfg_path, from, to, start_slot, end_slot) {
                    return render_err(top.json, e);
                }
            }

            render_admin_results(top.json, "handover.complete", results)
        }
    }
}

fn render_err(json_out: bool, msg: String) -> (i32, String) {
    if json_out {
        (
            2,
            serde_json::to_string_pretty(&json!({ "ok": false, "error": msg })).unwrap_or(msg),
        )
    } else {
        (2, format!("error: {msg}"))
    }
}

fn render_admin_results(
    json_out: bool,
    label: &str,
    results: Vec<AdminCallResult>,
) -> (i32, String) {
    let all_ok = !results.is_empty() && results.iter().all(|r| r.ok);
    let code = if all_ok { 0 } else { 1 };
    if json_out {
        return (
            code,
            serde_json::to_string_pretty(&json!({
                "ok": all_ok,
                "action": label,
                "endpoints": results,
            }))
            .unwrap_or_default(),
        );
    }
    let out = results
        .iter()
        .map(|r| {
            if r.ok {
                let body_line = r
                    .body
                    .as_ref()
                    .map(|b| serde_json::to_string(b).unwrap_or_default())
                    .unwrap_or_default();
                format!(
                    "{}: ok ({}) {}",
                    r.endpoint,
                    r.status.map(|s| s.to_string()).unwrap_or_default(),
                    body_line
                )
            } else {
                let detail = r
                    .body
                    .as_ref()
                    .and_then(|b| b.get("error").and_then(|v| v.as_str()))
                    .or(r.error.as_deref())
                    .unwrap_or("request failed");
                format!("{}: FAIL ({detail})", r.endpoint)
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    (code, out)
}

/// Dispatch a `heliosdb-proxy shard` command returning `(exit_code, stdout_text)`.
pub async fn execute(args: &ShardArgs) -> (i32, String) {
    match &args.action {
        ShardAction::Init(init) => execute_init(init, args.json).await,
        ShardAction::Wizard(wiz) => {
            let stdin = io::stdin();
            let mut reader = BufReader::new(stdin.lock());
            let mut stderr = io::stderr();
            run_wizard_io(wiz, args.json, &mut reader, &mut stderr).await
        }
        ShardAction::Discover(disc) => execute_discover(disc, args.json).await,
        ShardAction::AddShard(add) => execute_add_shard(args, add).await,
        ShardAction::RemoveShard(rm) => execute_remove_shard(args, rm).await,
        ShardAction::AddTable(add) => execute_add_table(args, add).await,
        ShardAction::RemoveTable(rm) => execute_remove_table(args, rm).await,
        ShardAction::Explain(ex) => execute_explain(ex, args.json),
        ShardAction::WhatIf(wif) => execute_what_if(args, wif).await,
        ShardAction::Status => {
            match fanout_admin(args, "GET", "/api/sharding/status", None).await {
                Ok(res) => render_admin_results(args.json, "status", res),
                Err(e) => render_err(args.json, e),
            }
        }
        ShardAction::Skew => match fanout_admin(args, "GET", "/api/sharding/skew", None).await {
            Ok(res) => render_admin_results(args.json, "skew", res),
            Err(e) => render_err(args.json, e),
        },
        ShardAction::Advisor(adv) => execute_advisor(args, adv).await,
        ShardAction::Apply(app) => execute_apply(args, app).await,
        ShardAction::AuditUnlisted(aud) => execute_audit_unlisted(args, aud).await,
        ShardAction::Handover(ho) => execute_handover(args, ho).await,
        ShardAction::MigrateHash(mh) => execute_migrate_hash(args, mh).await,
    }
}

/// CLI entrypoint called by `main.rs`.
pub async fn run_cli(args: ShardArgs) -> i32 {
    let (code, output) = execute(&args).await;
    if code == 0 {
        println!("{output}");
    } else {
        eprintln!("{output}");
    }
    code
}

// =============================================================================
// Unit Tests (no network/shared-temp dependencies)
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn top_args(action: ShardAction, json: bool) -> ShardArgs {
        ShardArgs {
            admin: "http://127.0.0.1:9090".into(),
            endpoints: None,
            token: None,
            timeout_secs: 5,
            json,
            action,
        }
    }

    #[test]
    fn a_multibyte_explain_text_is_read_like_an_ascii_one() {
        assert_eq!(
            strip_explain_shard_prefix("explain shard SELECT 'é'"),
            "SELECT 'é'"
        );
        for (text, twin) in crate::protocol::multibyte_twins("EXPLAIN SHARD SELECT 1") {
            assert_eq!(
                strip_explain_shard_prefix(&text).len(),
                strip_explain_shard_prefix(&twin).len(),
                "{text}"
            );
        }
    }

    #[test]
    fn slot_partition_covers_16384_without_gaps_or_overlaps() {
        for n in 1usize..=17 {
            let ranges = partition_slots_evenly(n).unwrap();
            assert_eq!(ranges.len(), n);
            assert_eq!(ranges.first().unwrap().0, 0);
            assert_eq!(ranges.last().unwrap().1, (HDB_SLOT_COUNT - 1) as u16);
            let mut total = 0usize;
            for w in ranges.windows(2) {
                assert_eq!(w[0].1 + 1, w[1].0, "gap/overlap for n={n}");
            }
            for &(a, b) in &ranges {
                assert!(a <= b);
                total += (b - a + 1) as usize;
            }
            assert_eq!(total, HDB_SLOT_COUNT as usize);
        }
        assert!(partition_slots_evenly(0).is_err());
    }

    #[test]
    fn node_table_url_and_slot_parsers_cover_shorthands() {
        let s0 = parse_node_spec("db1.internal", 0).unwrap();
        assert_eq!(s0.id, "s0");
        assert_eq!(s0.primary, "db1.internal:5432");

        let s1 = parse_node_spec("eu=10.0.0.1:6432+10.0.0.2+10.0.0.3:5433", 1).unwrap();
        assert_eq!(s1.id, "eu");
        assert_eq!(s1.primary, "10.0.0.1:6432");
        assert_eq!(s1.replicas, vec!["10.0.0.2:5432", "10.0.0.3:5433"]);

        let t1 = parse_table_spec("orders:tenant_id:text@orders_g").unwrap();
        assert_eq!(t1.class, TableShardClass::Sharded);
        assert_eq!(t1.colocation_group.as_deref(), Some("orders_g"));
        assert_eq!(t1.key_columns[0].family, KeyFamily::Text);

        let t2 = parse_table_spec("events:org_id:uuid+event_id:integer").unwrap();
        assert_eq!(t2.key_columns.len(), 2);
        assert_eq!(t2.key_columns[0].family, KeyFamily::Uuid);
        assert_eq!(t2.key_columns[1].family, KeyFamily::Integer);

        assert_eq!(
            parse_table_spec("currencies:reference").unwrap().class,
            TableShardClass::Reference
        );
        assert_eq!(
            parse_table_spec("audit_local:local").unwrap().class,
            TableShardClass::Local
        );
        assert_eq!(infer_key_family_from_col("org_uuid"), KeyFamily::Uuid);
        assert_eq!(infer_key_family_from_col("account_id"), KeyFamily::Integer);
        assert_eq!(
            infer_key_family_from_col("created_at"),
            KeyFamily::Timestamp
        );
        assert_eq!(infer_key_family_from_col("region"), KeyFamily::Text);
        assert_eq!(parse_slot_range("0..8191").unwrap(), (0, 8191));
        assert_eq!(parse_slot_range("8192..=16383").unwrap(), (8192, 16383));

        let url =
            parse_pg_url("postgresql://alice:p%40ss%3A1@[::1]:5433/appdb?sslmode=disable").unwrap();
        assert_eq!(url.user, "alice");
        assert_eq!(url.password.as_deref(), Some("p@ss:1"));
        assert_eq!(url.host, "[::1]");
        assert_eq!(url.port, 5433);
        assert_eq!(url.database.as_deref(), Some("appdb"));
        assert_eq!(url.tls_mode, TlsMode::Disable);
    }

    #[test]
    fn classify_discovered_schema_infers_tenant_colocation_and_reference() {
        let discovered = vec![
            DiscoveredTable {
                schema: "public".into(),
                name: "currencies".into(),
                qualified_name: "public.currencies".into(),
                est_rows: 150,
                columns: vec![DiscoveredColumn {
                    name: "code".into(),
                    pg_type: "text".into(),
                    family: KeyFamily::Text,
                    is_pk: true,
                }],
                foreign_keys: vec![],
            },
            DiscoveredTable {
                schema: "public".into(),
                name: "orders".into(),
                qualified_name: "public.orders".into(),
                est_rows: 500_000,
                columns: vec![
                    DiscoveredColumn {
                        name: "id".into(),
                        pg_type: "bigint".into(),
                        family: KeyFamily::Integer,
                        is_pk: true,
                    },
                    DiscoveredColumn {
                        name: "tenant_id".into(),
                        pg_type: "uuid".into(),
                        family: KeyFamily::Uuid,
                        is_pk: false,
                    },
                ],
                foreign_keys: vec![DiscoveredFk {
                    column: "currency_code".into(),
                    target_schema: "public".into(),
                    target_table: "currencies".into(),
                    target_column: "code".into(),
                }],
            },
            DiscoveredTable {
                schema: "public".into(),
                name: "order_items".into(),
                qualified_name: "public.order_items".into(),
                est_rows: 2_000_000,
                columns: vec![
                    DiscoveredColumn {
                        name: "id".into(),
                        pg_type: "bigint".into(),
                        family: KeyFamily::Integer,
                        is_pk: true,
                    },
                    DiscoveredColumn {
                        name: "order_id".into(),
                        pg_type: "bigint".into(),
                        family: KeyFamily::Integer,
                        is_pk: false,
                    },
                ],
                foreign_keys: vec![DiscoveredFk {
                    column: "order_id".into(),
                    target_schema: "public".into(),
                    target_table: "orders".into(),
                    target_column: "id".into(),
                }],
            },
        ];

        let (tables, _) = classify_discovered_schema(&discovered, None, 1000);
        assert_eq!(tables[0].class, TableShardClass::Reference);
        assert_eq!(tables[1].class, TableShardClass::Sharded);
        assert_eq!(tables[1].key_columns[0].name, "tenant_id");
        assert_eq!(tables[1].key_columns[0].family, KeyFamily::Uuid);
        assert_eq!(tables[2].class, TableShardClass::Sharded);
        assert_eq!(tables[2].colocation_group, tables[1].colocation_group);
    }

    #[tokio::test]
    async fn init_mutate_explain_what_if_and_wizard_roundtrip() {
        let dir = crate::test_tmp::tempdir();
        let cfg_path = dir.path().join("proxy.toml");
        let q_path = dir.path().join("queries.sql");

        // 1. Fresh `shard init`.
        let (code, _) = execute(&top_args(
            ShardAction::Init(InitArgs {
                nodes: vec!["127.0.0.1:5431".into(), "127.0.0.1:5432".into()],
                tables: vec!["orders:tenant_id:text@orders_g".into()],
                reference: vec!["currencies".into()],
                local: vec![],
                from_db: None,
                schema: vec![],
                shard_key: None,
                reference_max_rows: 1000,
                function: ShardFunctionCli::HdbSlotV1,
                keyless_write: KeylessWriteCli::Refuse,
                two_phase_commit: true,
                journal_dir: None,
                listen: "127.0.0.1:6432".into(),
                admin_listen: "127.0.0.1:9090".into(),
                out: cfg_path.clone(),
                in_place: false,
                force: false,
                dry_run: false,
            }),
            false,
        ))
        .await;
        assert_eq!(code, 0);
        let loaded = ProxyConfig::from_file(&cfg_path.to_string_lossy()).unwrap();
        assert!(loaded.sharding.enabled);
        assert_eq!(loaded.sharding.shards.len(), 2);
        assert!(loaded.ignored_keys.is_empty());

        // 2. Add an empty shard (no automatic slot steal), and verify RemoveShard succeeds on empty.
        let (code, _) = execute(&top_args(
            ShardAction::AddShard(AddShardArgs {
                config: cfg_path.clone(),
                primary: "127.0.0.1:5433".into(),
                id: Some("s2".into()),
                replicas: vec![],
                slots: vec![],
                rebalance_bootstrap: false,
                push: false,
            }),
            false,
        ))
        .await;
        assert_eq!(code, 0);
        let after_add = ProxyConfig::from_file(&cfg_path.to_string_lossy()).unwrap();
        assert_eq!(after_add.sharding.shards.len(), 3);
        assert!(after_add.sharding.shards[2].slot_ranges.is_empty());

        // Refuses removing `s0` while it owns slots without `--force-clear-slots`.
        let (refuse_rm, _) = execute(&top_args(
            ShardAction::RemoveShard(RemoveShardArgs {
                config: cfg_path.clone(),
                id: "s0".into(),
                force_clear_slots: false,
                push: false,
            }),
            false,
        ))
        .await;
        assert_eq!(refuse_rm, 2);

        // Removing empty `s2` succeeds cleanly.
        let (ok_rm, _) = execute(&top_args(
            ShardAction::RemoveShard(RemoveShardArgs {
                config: cfg_path.clone(),
                id: "s2".into(),
                force_clear_slots: false,
                push: false,
            }),
            false,
        ))
        .await;
        assert_eq!(ok_rm, 0);

        // 3. Add/Remove table preserving valid config.
        let (code, _) = execute(&top_args(
            ShardAction::AddTable(AddTableArgs {
                config: cfg_path.clone(),
                spec: "order_items:tenant_id:text@orders_g".into(),
                class: None,
                function: None,
                colocation: None,
                keyless_write: None,
                residency_column: None,
                replace: false,
                push: false,
            }),
            false,
        ))
        .await;
        assert_eq!(code, 0);

        let (code, _) = execute(&top_args(
            ShardAction::RemoveTable(RemoveTableArgs {
                config: cfg_path.clone(),
                name: "order_items".into(),
                push: false,
            }),
            false,
        ))
        .await;
        assert_eq!(code, 0);

        // 4. Explain SQL & Explain Table+Key.
        let (code, out_sql) = execute(&top_args(
            ShardAction::Explain(ExplainArgs {
                config: cfg_path.clone(),
                sql: Some("SELECT * FROM orders WHERE tenant_id = 'acme'".into()),
                binds: vec![],
                table: None,
                keys: vec![],
                tenant: None,
                shard_override: None,
            }),
            true,
        ))
        .await;
        assert_eq!(code, 0);
        let parsed: Value = serde_json::from_str(&out_sql).unwrap();
        assert_eq!(parsed["plan"], "single_shard");

        let (code, out_key) = execute(&top_args(
            ShardAction::Explain(ExplainArgs {
                config: cfg_path.clone(),
                sql: None,
                binds: vec![],
                table: Some("orders".into()),
                keys: vec!["acme".into()],
                tenant: None,
                shard_override: None,
            }),
            true,
        ))
        .await;
        assert_eq!(code, 0);
        let key_json: Value = serde_json::from_str(&out_key).unwrap();
        assert_eq!(parsed["slot"], key_json["slot"]);
        assert_eq!(parsed["shard_id"], key_json["shard_id"]);

        // 5. Offline WhatIf replay.
        fs::write(
            &q_path,
            "SELECT * FROM orders WHERE tenant_id = 'acme'\nSELECT * FROM orders\nUPDATE orders SET id = 1\n",
        )
        .unwrap();
        let (code, wif_out) = execute(&top_args(
            ShardAction::WhatIf(WhatIfArgs {
                config: cfg_path.clone(),
                queries: q_path,
                live: false,
            }),
            true,
        ))
        .await;
        assert_eq!(code, 0);
        let wif_json: Value = serde_json::from_str(&wif_out).unwrap();
        assert_eq!(wif_json["report"]["single_shard"], 1);
        assert_eq!(wif_json["report"]["scatter_fanout"], 1);
        assert_eq!(wif_json["report"]["refused"], 1);

        // 6. Wizard prompt flow produces valid config on a new path.
        let wiz_path = dir.path().join("wizard.toml");
        let input = "127.0.0.1:5431,127.0.0.1:5432\npg_hash\n\norders:id:integer\nrefuse\ny\n";
        let mut reader = Cursor::new(input.as_bytes());
        let mut writer = Vec::new();
        let (code, _) = run_wizard_io(
            &WizardArgs {
                out: wiz_path.clone(),
                force: false,
                dry_run: false,
            },
            false,
            &mut reader,
            &mut writer,
        )
        .await;
        assert_eq!(code, 0);
        let wiz_cfg = ProxyConfig::from_file(&wiz_path.to_string_lossy()).unwrap();
        assert_eq!(wiz_cfg.sharding.default_function, ShardFunction::PgHash);
        assert!(wiz_cfg.sharding.two_phase_commit);
    }

    async fn spawn_audit_mock_pg(
        tables: Vec<(String, String, i64)>,
        sequences: Vec<(String, String, i64, bool)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let tables = tables.clone();
                let sequences = sequences.clone();
                tokio::spawn(async move {
                    // Startup handshake (handle SSLRequest if sent).
                    loop {
                        let mut len_buf = [0u8; 4];
                        if sock.read_exact(&mut len_buf).await.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        if sock.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if len == 8 && body == 80877103u32.to_be_bytes() {
                            let _ = sock.write_all(b"N").await;
                            continue;
                        }
                        break;
                    }
                    let _ = sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await;
                    loop {
                        let mut hdr = [0u8; 5];
                        if sock.read_exact(&mut hdr).await.is_err() {
                            break;
                        }
                        let mlen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                        let mut mbuf = vec![0u8; mlen.saturating_sub(4)];
                        if !mbuf.is_empty() && sock.read_exact(&mut mbuf).await.is_err() {
                            break;
                        }
                        if hdr[0] == b'X' {
                            break;
                        }
                        if hdr[0] != b'Q' {
                            continue;
                        }
                        let sql = String::from_utf8_lossy(
                            mbuf.split(|&b| b == 0).next().unwrap_or(&mbuf),
                        )
                        .to_string();
                        let reply = if sql.contains("c.relkind IN ('r', 'p')") {
                            let rows: Vec<Vec<String>> = tables
                                .iter()
                                .map(|(sc, tb, cnt)| vec![sc.clone(), tb.clone(), cnt.to_string()])
                                .collect();
                            encode_mock_rows(&["nspname", "relname", "reltuples"], &rows)
                        } else if sql.contains("c.relkind = 'S'") {
                            let rows: Vec<Vec<String>> = sequences
                                .iter()
                                .map(|(sc, seq, _, _)| vec![sc.clone(), seq.clone()])
                                .collect();
                            encode_mock_rows(&["nspname", "relname"], &rows)
                        } else if sql.starts_with("SELECT count(*)::bigint FROM ") {
                            let cnt = tables
                                .iter()
                                .find(|(sc, tb, _)| sql.contains(&format!("\"{sc}\".\"{tb}\"")))
                                .map(|(_, _, c)| *c)
                                .unwrap_or(0);
                            encode_mock_rows(&["count"], &[vec![cnt.to_string()]])
                        } else if sql.starts_with("SELECT last_value::bigint, is_called FROM ") {
                            let hit = sequences.iter().find(|(sc, seq, _, _)| {
                                sql.contains(&format!("\"{sc}\".\"{seq}\""))
                            });
                            let rows = match hit {
                                Some((_, _, lv, called)) => vec![vec![
                                    lv.to_string(),
                                    if *called { "t" } else { "f" }.to_string(),
                                ]],
                                None => Vec::new(),
                            };
                            encode_mock_rows(&["last_value", "is_called"], &rows)
                        } else {
                            encode_mock_rows(&["ok"], &[vec!["1".into()]])
                        };
                        if sock.write_all(&reply).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (addr, handle)
    }

    fn encode_mock_rows(cols: &[&str], rows: &[Vec<String>]) -> Vec<u8> {
        let mut out = Vec::new();
        // RowDescription ('T')
        let mut rd = Vec::new();
        rd.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for c in cols {
            rd.extend_from_slice(c.as_bytes());
            rd.push(0);
            rd.extend_from_slice(&0i32.to_be_bytes());
            rd.extend_from_slice(&0i16.to_be_bytes());
            rd.extend_from_slice(&25u32.to_be_bytes());
            rd.extend_from_slice(&(-1i16).to_be_bytes());
            rd.extend_from_slice(&(-1i32).to_be_bytes());
            rd.extend_from_slice(&0i16.to_be_bytes());
        }
        out.push(b'T');
        out.extend_from_slice(&((rd.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(&rd);
        for r in rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(r.len() as i16).to_be_bytes());
            for cell in r {
                dr.extend_from_slice(&(cell.len() as i32).to_be_bytes());
                dr.extend_from_slice(cell.as_bytes());
            }
            out.push(b'D');
            out.extend_from_slice(&((dr.len() + 4) as i32).to_be_bytes());
            out.extend_from_slice(&dr);
        }
        let tag = format!("SELECT {}\0", rows.len());
        out.push(b'C');
        out.extend_from_slice(&((tag.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(tag.as_bytes());
        out.extend_from_slice(b"Z\0\0\0\x05I");
        out
    }

    #[tokio::test]
    async fn audit_unlisted_detects_rows_and_sequences_spread_across_non_home_shards() {
        let (addr0, h0) = spawn_audit_mock_pg(
            vec![
                ("public".into(), "items".into(), 50),
                ("public".into(), "settings".into(), 10),
                ("public".into(), "clean_unlisted".into(), 5),
            ],
            vec![("public".into(), "ids".into(), 12, true)],
        )
        .await;
        let (addr1, h1) = spawn_audit_mock_pg(
            vec![
                ("public".into(), "items".into(), 50),
                ("public".into(), "settings".into(), 3),
                ("public".into(), "clean_unlisted".into(), 0),
            ],
            vec![("public".into(), "ids".into(), 4, true)],
        )
        .await;

        let dir = crate::test_tmp::tempdir();
        let cfg_path = dir.path().join("proxy.toml");
        let toml_txt = format!(
            r#"
[[nodes]]
host = "{addr0}"
role = "primary"

[[nodes]]
host = "{addr1}"
role = "primary"

[sharding]
enabled = true

[[sharding.shards]]
id = "s0"
primary = "{addr0}"
slot_ranges = [[0, 8191]]

[[sharding.shards]]
id = "s1"
primary = "{addr1}"
slot_ranges = [[8192, 16383]]

[[sharding.tables]]
name = "items"
class = "sharded"
key_columns = [{{ name = "id", family = "integer" }}]
"#
        );
        fs::write(&cfg_path, toml_txt).unwrap();

        let (code, out) = execute(&top_args(
            ShardAction::AuditUnlisted(AuditUnlistedArgs {
                config: cfg_path.clone(),
                home_shard: None,
                user: Some("postgres".into()),
                password: None,
                database: Some("postgres".into()),
                schemas: "public".into(),
                tls_mode: "disable".into(),
                fast_estimates: false,
            }),
            true,
        ))
        .await;
        assert_eq!(code, 2, "expected exit code 2 when spread detected: {out}");
        let report: AuditUnlistedReport = serde_json::from_str(&out).unwrap();
        assert_eq!(report.status, "spread_detected");
        assert_eq!(report.home_shard, "s0");
        assert_eq!(report.spread_tables.len(), 1);
        assert_eq!(report.spread_tables[0].table, "settings");
        assert_eq!(report.spread_tables[0].home_rows, 10);
        assert_eq!(report.spread_tables[0].total_non_home_rows, 3);
        assert_eq!(report.spread_tables[0].non_home_shards[0].shard_id, "s1");
        assert_eq!(report.clean_unlisted_tables, vec!["public.clean_unlisted"]);
        assert_eq!(report.spread_sequences.len(), 1);
        assert_eq!(report.spread_sequences[0].sequence, "ids");
        assert_eq!(report.spread_sequences[0].shard_id, "s1");

        // Clean cluster returns exit code 0.
        let (addr2, h2) = spawn_audit_mock_pg(
            vec![
                ("public".into(), "items".into(), 50),
                ("public".into(), "settings".into(), 0),
            ],
            vec![("public".into(), "ids".into(), 1, false)],
        )
        .await;
        let cfg_clean = dir.path().join("clean.toml");
        fs::write(
            &cfg_clean,
            format!(
                r#"
[[nodes]]
host = "{addr0}"
role = "primary"
[[nodes]]
host = "{addr2}"
role = "primary"
[sharding]
enabled = true
[[sharding.shards]]
id = "s0"
primary = "{addr0}"
slot_ranges = [[0, 8191]]
[[sharding.shards]]
id = "s1"
primary = "{addr2}"
slot_ranges = [[8192, 16383]]
[[sharding.tables]]
name = "items"
class = "sharded"
key_columns = [{{ name = "id", family = "integer" }}]
"#
            ),
        )
        .unwrap();
        let (code_ok, out_ok) = execute(&top_args(
            ShardAction::AuditUnlisted(AuditUnlistedArgs {
                config: cfg_clean,
                home_shard: None,
                user: Some("postgres".into()),
                password: None,
                database: Some("postgres".into()),
                schemas: "public".into(),
                tls_mode: "disable".into(),
                fast_estimates: false,
            }),
            true,
        ))
        .await;
        assert_eq!(code_ok, 0, "expected clean exit code 0: {out_ok}");

        h0.abort();
        h1.abort();
        h2.abort();
    }

    #[tokio::test]
    async fn migrate_hash_audits_padded_null_uuid_and_clean_keys() {
        let tmp = crate::test_tmp::tempdir();
        let dir = tmp.path();
        let cfg_path = dir.join("proxy.toml");
        let sql_path = dir.join("migrate.sql");
        fs::write(
            &cfg_path,
            r#"
listen_address = "127.0.0.1:6432"
[[nodes]]
host = "127.0.0.1"
port = 5431
role = "primary"
[sharding]
enabled = true
[[sharding.shards]]
id = "s0"
primary = "127.0.0.1:5431"
slot_ranges = [[0, 8191]]
[[sharding.shards]]
id = "s1"
primary = "127.0.0.1:5432"
slot_ranges = [[8192, 16383]]
[[sharding.tables]]
name = "people"
class = "sharded"
key_columns = [{ name = "k", family = "text" }]
[[sharding.tables]]
name = "autos"
class = "sharded"
key_columns = [{ name = "id", family = "auto" }]
"#,
        )
        .unwrap();

        let cfg = ProxyConfig::from_file(cfg_path.to_str().unwrap()).unwrap();
        let snap = ShardMapSnapshot::from_config(&cfg.sharding);
        assert_eq!(snap.hash_mode, ShardHashMode::StrictV2);

        // Clean key has identical placement.
        let clean = audit_key_migration("people", "alice", &snap).unwrap();
        assert!(!clean.slot_changed && !clean.moved);

        // Padded text, literal "null", and canonical UUID in `auto` column all change slots.
        let padded = audit_key_migration("people", " s1", &snap).unwrap();
        assert!(padded.slot_changed);

        let lit_null = audit_key_migration("people", "null", &snap).unwrap();
        assert!(lit_null.slot_changed);

        let uuid_key = "123e4567-e89b-12d3-a456-426614174000";
        let auto_uuid = audit_key_migration("autos", uuid_key, &snap).unwrap();
        assert!(auto_uuid.slot_changed);

        // Resolved TEXT column left on family = "auto": numeric text key "42"
        // changes slot from Int8(42) (legacy_v1/auto) to Text("42") (4.0.0/text).
        let auto_text_num =
            audit_key_migration_with_resolved_family("autos", "42", &snap, Some(KeyFamily::Text))
                .unwrap();
        assert!(
            auto_text_num.slot_changed,
            "numeric string on auto->text must be flagged"
        );
        // Resolved INTEGER column left on family = "auto": integer key "42" stays clean.
        let auto_int_num = audit_key_migration_with_resolved_family(
            "autos",
            "42",
            &snap,
            Some(KeyFamily::Integer),
        )
        .unwrap();
        assert!(
            !auto_int_num.slot_changed && !auto_int_num.moved,
            "integer column on auto->integer keeps Int8(42) slot"
        );
        // Resolved UUID column left on family = "auto": canonical UUID changes slot from Text to Uuid.
        let auto_uuid_resolved = audit_key_migration_with_resolved_family(
            "autos",
            uuid_key,
            &snap,
            Some(KeyFamily::Uuid),
        )
        .unwrap();
        assert!(auto_uuid_resolved.slot_changed);

        // CLI JSON + `--emit-sql` check for clean-only key -> exit 0.
        let (code_clean, out_clean) = execute(&top_args(
            ShardAction::MigrateHash(MigrateHashArgs {
                config: cfg_path.clone(),
                table: Some("people".into()),
                keys: vec!["alice".into()],
                keys_file: None,
                live: false,
                emit_sql: None,
                user: None,
                password: None,
                database: None,
                tls_mode: "disable".into(),
            }),
            true,
        ))
        .await;
        assert_eq!(code_clean, 0, "{out_clean}");
        let j_clean: Value = serde_json::from_str(&out_clean).unwrap();
        assert_eq!(j_clean["status"], "clean");
        assert_eq!(j_clean["rows_to_move"], 0);
        assert_eq!(j_clean["configured_hash_mode"], "strict_v2");

        // Find a padded key that crosses from one shard to the other and verify exit 2 + SQL emission.
        let crossing = (0..500)
            .map(|n| format!(" s{n}"))
            .find(|k| audit_key_migration("people", k, &snap).unwrap().moved)
            .expect("expected a padded key crossing shards");
        let (code_move, out_move) = execute(&top_args(
            ShardAction::MigrateHash(MigrateHashArgs {
                config: cfg_path.clone(),
                table: Some("people".into()),
                keys: vec!["alice".into(), crossing.clone(), "null".into()],
                keys_file: None,
                live: false,
                emit_sql: Some(sql_path.clone()),
                user: None,
                password: None,
                database: None,
                tls_mode: "disable".into(),
            }),
            true,
        ))
        .await;
        assert_eq!(code_move, 2, "{out_move}");
        let j_move: Value = serde_json::from_str(&out_move).unwrap();
        assert_eq!(j_move["status"], "migration_required");
        assert!(j_move["rows_to_move"].as_u64().unwrap() >= 1);
        let emitted = fs::read_to_string(&sql_path).unwrap();
        assert!(emitted.contains("migrate-hash (legacy_v1 -> strict_v2)"));
        assert!(emitted.contains(&crossing));
        assert!(emitted.contains("DELETE FROM"));

        // Verify `shard explain --table` respects configured `hash_mode = "legacy_v1"` too.
        let cfg_legacy = dir.join("legacy.toml");
        fs::write(
            &cfg_legacy,
            r#"
listen_address = "127.0.0.1:6432"
[[nodes]]
host = "127.0.0.1"
port = 5431
role = "primary"
[sharding]
enabled = true
hash_mode = "legacy_v1"
[[sharding.shards]]
id = "s0"
primary = "127.0.0.1:5431"
slot_ranges = [[0, 16383]]
[[sharding.tables]]
name = "people"
class = "sharded"
key_columns = [{ name = "k", family = "text" }]
"#,
        )
        .unwrap();
        let (c_exp, o_exp) = execute(&top_args(
            ShardAction::Explain(ExplainArgs {
                config: cfg_legacy,
                sql: None,
                table: Some("people".into()),
                keys: vec!["null".into()],
                binds: Vec::new(),
                shard_override: None,
                tenant: None,
            }),
            true,
        ))
        .await;
        assert_eq!(c_exp, 0, "{o_exp}");
        let j_exp: Value = serde_json::from_str(&o_exp).unwrap();
        let null_slot = hdb_slot_v1(&[KeyDatum::Null]).unwrap().1;
        assert_eq!(j_exp["slot"].as_u64(), Some(u64::from(null_slot)));
    }
}
