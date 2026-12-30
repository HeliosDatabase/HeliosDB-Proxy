//! Versioned shard map, Nano `hdb_*` identity tracking, and `HD001`/`HD002`/`HD003` handling (`PX-W09` `S1`, `S4`).

use crate::config::{
    KeyFamily, KeylessWritePolicy, ShardFunction, ShardGroupConfig, ShardKeyColumn,
    ShardedTableConfig, ShardingConfig, TableShardClass,
};
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use super::hash::{ShardHashMode, HDB_SLOT_COUNT};

fn default_true() -> bool {
    true
}

/// Sentinel slot owner indicating no shard owns this slot (`16384` virtual slots).
pub const UNASSIGNED_SHARD: u16 = u16::MAX;

/// Runtime descriptor for a logical shard group (`D-01` `ShardAuthority`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardGroupState {
    pub id: String,
    pub primary: String,
    pub replicas: Vec<String>,
    pub slot_ranges: Vec<(u16, u16)>,
    pub list_values: Vec<String>,
    pub range_bounds: Option<(String, String)>,
    pub region: Option<String>,
    pub tenants: Vec<String>,
    pub schemas: Vec<String>,
    pub authority_epoch: u64,
    pub writable: bool,
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub is_nano: bool,
    #[serde(default = "default_true")]
    pub supports_2pc: bool,
    #[serde(default)]
    pub server_version: Option<String>,
}

impl From<&ShardGroupConfig> for ShardGroupState {
    fn from(c: &ShardGroupConfig) -> Self {
        Self {
            id: c.id.clone(),
            primary: c.primary.clone(),
            replicas: c.replicas.clone(),
            slot_ranges: c.slot_ranges.clone(),
            list_values: c.list_values.clone(),
            range_bounds: c.range_bounds.clone(),
            region: c.region.clone(),
            tenants: c.tenants.clone(),
            schemas: c.schemas.clone(),
            authority_epoch: c.authority_epoch.max(1),
            writable: true,
            capabilities: Vec::new(),
            is_nano: false,
            supports_2pc: true,
            server_version: None,
        }
    }
}

/// Normalized table placement policy compiled from config / backend `hdb_shard_keys`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TablePlacement {
    pub name: String,
    pub class: TableShardClass,
    pub key_columns: Vec<ShardKeyColumn>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    pub function: ShardFunction,
    pub keyless_write: KeylessWritePolicy,
    pub colocation_group: Option<String>,
    pub residency_column: Option<String>,
}

impl TablePlacement {
    pub fn from_config(
        t: &ShardedTableConfig,
        default_fn: ShardFunction,
        default_kw: KeylessWritePolicy,
    ) -> Self {
        let function = t.function.unwrap_or(default_fn);
        let key_columns = t
            .key_columns
            .iter()
            .map(|kc| {
                let mut kc = kc.clone();
                if kc.family == KeyFamily::Auto
                    && matches!(
                        function,
                        ShardFunction::Tenant
                            | ShardFunction::List
                            | ShardFunction::Range
                            | ShardFunction::Schema
                    )
                {
                    kc.family = KeyFamily::Text;
                }
                kc
            })
            .collect();
        let columns = t
            .columns
            .iter()
            .map(|c| normalize_ident(c))
            .filter(|c| !c.is_empty())
            .collect();
        Self {
            name: normalize_ident(&t.name),
            class: t.class,
            key_columns,
            columns,
            function,
            keyless_write: t.keyless_write.unwrap_or(default_kw),
            colocation_group: t.colocation_group.as_ref().map(|s| s.to_ascii_lowercase()),
            residency_column: t.residency_column.as_ref().map(|s| normalize_ident(s)),
        }
    }
}

/// Normalize schema-qualified or quoted SQL table/column identifiers into lowercase unquoted form.
pub fn normalize_ident(raw: &str) -> String {
    let stripped = raw.trim();
    let base = if let Some((_schema, tbl)) = stripped.rsplit_once('.') {
        tbl
    } else {
        stripped
    };
    base.trim().trim_matches('"').to_ascii_lowercase()
}

/// Normalize optional schema name out of `schema.table` (or `None`).
pub fn extract_schema_name(raw: &str) -> Option<String> {
    let (schema, _tbl) = raw.trim().split_once('.')?;
    let clean = schema.trim().trim_matches('"').to_ascii_lowercase();
    (!clean.is_empty()).then_some(clean)
}

/// Immutable point-in-time snapshot of shard ownership and table placement rules.
#[derive(Debug, Clone)]
pub struct ShardMapSnapshot {
    pub version: u64,
    pub cluster_id: Option<String>,
    pub shards: Vec<ShardGroupState>,
    pub by_id: HashMap<String, usize>,
    pub addr_to_shard: HashMap<String, usize>,
    pub slot_owner: Box<[u16; HDB_SLOT_COUNT as usize]>,
    pub list_map: HashMap<String, usize>,
    pub tenant_map: HashMap<String, usize>,
    pub schema_map: HashMap<String, usize>,
    pub region_shards: HashMap<String, Vec<usize>>,
    pub tables: HashMap<String, TablePlacement>,
    pub handover_ranges: Vec<(String, u16, u16)>,
    pub hash_mode: ShardHashMode,
    /// Index of the fixed home shard: every table that `[[sharding.tables]]`
    /// does not list, every sequence and every advisory lock lives there.
    /// The configured home shard when one is set and known, otherwise the
    /// shard with the lowest id (natural order, so `s2` comes before `s10`).
    /// `None` only without shards.
    pub home_shard: Option<usize>,
}

/// Order of shard ids for the default home shard: a common text prefix,
/// then the number at the end compared as a number (`s2` < `s10`), then the
/// whole id.
fn natural_id_key(id: &str) -> (&str, u128, &str) {
    let digits = id.bytes().rev().take_while(u8::is_ascii_digit).count();
    let (prefix, number) = id.split_at(id.len() - digits);
    (prefix, number.parse().unwrap_or(u128::MAX), id)
}

/// The fixed home shard among `shards`: `preferred` when it names one of
/// them, otherwise the one with the lowest id.
pub fn pick_home_shard(shards: &[ShardGroupState], preferred: Option<&str>) -> Option<usize> {
    if let Some(want) = preferred.map(str::trim).filter(|w| !w.is_empty()) {
        if let Some(idx) = shards.iter().position(|s| s.id == want) {
            return Some(idx);
        }
    }
    shards
        .iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| natural_id_key(&a.id).cmp(&natural_id_key(&b.id)))
        .map(|(idx, _)| idx)
}

impl ShardMapSnapshot {
    pub fn compile(
        version: u64,
        cluster_id: Option<String>,
        shards: Vec<ShardGroupState>,
        tables: HashMap<String, TablePlacement>,
        handover_ranges: Vec<(String, u16, u16)>,
    ) -> Self {
        Self::compile_with_hash_mode(
            version,
            cluster_id,
            shards,
            tables,
            handover_ranges,
            ShardHashMode::default(),
        )
    }

    pub fn compile_with_hash_mode(
        version: u64,
        cluster_id: Option<String>,
        shards: Vec<ShardGroupState>,
        tables: HashMap<String, TablePlacement>,
        handover_ranges: Vec<(String, u16, u16)>,
        hash_mode: ShardHashMode,
    ) -> Self {
        let mut by_id = HashMap::with_capacity(shards.len());
        let mut addr_to_shard = HashMap::with_capacity(shards.len() * 2);
        let mut slot_owner = Box::new([UNASSIGNED_SHARD; HDB_SLOT_COUNT as usize]);
        let mut list_map = HashMap::new();
        let mut tenant_map = HashMap::new();
        let mut schema_map = HashMap::new();
        let mut region_shards: HashMap<String, Vec<usize>> = HashMap::new();

        for (idx, shard) in shards.iter().enumerate() {
            by_id.insert(shard.id.clone(), idx);
            addr_to_shard.insert(shard.primary.clone(), idx);
            for rep in &shard.replicas {
                addr_to_shard.insert(rep.clone(), idx);
            }
            for &(start, end) in &shard.slot_ranges {
                let hi = end.min((HDB_SLOT_COUNT - 1) as u16);
                for slot in start..=hi {
                    slot_owner[slot as usize] = idx as u16;
                }
            }
            for v in &shard.list_values {
                list_map.insert(v.trim().to_ascii_lowercase(), idx);
            }
            for t in &shard.tenants {
                tenant_map.insert(t.trim().to_string(), idx);
            }
            for sc in &shard.schemas {
                schema_map.insert(sc.trim().to_ascii_lowercase(), idx);
            }
            if let Some(reg) = &shard.region {
                region_shards
                    .entry(reg.trim().to_ascii_lowercase())
                    .or_default()
                    .push(idx);
            }
        }

        let home_shard = pick_home_shard(&shards, None);
        // If shards exist with empty slot_ranges and list/range/schema/tenant wasn't exclusively
        // partitioning them, also leave unassigned slots detectable cleanly; callers check `owner`.
        Self {
            home_shard,
            version,
            cluster_id,
            shards,
            by_id,
            addr_to_shard,
            slot_owner,
            list_map,
            tenant_map,
            schema_map,
            region_shards,
            tables,
            handover_ranges,
            hash_mode,
        }
    }

    pub fn from_config(cfg: &ShardingConfig) -> Self {
        let shards: Vec<ShardGroupState> = cfg.shards.iter().map(ShardGroupState::from).collect();
        let mut tables = HashMap::with_capacity(cfg.tables.len());
        for t in &cfg.tables {
            let p = TablePlacement::from_config(t, cfg.default_function, cfg.keyless_write);
            tables.insert(p.name.clone(), p);
        }
        Self::compile_with_hash_mode(1, None, shards, tables, Vec::new(), cfg.hash_mode)
    }

    /// The same snapshot with the home shard chosen by `preferred` (a shard
    /// id; `None` or an unknown id: the shard with the lowest id).
    pub fn with_home_preference(mut self, preferred: Option<&str>) -> Self {
        self.home_shard = pick_home_shard(&self.shards, preferred);
        self
    }

    /// The home shard's state, if there is a shard.
    pub fn home(&self) -> Option<&ShardGroupState> {
        self.home_shard.and_then(|idx| self.shards.get(idx))
    }

    /// Resolve a hash slot `0..16384` into shard index.
    #[inline]
    pub fn shard_for_slot(&self, slot: u16) -> Option<usize> {
        let owner = *self.slot_owner.get(slot as usize)?;
        if owner == UNASSIGNED_SHARD {
            None
        } else {
            Some(owner as usize)
        }
    }

    /// Resolve lexicographic range key against shard `range_bounds = Some((incl_start, excl_end))`.
    pub fn shard_for_range_key(&self, key: &str) -> Option<usize> {
        let k = key.trim();
        for (idx, shard) in self.shards.iter().enumerate() {
            if let Some((start, end)) = &shard.range_bounds {
                if !start.is_empty() && k < start.as_str() {
                    continue;
                }
                if !end.is_empty() && k >= end.as_str() {
                    continue;
                }
                return Some(idx);
            }
        }
        None
    }

    /// Whether a slot falls in an active database-driven S4 handover hold range.
    pub fn slot_in_handover(&self, slot: u16) -> Option<&str> {
        self.handover_ranges
            .iter()
            .find(|(_, s, e)| slot >= *s && slot <= *e)
            .map(|(id, _, _)| id.as_str())
    }

    /// Lookup table placement policy (`None` if unconfigured table).
    /// Avoids allocating when `raw_name` is already normalized lowercase unquoted.
    #[inline]
    pub fn table(&self, raw_name: &str) -> Option<&TablePlacement> {
        let trimmed = raw_name.trim();
        if !trimmed.contains(['.', '"']) && !trimmed.bytes().any(|b| b.is_ascii_uppercase()) {
            return self.tables.get(trimmed);
        }
        self.tables.get(&normalize_ident(trimmed))
    }

    /// True if all sharded tables share identical colocation or only 1 table / reference tables participate.
    pub fn check_colocated_join(&self, tables: &[String]) -> Result<(), (String, String, String)> {
        let mut first_group: Option<(String, String)> = None;
        let mut prev_sharded_without_group: Option<String> = None;
        for raw in tables {
            let norm = normalize_ident(raw);
            let Some(policy) = self.tables.get(&norm) else {
                continue;
            };
            if policy.class != TableShardClass::Sharded {
                continue;
            }
            match &policy.colocation_group {
                Some(grp) => {
                    if let Some(other) = &prev_sharded_without_group {
                        return Err((
                            other.clone(),
                            policy.name.clone(),
                            format!("table {other:?} has no colocation_group while {norm:?} is in {grp:?}"),
                        ));
                    }
                    match &first_group {
                        Some((g0, t0)) if g0 != grp => {
                            return Err((
                                t0.clone(),
                                policy.name.clone(),
                                format!(
                                    "cross-shard non-colocated join between {t0:?} (group {g0:?}) and {norm:?} (group {grp:?})"
                                ),
                            ));
                        }
                        None => first_group = Some((grp.clone(), policy.name.clone())),
                        _ => {}
                    }
                }
                None => {
                    if let Some((_, t0)) = &first_group {
                        return Err((
                            t0.clone(),
                            policy.name.clone(),
                            format!(
                                "cross-shard join between colocated table {t0:?} and standalone table {norm:?}"
                            ),
                        ));
                    }
                    if let Some(prev) = &prev_sharded_without_group {
                        if prev != &policy.name {
                            return Err((
                                prev.clone(),
                                policy.name.clone(),
                                format!(
                                    "cross-shard join between {prev:?} and {norm:?} without matching colocation_group"
                                ),
                            ));
                        }
                    } else {
                        prev_sharded_without_group = Some(policy.name.clone());
                    }
                }
            }
        }
        Ok(())
    }
}

/// Reason token extracted from Nano `HD001` `DETAIL` or message (`S4` handover awareness).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Hd001Reason {
    NotOwned,
    Handover,
    Importing,
    Exporting,
    Retained,
    MapUnset,
    MapUnconfirmed,
}

impl Hd001Reason {
    /// Lowercase wire token matching Nano `HD001` `DETAIL` `reason=...`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotOwned => "not_owned",
            Self::Handover => "handover",
            Self::Importing => "importing",
            Self::Exporting => "exporting",
            Self::Retained => "retained",
            Self::MapUnset => "map_unset",
            Self::MapUnconfirmed => "map_unconfirmed",
        }
    }

    /// True when the refusal indicates an active in-flight slot migration
    /// (`handover`, `importing`, or `exporting`) where holding and retrying is appropriate.
    #[inline]
    pub fn is_transient_handover(self) -> bool {
        matches!(self, Self::Handover | Self::Importing | Self::Exporting)
    }
}

/// Pre-validated slot-range move snapshot computed before persisting a handover
/// finalization barrier.
#[derive(Debug, Clone)]
pub struct PlannedSlotMove {
    pub from_shard: String,
    pub to_shard: String,
    pub start: u16,
    pub end: u16,
    pub next_version: u64,
    pub next_epoch: u64,
    pub shard_slots: BTreeMap<String, Vec<(u16, u16)>>,
    pub shard_epochs: BTreeMap<String, u64>,
}

/// Parsed `HD001` / `HD002` / `HD003` backend error payload (`ErrorResponse` fields).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardBackendError {
    SlotRefused {
        slot: Option<u16>,
        shard_map_version: Option<u64>,
        reason: Hd001Reason,
        table: Option<String>,
        detail: String,
    },
    PinMismatch {
        shard_map_version: Option<u64>,
        authority_epoch: Option<u64>,
        detail: String,
    },
    ReferenceBroadcastRequired {
        reference_version: Option<u64>,
        table: Option<String>,
        detail: String,
    },
}

/// Live Nano/PG node identity learned from startup/async `ParameterStatus` `hdb_*`.
#[derive(Debug)]
pub struct NodeIdentityAtomic {
    pub authority_epoch: AtomicU64,
    pub shard_map_version: AtomicU64,
    pub writable: AtomicBool,
    pub is_nano: AtomicBool,
    pub supports_2pc: AtomicBool,
    pub move_holds_observed: AtomicU64,
}

impl Default for NodeIdentityAtomic {
    fn default() -> Self {
        Self {
            authority_epoch: AtomicU64::new(0),
            shard_map_version: AtomicU64::new(0),
            writable: AtomicBool::new(true),
            is_nano: AtomicBool::new(false),
            supports_2pc: AtomicBool::new(true),
            move_holds_observed: AtomicU64::new(0),
        }
    }
}

/// Atomic shard map holder shared across sessions and admin endpoints.
pub struct ShardMap {
    current: ArcSwap<ShardMapSnapshot>,
    serialize_update: parking_lot::Mutex<()>,
    default_fn: ShardFunction,
    default_kw: KeylessWritePolicy,
    node_identities: dashmap::DashMap<String, Arc<NodeIdentityAtomic>>,
    /// Configured home shard id (`None`: the shard with the lowest id).
    home_pref: parking_lot::RwLock<Option<String>>,
}

impl ShardMap {
    pub fn from_config(cfg: &ShardingConfig) -> Self {
        let snap = ShardMapSnapshot::from_config(cfg);
        Self {
            current: ArcSwap::from_pointee(snap),
            serialize_update: parking_lot::Mutex::new(()),
            default_fn: cfg.default_function,
            default_kw: cfg.keyless_write,
            node_identities: dashmap::DashMap::new(),
            home_pref: parking_lot::RwLock::new(None),
        }
    }

    /// Store `next` as the current snapshot, with the configured home shard.
    /// Callers hold `serialize_update`.
    fn publish(&self, next: ShardMapSnapshot) {
        let preferred = self.home_pref.read().clone();
        self.current
            .store(Arc::new(next.with_home_preference(preferred.as_deref())));
    }

    /// Choose the fixed home shard for unlisted tables, sequences and
    /// advisory locks by its id (`None`: the shard with the lowest id).
    /// Returns an error, and changes nothing, for an id that names no shard.
    pub fn set_home_shard(&self, shard_id: Option<&str>) -> Result<(), String> {
        let _g = self.serialize_update.lock();
        let snap = self.current.load_full();
        let wanted = shard_id.map(str::trim).filter(|id| !id.is_empty());
        if let Some(id) = wanted {
            if !snap.by_id.contains_key(id) {
                return Err(format!("home shard {id:?} is not a configured shard"));
            }
        }
        *self.home_pref.write() = wanted.map(str::to_string);
        self.publish((*snap).clone());
        Ok(())
    }

    /// The configured home shard id, if one was set.
    pub fn home_shard_preference(&self) -> Option<String> {
        self.home_pref.read().clone()
    }

    /// Make `new_primary`, one of the standbys of shard `shard_id`, its
    /// primary after a promotion: the old primary becomes a member of the
    /// shard's standbys (the replication monitor keeps it away from reads and
    /// writes until it follows the new timeline), the shard's authority epoch
    /// rises to at least `min_epoch` and above its current value, and the map
    /// version rises. Returns the new map version. Members of another shard
    /// are refused: a shard never takes over another shard's node.
    pub fn promote_shard_primary(
        &self,
        shard_id: &str,
        new_primary: &str,
        min_epoch: u64,
    ) -> Result<u64, String> {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let Some(&idx) = snap.by_id.get(shard_id) else {
            return Err(format!("unknown shard {shard_id:?}"));
        };
        let cur = &snap.shards[idx];
        if cur.primary == new_primary {
            return Ok(snap.version);
        }
        let Some(pos) = cur.replicas.iter().position(|r| r == new_primary) else {
            return Err(format!(
                "{new_primary} is not a standby of shard {shard_id:?}; a shard is never served by \
                 another shard's node"
            ));
        };
        let mut shards = snap.shards.clone();
        let shard = &mut shards[idx];
        let old_primary = std::mem::replace(&mut shard.primary, new_primary.to_string());
        shard.replicas[pos] = old_primary;
        shard.authority_epoch = min_epoch.max(shard.authority_epoch.saturating_add(1));
        shard.writable = true;
        let version = snap.version + 1;
        let next = ShardMapSnapshot::compile_with_hash_mode(
            version,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
        Ok(version)
    }

    /// Mark shard `shard_id` as not accepting writes (`false`) or accepting
    /// them again (`true`), for example while two of its nodes claim to be
    /// the primary and no timeline decides between them. Returns the map
    /// version.
    pub fn set_shard_writable_by_id(&self, shard_id: &str, writable: bool) -> Option<u64> {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let idx = *snap.by_id.get(shard_id)?;
        if snap.shards[idx].writable == writable {
            return Some(snap.version);
        }
        let mut shards = snap.shards.clone();
        shards[idx].writable = writable;
        let version = snap.version + 1;
        let next = ShardMapSnapshot::compile_with_hash_mode(
            version,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
        Some(version)
    }

    #[inline]
    pub fn snapshot(&self) -> Arc<ShardMapSnapshot> {
        self.current.load_full()
    }

    pub fn version(&self) -> u64 {
        self.current.load().version
    }

    /// Active shard key canonicalization mode on the current snapshot.
    #[inline]
    pub fn hash_mode(&self) -> ShardHashMode {
        self.current.load().hash_mode
    }

    /// Atomically switch the shard key canonicalization mode (`LegacyV1` or `StrictV2`).
    pub fn set_hash_mode(&self, mode: ShardHashMode) {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        if snap.hash_mode == mode {
            return;
        }
        let next = ShardMapSnapshot::compile_with_hash_mode(
            snap.version,
            snap.cluster_id.clone(),
            snap.shards.clone(),
            snap.tables.clone(),
            snap.handover_ranges.clone(),
            mode,
        );
        self.publish(next);
    }

    /// Whether `node_addr` is currently writable according to observed `hdb_writable`
    /// (`true` when never observed as `off`/`false`).
    pub fn is_node_writable(&self, node_addr: &str) -> bool {
        self.node_identities
            .get(node_addr)
            .map(|id| id.writable.load(Ordering::Acquire))
            .unwrap_or(true)
    }

    /// True when any shard in the current snapshot has been identified as HeliosDB-Nano.
    pub fn any_nano_shards(&self) -> bool {
        self.snapshot().shards.iter().any(|s| s.is_nano)
    }

    /// Observe Nano `hdb_*` or `server_version` startup/async `ParameterStatus` updates
    /// without locking the unsharded hot path.
    pub fn observe_parameter_status(&self, node_addr: &str, name: &str, value: &str) {
        let lower = name.trim().to_ascii_lowercase();
        let is_hdb = lower.starts_with("hdb_");
        let is_sv = lower == "server_version";
        if !is_hdb && !is_sv {
            return;
        }
        let id = self
            .node_identities
            .entry(node_addr.to_string())
            .or_default()
            .clone();

        if is_sv {
            let trimmed = value.trim();
            let nano_detected = crate::protocol::contains_ci(trimmed, "heliosdb");
            if nano_detected {
                id.is_nano.store(true, Ordering::Release);
                let has_2pc = id.supports_2pc.load(Ordering::Acquire)
                    && self
                        .snapshot()
                        .addr_to_shard
                        .get(node_addr)
                        .and_then(|&idx| self.snapshot().shards.get(idx).cloned())
                        .is_some_and(|s| {
                            s.capabilities.iter().any(|c| c.eq_ignore_ascii_case("2pc"))
                        });
                id.supports_2pc.store(has_2pc, Ordering::Release);
            }
            self.update_shard_backend_meta(
                node_addr,
                Some(trimmed.to_string()),
                nano_detected.then_some(true),
                None,
            );
            return;
        }

        match lower.as_str() {
            "hdb_authority_epoch" => {
                if let Ok(ep) = value.trim().parse::<u64>() {
                    id.authority_epoch.fetch_max(ep, Ordering::AcqRel);
                    self.bump_shard_epoch(node_addr, ep);
                }
            }
            "hdb_shard_map_version" => {
                if let Ok(ver) = value.trim().parse::<u64>() {
                    id.shard_map_version.fetch_max(ver, Ordering::AcqRel);
                    self.bump_map_version(ver);
                }
            }
            "hdb_writable" => {
                let w = matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "true" | "t" | "1" | "on"
                );
                id.writable.store(w, Ordering::Release);
                self.set_shard_writable(node_addr, w);
            }
            "hdb_engine" => {
                let is_n = crate::protocol::contains_ci(value, "heliosdb")
                    || crate::protocol::contains_ci(value, "nano");
                if is_n {
                    id.is_nano.store(true, Ordering::Release);
                    let has_2pc = self
                        .snapshot()
                        .addr_to_shard
                        .get(node_addr)
                        .and_then(|&idx| self.snapshot().shards.get(idx).cloned())
                        .is_some_and(|s| {
                            s.capabilities.iter().any(|c| c.eq_ignore_ascii_case("2pc"))
                        });
                    id.supports_2pc.store(has_2pc, Ordering::Release);
                    self.update_shard_backend_meta(node_addr, None, Some(true), None);
                }
            }
            "hdb_capabilities" => {
                let caps: Vec<String> = value
                    .split([',', ' ', ';'])
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_ascii_lowercase())
                    .collect();
                let has_2pc = caps.iter().any(|c| c == "2pc");
                let has_nano_cap = caps
                    .iter()
                    .any(|c| c == "reference_broadcast_v1" || c == "shard_pins_v1");
                if has_nano_cap {
                    id.is_nano.store(true, Ordering::Release);
                }
                id.supports_2pc.store(has_2pc, Ordering::Release);
                self.update_shard_backend_meta(
                    node_addr,
                    None,
                    has_nano_cap.then_some(true),
                    Some(caps),
                );
            }
            "hdb_move_state" | "hdb_handover_state" => {
                let st = value.trim().to_ascii_lowercase();
                if matches!(st.as_str(), "holding" | "handover" | "moving") {
                    id.move_holds_observed.fetch_add(1, Ordering::Relaxed);
                }
            }
            _ => {}
        }
    }

    pub fn bump_map_version(&self, min_version: u64) -> u64 {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        if snap.version >= min_version {
            return snap.version;
        }
        let next = ShardMapSnapshot::compile_with_hash_mode(
            min_version,
            snap.cluster_id.clone(),
            snap.shards.clone(),
            snap.tables.clone(),
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
        min_version
    }

    fn bump_shard_epoch(&self, node_addr: &str, epoch: u64) {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let Some(&idx) = snap.addr_to_shard.get(node_addr) else {
            return;
        };
        if snap.shards[idx].authority_epoch >= epoch {
            return;
        }
        let mut shards = snap.shards.clone();
        shards[idx].authority_epoch = epoch;
        let next = ShardMapSnapshot::compile_with_hash_mode(
            snap.version,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
    }

    fn set_shard_writable(&self, node_addr: &str, writable: bool) {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let Some(&idx) = snap.addr_to_shard.get(node_addr) else {
            return;
        };
        // Only the shard's primary determines whether the shard accepts writes;
        // replicas report `hdb_writable = off` by design and must not mark the
        // primary unwritable.
        if snap.shards[idx].primary != node_addr || snap.shards[idx].writable == writable {
            return;
        }
        let mut shards = snap.shards.clone();
        shards[idx].writable = writable;
        let next = ShardMapSnapshot::compile_with_hash_mode(
            snap.version,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
    }

    fn update_shard_backend_meta(
        &self,
        node_addr: &str,
        server_version: Option<String>,
        is_nano: Option<bool>,
        capabilities: Option<Vec<String>>,
    ) {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let Some(&idx) = snap.addr_to_shard.get(node_addr) else {
            return;
        };
        let cur = &snap.shards[idx];
        let is_primary = cur.primary == node_addr;
        let next_is_nano = is_nano.map_or(cur.is_nano, |v| cur.is_nano || v);
        let next_caps = capabilities.unwrap_or_else(|| cur.capabilities.clone());
        let next_supports_2pc = if next_is_nano {
            next_caps.iter().any(|c| c.eq_ignore_ascii_case("2pc"))
        } else {
            cur.supports_2pc
        };
        let next_sv = if is_primary {
            server_version.or_else(|| cur.server_version.clone())
        } else {
            cur.server_version.clone().or(server_version)
        };
        if cur.is_nano == next_is_nano
            && cur.supports_2pc == next_supports_2pc
            && cur.capabilities == next_caps
            && cur.server_version == next_sv
        {
            return;
        }
        let mut shards = snap.shards.clone();
        shards[idx].is_nano = next_is_nano;
        shards[idx].supports_2pc = next_supports_2pc;
        shards[idx].capabilities = next_caps;
        shards[idx].server_version = next_sv;
        let next = ShardMapSnapshot::compile_with_hash_mode(
            snap.version,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
    }

    /// Why shards and tables pushed at runtime cannot be served, by the rules
    /// of the `[sharding]` section (`None`: not part of the update).
    pub fn check_update(
        &self,
        shards: Option<&[ShardGroupConfig]>,
        tables: Option<&[ShardedTableConfig]>,
    ) -> Result<(), String> {
        let section = ShardingConfig {
            enabled: shards.is_some(),
            default_function: self.default_fn,
            shards: shards.unwrap_or_default().to_vec(),
            tables: tables.unwrap_or_default().to_vec(),
            ..Default::default()
        };
        section.validate().map_err(|e| e.to_string())
    }

    /// Publish a new shard ownership map (`POST /api/sharding/map` or database move follower `S4`).
    pub fn apply_update(
        &self,
        new_version: Option<u64>,
        new_shards: Option<Vec<ShardGroupConfig>>,
        handover_ranges: Vec<(String, u16, u16)>,
        new_tables: Option<Vec<ShardedTableConfig>>,
    ) -> u64 {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let version = new_version
            .unwrap_or(snap.version + 1)
            .max(snap.version + 1);
        let shards = match new_shards {
            Some(cfgs) => cfgs.iter().map(ShardGroupState::from).collect(),
            None => snap.shards.clone(),
        };
        let tables = match new_tables {
            Some(tlist) => {
                let mut m = HashMap::with_capacity(tlist.len());
                for t in &tlist {
                    let mut p = TablePlacement::from_config(t, self.default_fn, self.default_kw);
                    if let Some(prev) = snap.tables.get(&p.name) {
                        if p.columns.is_empty() {
                            p.columns = prev.columns.clone();
                        }
                        if matches!(p.function, ShardFunction::HdbSlotV1 | ShardFunction::PgHash) {
                            for kc in &mut p.key_columns {
                                if kc.family == KeyFamily::Auto {
                                    if let Some(prev_kc) =
                                        prev.key_columns.iter().find(|pk| pk.name == kc.name)
                                    {
                                        if prev_kc.family != KeyFamily::Auto {
                                            kc.family = prev_kc.family;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    m.insert(p.name.clone(), p);
                }
                m
            }
            None => snap.tables.clone(),
        };
        let next = ShardMapSnapshot::compile_with_hash_mode(
            version,
            snap.cluster_id.clone(),
            shards,
            tables,
            handover_ranges,
            snap.hash_mode,
        );
        self.publish(next);
        version
    }

    /// Return `(normalized_table, normalized_column)` pairs for hash-sharded
    /// tables that still carry `KeyFamily::Auto`.
    pub fn auto_hash_key_columns(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for policy in self.current.load().tables.values() {
            if policy.class != TableShardClass::Sharded
                || !matches!(
                    policy.function,
                    ShardFunction::HdbSlotV1 | ShardFunction::PgHash
                )
            {
                continue;
            }
            for kc in &policy.key_columns {
                if kc.family == KeyFamily::Auto {
                    out.push((policy.name.clone(), normalize_ident(&kc.name)));
                }
            }
        }
        out.sort();
        out.dedup();
        out
    }

    /// Atomically replace `KeyFamily::Auto` on hash-sharded key columns with
    /// concrete families discovered from backend metadata at startup.
    ///
    /// Returns the number of key columns updated.
    pub fn apply_resolved_key_families(
        &self,
        resolved: &HashMap<(String, String), KeyFamily>,
    ) -> usize {
        if resolved.is_empty() {
            return 0;
        }
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let mut tables = snap.tables.clone();
        let mut updated = 0usize;
        for (tbl_name, policy) in &mut tables {
            if policy.class != TableShardClass::Sharded
                || !matches!(
                    policy.function,
                    ShardFunction::HdbSlotV1 | ShardFunction::PgHash
                )
            {
                continue;
            }
            for kc in &mut policy.key_columns {
                if kc.family == KeyFamily::Auto {
                    let key = (tbl_name.clone(), normalize_ident(&kc.name));
                    if let Some(&family) = resolved.get(&key) {
                        if family != KeyFamily::Auto {
                            kc.family = family;
                            updated += 1;
                        }
                    }
                }
            }
        }
        if updated > 0 {
            let next = ShardMapSnapshot::compile_with_hash_mode(
                snap.version + 1,
                snap.cluster_id.clone(),
                snap.shards.clone(),
                tables,
                snap.handover_ranges.clone(),
                snap.hash_mode,
            );
            self.publish(next);
        }
        updated
    }

    /// Cache ordered column names for `raw_table` (learned from `CREATE TABLE` DDL or `LIMIT 0` probe).
    pub fn set_table_columns(&self, raw_table: &str, cols: Vec<String>) {
        let norm_tbl = normalize_ident(raw_table);
        let cleaned: Vec<String> = cols
            .into_iter()
            .map(|c| normalize_ident(&c))
            .filter(|c| !c.is_empty())
            .collect();
        if cleaned.is_empty() {
            return;
        }
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let Some(existing) = snap.tables.get(&norm_tbl) else {
            return;
        };
        if existing.columns == cleaned {
            return;
        }
        let mut tables = snap.tables.clone();
        if let Some(entry) = tables.get_mut(&norm_tbl) {
            entry.columns = cleaned;
        }
        let next = ShardMapSnapshot::compile_with_hash_mode(
            snap.version + 1,
            snap.cluster_id.clone(),
            snap.shards.clone(),
            tables,
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
    }

    /// Clear cached column positions for `raw_table` after `ALTER TABLE` / `DROP TABLE`.
    pub fn clear_table_columns(&self, raw_table: &str) {
        let norm_tbl = normalize_ident(raw_table);
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let Some(existing) = snap.tables.get(&norm_tbl) else {
            return;
        };
        if existing.columns.is_empty() {
            return;
        }
        let mut tables = snap.tables.clone();
        if let Some(entry) = tables.get_mut(&norm_tbl) {
            entry.columns.clear();
        }
        let next = ShardMapSnapshot::compile_with_hash_mode(
            snap.version + 1,
            snap.cluster_id.clone(),
            snap.shards.clone(),
            tables,
            snap.handover_ranges.clone(),
            snap.hash_mode,
        );
        self.publish(next);
    }

    /// Synchronize only the active `handover_ranges` metadata on the live snapshot
    /// without spuriously advancing the shard map version.
    pub fn set_handover_ranges(&self, handover_ranges: Vec<(String, u16, u16)>) {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        if snap.handover_ranges == handover_ranges {
            return;
        }
        let next = ShardMapSnapshot::compile_with_hash_mode(
            snap.version,
            snap.cluster_id.clone(),
            snap.shards.clone(),
            snap.tables.clone(),
            handover_ranges,
            snap.hash_mode,
        );
        self.publish(next);
    }

    /// Restore confirmed slot ownership, monotonic shard epochs, monotonic map version,
    /// and active handover ranges loaded from durable handover state on restart.
    pub fn restore_confirmed_ownership(
        &self,
        shard_slots: &BTreeMap<String, Vec<(u16, u16)>>,
        shard_epochs: &BTreeMap<String, u64>,
        min_version: u64,
        handover_ranges: Vec<(String, u16, u16)>,
    ) {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let mut shards = snap.shards.clone();
        let all_known =
            !shard_slots.is_empty() && shard_slots.keys().all(|sid| snap.by_id.contains_key(sid));
        if all_known {
            for shard in &mut shards {
                if let Some(ranges) = shard_slots.get(&shard.id) {
                    shard.slot_ranges = ranges.clone();
                }
            }
        }
        for shard in &mut shards {
            if let Some(&ep) = shard_epochs.get(&shard.id) {
                if ep > shard.authority_epoch {
                    shard.authority_epoch = ep;
                }
            }
        }
        let next_ver = snap.version.max(min_version);
        let next = ShardMapSnapshot::compile_with_hash_mode(
            next_ver,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            handover_ranges,
            snap.hash_mode,
        );
        self.publish(next);
    }

    /// Pre-validate a slot-range move and compute the confirmed slot table, shard epochs,
    /// and target map version before writing the handover durability barrier.
    pub fn plan_slot_range_move(
        &self,
        from_shard: &str,
        to_shard: &str,
        start: u16,
        end: u16,
        confirmed_version: Option<u64>,
        confirmed_epoch: Option<u64>,
    ) -> Result<PlannedSlotMove, String> {
        if start > end || end >= HDB_SLOT_COUNT as u16 {
            return Err(format!("invalid slot range {start}..={end}"));
        }
        let snap = self.snapshot();
        let Some(&from_idx) = snap.by_id.get(from_shard) else {
            return Err(format!(
                "unknown shard in move {from_shard:?} -> {to_shard:?}"
            ));
        };
        let Some(&to_idx) = snap.by_id.get(to_shard) else {
            return Err(format!(
                "unknown shard in move {from_shard:?} -> {to_shard:?}"
            ));
        };
        let next_version = match confirmed_version {
            Some(v) if v < snap.version => {
                return Err(format!(
                    "stale shard_map_version {v} (active version is {})",
                    snap.version
                ));
            }
            Some(v) => v,
            None => snap.version.saturating_add(1),
        };
        let cur_max_epoch = snap.shards[from_idx]
            .authority_epoch
            .max(snap.shards[to_idx].authority_epoch);
        let next_epoch = match confirmed_epoch {
            Some(ep) if ep < cur_max_epoch => {
                return Err(format!(
                    "stale authority_epoch {ep} (current max epoch is {cur_max_epoch})"
                ));
            }
            Some(ep) => ep,
            None => cur_max_epoch.saturating_add(1),
        };

        let per_shard = compute_moved_slot_ranges(&snap, to_idx, start, end);
        let mut shard_slots = BTreeMap::new();
        let mut shard_epochs = BTreeMap::new();
        for (idx, ranges) in per_shard.into_iter().enumerate() {
            let sid = snap.shards[idx].id.clone();
            let ep = if idx == to_idx || idx == from_idx {
                snap.shards[idx].authority_epoch.max(next_epoch)
            } else {
                snap.shards[idx].authority_epoch
            };
            shard_slots.insert(sid.clone(), ranges);
            shard_epochs.insert(sid, ep);
        }

        Ok(PlannedSlotMove {
            from_shard: from_shard.to_string(),
            to_shard: to_shard.to_string(),
            start,
            end,
            next_version,
            next_epoch,
            shard_slots,
            shard_epochs,
        })
    }

    /// Install an already-validated slot-range move onto the live snapshot with
    /// explicit confirmed map version, authority epoch, and updated handover ranges.
    pub fn apply_confirmed_slot_move(
        &self,
        planned: &PlannedSlotMove,
        handover_ranges: Vec<(String, u16, u16)>,
    ) -> u64 {
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        let Some(&to_idx) = snap.by_id.get(&planned.to_shard) else {
            return snap.version;
        };
        let from_idx = snap.by_id.get(&planned.from_shard).copied();
        let per_shard = compute_moved_slot_ranges(&snap, to_idx, planned.start, planned.end);
        let mut shards = snap.shards.clone();
        for (idx, ranges) in per_shard.into_iter().enumerate() {
            shards[idx].slot_ranges = ranges;
            if idx == to_idx || from_idx == Some(idx) {
                shards[idx].authority_epoch = shards[idx].authority_epoch.max(planned.next_epoch);
            }
        }
        let version = snap.version.max(planned.next_version);
        let next = ShardMapSnapshot::compile_with_hash_mode(
            version,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            handover_ranges,
            snap.hash_mode,
        );
        self.publish(next);
        version
    }

    /// Atomically move a slot range `start..=end` from `from_shard` to `to_shard` (`S4` final step).
    pub fn move_slot_range(
        &self,
        from_shard: &str,
        to_shard: &str,
        start: u16,
        end: u16,
    ) -> Result<u64, String> {
        if start > end || end >= HDB_SLOT_COUNT as u16 {
            return Err(format!("invalid slot range {start}..={end}"));
        }
        let _g = self.serialize_update.lock();
        let snap = self.current.load();
        if !snap.by_id.contains_key(from_shard) || !snap.by_id.contains_key(to_shard) {
            return Err(format!(
                "unknown shard in move {from_shard:?} -> {to_shard:?}"
            ));
        }
        let to_idx = snap.by_id[to_shard];
        let per_shard = compute_moved_slot_ranges(&snap, to_idx, start, end);
        let mut shards = snap.shards.clone();
        for (idx, ranges) in per_shard.into_iter().enumerate() {
            shards[idx].slot_ranges = ranges;
            if idx == to_idx || shards[idx].id == from_shard {
                shards[idx].authority_epoch += 1;
            }
        }
        let handover: Vec<(String, u16, u16)> = snap
            .handover_ranges
            .iter()
            .filter(|(id, a, b)| !(id == from_shard && *a == start && *b == end))
            .cloned()
            .collect();
        let version = snap.version + 1;
        let next = ShardMapSnapshot::compile_with_hash_mode(
            version,
            snap.cluster_id.clone(),
            shards,
            snap.tables.clone(),
            handover,
            snap.hash_mode,
        );
        self.publish(next);
        Ok(version)
    }

    /// Record backend `HD001`/`HD002` signal into map version/epoch metadata.
    pub fn record_backend_error(&self, err: &ShardBackendError) -> (Option<u64>, bool) {
        match err {
            ShardBackendError::SlotRefused {
                shard_map_version,
                reason,
                ..
            } => {
                if let Some(v) = shard_map_version {
                    self.bump_map_version(*v);
                }
                (*shard_map_version, reason.is_transient_handover())
            }
            ShardBackendError::PinMismatch {
                shard_map_version, ..
            } => {
                if let Some(v) = shard_map_version {
                    self.bump_map_version(*v);
                }
                (*shard_map_version, false)
            }
            ShardBackendError::ReferenceBroadcastRequired { .. } => (None, false),
        }
    }

    /// Record backend `HD001`/`HD002`/`HD003` signal with node context so shard
    /// `authority_epoch` is also bumped monotonically on `HD002` / `HD001`.
    pub fn record_backend_error_for_node(
        &self,
        node_addr: &str,
        err: &ShardBackendError,
    ) -> (Option<u64>, bool) {
        let base = self.record_backend_error(err);
        let epoch = match err {
            ShardBackendError::PinMismatch {
                authority_epoch, ..
            } => *authority_epoch,
            ShardBackendError::SlotRefused { detail, .. } => parse_hd001_epoch(detail),
            ShardBackendError::ReferenceBroadcastRequired { .. } => None,
        };
        if let Some(ep) = epoch {
            let id = self
                .node_identities
                .entry(node_addr.to_string())
                .or_default()
                .clone();
            id.authority_epoch.fetch_max(ep, Ordering::AcqRel);
            self.bump_shard_epoch(node_addr, ep);
        }
        if let Some(ver) = base.0 {
            let id = self
                .node_identities
                .entry(node_addr.to_string())
                .or_default()
                .clone();
            id.shard_map_version.fetch_max(ver, Ordering::AcqRel);
        }
        base
    }

    /// JSON topology view for `/topology` & `/api/sharding/status`.
    pub fn status_json(&self) -> serde_json::Value {
        let snap = self.snapshot();
        let shards: Vec<serde_json::Value> = snap
            .shards
            .iter()
            .map(|s| {
                let total_slots: u32 = s
                    .slot_ranges
                    .iter()
                    .map(|&(a, b)| (b as u32).saturating_sub(a as u32) + 1)
                    .sum();
                serde_json::json!({
                    "id": s.id,
                    "primary": s.primary,
                    "replicas": s.replicas,
                    "slot_ranges": s.slot_ranges,
                    "slot_count": total_slots,
                    "list_values": s.list_values,
                    "range_bounds": s.range_bounds,
                    "region": s.region,
                    "tenants": s.tenants,
                    "schemas": s.schemas,
                    "authority_epoch": s.authority_epoch,
                    "writable": s.writable,
                    "is_nano": s.is_nano,
                    "supports_2pc": s.supports_2pc,
                    "server_version": s.server_version,
                })
            })
            .collect();
        serde_json::json!({
            "shard_map_version": snap.version,
            "cluster_id": snap.cluster_id,
            "shards": shards,
            "handover_ranges": snap.handover_ranges,
            "table_count": snap.tables.len(),
            "home_shard": snap.home().map(|s| s.id.as_str()),
        })
    }
}

/// Parse PG wire `ErrorResponse` body (`[code_byte + cstring]... + \0`) for `HD001`/`HD002`/`HD003`.
pub fn parse_shard_error_fields(body: &[u8]) -> Option<ShardBackendError> {
    let mut pos = 0usize;
    let mut code = None;
    let mut detail = String::new();
    let mut table = None;
    let mut message = String::new();
    while pos < body.len() && body[pos] != 0 {
        let ftype = body[pos];
        pos += 1;
        let end = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .map(|i| pos + i)
            .unwrap_or(body.len());
        let val = String::from_utf8_lossy(&body[pos..end]);
        pos = (end + 1).min(body.len());
        match ftype {
            b'C' => code = Some(val.to_string()),
            b'D' => detail = val.to_string(),
            b't' => table = Some(val.to_string()),
            b'M' => message = val.to_string(),
            _ => {}
        }
    }
    let code = code?;
    if !matches!(code.as_str(), "HD001" | "HD002" | "HD003") {
        return None;
    }
    let pairs = parse_kv_pairs(&detail);
    let msg_lower = message.to_ascii_lowercase();
    match code.as_str() {
        "HD001" => {
            let slot = pairs
                .get("slot")
                .or_else(|| pairs.get("slot_id"))
                .and_then(|v| v.parse::<u16>().ok());
            let ver = pairs
                .get("shard_map_version")
                .or_else(|| pairs.get("map_version"))
                .or_else(|| pairs.get("version"))
                .and_then(|v| v.parse::<u64>().ok());
            let reason = match pairs
                .get("reason")
                .map(|s| s.to_ascii_lowercase())
                .as_deref()
            {
                Some("handover" | "hand_over" | "hand-over") => Hd001Reason::Handover,
                Some("importing") => Hd001Reason::Importing,
                Some("exporting") => Hd001Reason::Exporting,
                Some("retained") => Hd001Reason::Retained,
                Some("not_owned" | "not_shard_owner" | "unowned") => Hd001Reason::NotOwned,
                Some("map_unset") => Hd001Reason::MapUnset,
                Some("map_unconfirmed") => Hd001Reason::MapUnconfirmed,
                _ if msg_lower.contains("handover") || msg_lower.contains("hand-over") => {
                    Hd001Reason::Handover
                }
                _ if msg_lower.contains("importing") => Hd001Reason::Importing,
                _ if msg_lower.contains("exporting") => Hd001Reason::Exporting,
                _ if msg_lower.contains("retained") => Hd001Reason::Retained,
                _ => Hd001Reason::NotOwned,
            };
            Some(ShardBackendError::SlotRefused {
                slot,
                shard_map_version: ver,
                reason,
                table,
                detail,
            })
        }
        "HD002" => Some(ShardBackendError::PinMismatch {
            shard_map_version: pairs
                .get("shard_map_version")
                .or_else(|| pairs.get("expected_map_version"))
                .or_else(|| pairs.get("map_version"))
                .and_then(|v| v.parse::<u64>().ok()),
            authority_epoch: pairs
                .get("authority_epoch")
                .or_else(|| pairs.get("expected_epoch"))
                .or_else(|| pairs.get("epoch"))
                .and_then(|v| v.parse::<u64>().ok()),
            detail,
        }),
        "HD003" => Some(ShardBackendError::ReferenceBroadcastRequired {
            reference_version: pairs
                .get("reference_version")
                .or_else(|| pairs.get("version"))
                .and_then(|v| v.parse::<u64>().ok()),
            table,
            detail,
        }),
        _ => None,
    }
}

fn compute_moved_slot_ranges(
    snap: &ShardMapSnapshot,
    to_idx: usize,
    start: u16,
    end: u16,
) -> Vec<Vec<(u16, u16)>> {
    let mut per_shard: Vec<Vec<(u16, u16)>> = vec![Vec::new(); snap.shards.len()];
    let mut s = 0usize;
    while s < HDB_SLOT_COUNT as usize {
        let owner = if (start as usize..=end as usize).contains(&s) {
            to_idx as u16
        } else {
            snap.slot_owner[s]
        };
        let mut e = s;
        while e + 1 < HDB_SLOT_COUNT as usize {
            let next_owner = if (start as usize..=end as usize).contains(&(e + 1)) {
                to_idx as u16
            } else {
                snap.slot_owner[e + 1]
            };
            if next_owner != owner {
                break;
            }
            e += 1;
        }
        if owner != UNASSIGNED_SHARD && (owner as usize) < per_shard.len() {
            per_shard[owner as usize].push((s as u16, e as u16));
        }
        s = e + 1;
    }
    per_shard
}

/// Parse `new_shard` / `owner` redirect fields from `HD001` `DETAIL` when present.
pub fn parse_hd001_redirect(detail: &str) -> (Option<String>, Option<String>) {
    let pairs = parse_kv_pairs(detail);
    let shard = pairs
        .get("new_shard")
        .or_else(|| pairs.get("owner_shard"))
        .or_else(|| pairs.get("target_shard"))
        .cloned();
    let owner = pairs
        .get("owner")
        .or_else(|| pairs.get("new_owner"))
        .or_else(|| pairs.get("target"))
        .cloned();
    (shard, owner)
}

/// Parse optional `authority_epoch` / `epoch` from an `HD001` `DETAIL` string.
pub fn parse_hd001_epoch(detail: &str) -> Option<u64> {
    let pairs = parse_kv_pairs(detail);
    pairs
        .get("authority_epoch")
        .or_else(|| pairs.get("epoch"))
        .and_then(|v| v.parse::<u64>().ok())
}

fn parse_kv_pairs(detail: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for tok in detail.split(|c: char| c.is_whitespace() || c == ',' || c == ';') {
        if let Some((k, v)) = tok.split_once('=') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().trim_matches(|c| c == '\'' || c == '"');
            if !key.is_empty() && !val.is_empty() {
                map.insert(key, val.to_string());
            }
        }
    }
    map
}

/// Map a PostgreSQL column type OID (from `RowDescription`) to its canonical
/// [`KeyFamily`]. Returns `None` for unknown or non-canonical types.
pub fn pg_oid_to_key_family(oid: u32) -> Option<KeyFamily> {
    match oid {
        16 => Some(KeyFamily::Boolean),
        20 | 21 | 23 => Some(KeyFamily::Integer),
        700 | 701 => Some(KeyFamily::Float),
        1700 => Some(KeyFamily::Numeric),
        19 | 25 | 1042 | 1043 => Some(KeyFamily::Text),
        17 => Some(KeyFamily::Bytes),
        1082 => Some(KeyFamily::Date),
        1114 | 1184 => Some(KeyFamily::Timestamp),
        1083 | 1266 => Some(KeyFamily::Time),
        2950 => Some(KeyFamily::Uuid),
        _ => None,
    }
}

/// Parse a Nano `hdb_shard_keys.key_family` string into its canonical [`KeyFamily`].
pub fn parse_nano_key_family(raw: &str) -> Option<KeyFamily> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "boolean" | "bool" => Some(KeyFamily::Boolean),
        "integer" | "int" | "int2" | "int4" | "int8" => Some(KeyFamily::Integer),
        "float" | "float4" | "float8" => Some(KeyFamily::Float),
        "numeric" | "decimal" => Some(KeyFamily::Numeric),
        "text" | "varchar" | "char" | "bpchar" | "name" => Some(KeyFamily::Text),
        "bytes" | "bytea" => Some(KeyFamily::Bytes),
        "date" => Some(KeyFamily::Date),
        "timestamp" | "timestamptz" => Some(KeyFamily::Timestamp),
        "time" | "timetz" => Some(KeyFamily::Time),
        "uuid" => Some(KeyFamily::Uuid),
        _ => None,
    }
}

/// Map a [`KeyFamily`] default string helper cleanly.
pub fn key_family_label(f: KeyFamily) -> &'static str {
    match f {
        KeyFamily::Auto => "auto",
        KeyFamily::Null => "null",
        KeyFamily::Boolean => "boolean",
        KeyFamily::Integer => "integer",
        KeyFamily::Float => "float",
        KeyFamily::Numeric => "numeric",
        KeyFamily::Text => "text",
        KeyFamily::Bytes => "bytes",
        KeyFamily::Date => "date",
        KeyFamily::Timestamp => "timestamp",
        KeyFamily::Time => "time",
        KeyFamily::Uuid => "uuid",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hd001_hd002_hd003_wire_errors_and_updates_map() {
        let cfg = ShardingConfig {
            enabled: true,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: "127.0.0.1:5431".into(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: "127.0.0.1:5432".into(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let map = ShardMap::from_config(&cfg);
        assert_eq!(map.version(), 1);
        assert_eq!(map.snapshot().shard_for_slot(500), Some(0));
        assert_eq!(map.snapshot().shard_for_slot(10000), Some(1));

        // Simulate S4 move of slots 0..=999 from s0 to s1.
        let v2 = map.move_slot_range("s0", "s1", 0, 999).unwrap();
        assert_eq!(v2, 2);
        assert_eq!(map.snapshot().shard_for_slot(500), Some(1));
        assert_eq!(map.snapshot().shard_for_slot(1000), Some(0));

        // Parse HD001 ErrorResponse bytes.
        let mut body = Vec::new();
        body.extend_from_slice(
            b"SERROR\0CHD001\0Dslot=500 shard_map_version=7 reason=handover\0torders\0\0",
        );
        let parsed = parse_shard_error_fields(&body).expect("hd001 parsed");
        assert_eq!(
            parsed,
            ShardBackendError::SlotRefused {
                slot: Some(500),
                shard_map_version: Some(7),
                reason: Hd001Reason::Handover,
                table: Some("orders".into()),
                detail: "slot=500 shard_map_version=7 reason=handover".into(),
            }
        );
        let (ver, handover) = map.record_backend_error(&parsed);
        assert_eq!((ver, handover), (Some(7), true));
        assert_eq!(map.version(), 7);
    }

    #[test]
    fn nano_detection_and_replica_writability_isolation() {
        let cfg = ShardingConfig {
            enabled: true,
            shards: vec![ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                replicas: vec!["127.0.0.1:5439".into()],
                slot_ranges: vec![(0, 16383)],
                ..Default::default()
            }],
            ..Default::default()
        };
        let map = ShardMap::from_config(&cfg);
        assert!(!map.snapshot().shards[0].is_nano);
        assert!(map.snapshot().shards[0].supports_2pc);
        assert!(map.snapshot().shards[0].writable);

        map.observe_parameter_status(
            "127.0.0.1:5431",
            "server_version",
            "16.0 (HeliosDB-Nano 5.0.0)",
        );
        map.observe_parameter_status("127.0.0.1:5439", "hdb_writable", "off");
        let snap = map.snapshot();
        assert!(snap.shards[0].is_nano);
        assert!(!snap.shards[0].supports_2pc);
        assert!(
            snap.shards[0].writable,
            "replica hdb_writable=off must not mark primary unwritable"
        );
        assert!(!map.is_node_writable("127.0.0.1:5439"));
        assert!(map.is_node_writable("127.0.0.1:5431"));
    }

    #[test]
    fn parses_all_hd001_reasons_hd002_epoch_fencing_and_hd003() {
        let cases = [
            ("importing", Hd001Reason::Importing, true),
            ("exporting", Hd001Reason::Exporting, true),
            ("handover", Hd001Reason::Handover, true),
            ("not_owned", Hd001Reason::NotOwned, false),
            ("retained", Hd001Reason::Retained, false),
            ("map_unset", Hd001Reason::MapUnset, false),
            ("map_unconfirmed", Hd001Reason::MapUnconfirmed, false),
        ];
        for (tok, expected, transient) in cases {
            let body = format!(
                "SERROR\0CHD001\0Dslot=42, shard_map_version=11, reason={tok}, new_shard=s1\0\0"
            );
            let parsed = parse_shard_error_fields(body.as_bytes()).expect("parse HD001");
            match parsed {
                ShardBackendError::SlotRefused {
                    slot,
                    shard_map_version,
                    reason,
                    detail,
                    ..
                } => {
                    assert_eq!(slot, Some(42));
                    assert_eq!(shard_map_version, Some(11));
                    assert_eq!(reason, expected);
                    assert_eq!(reason.is_transient_handover(), transient);
                    assert_eq!(parse_hd001_redirect(&detail).0.as_deref(), Some("s1"));
                }
                other => panic!("unexpected variant: {other:?}"),
            }
        }

        let cfg = ShardingConfig {
            enabled: true,
            shards: vec![ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 16383)],
                ..Default::default()
            }],
            ..Default::default()
        };
        let map = ShardMap::from_config(&cfg);
        let hd002 = parse_shard_error_fields(
            b"SERROR\0CHD002\0Dshard_map_version=15 authority_epoch=4\0\0",
        )
        .expect("parse HD002");
        map.record_backend_error_for_node("127.0.0.1:5431", &hd002);
        assert_eq!(map.version(), 15);
        assert_eq!(map.snapshot().shards[0].authority_epoch, 4);

        // Older HD002 version/epoch must not regress live state.
        let stale =
            parse_shard_error_fields(b"SERROR\0CHD002\0Dshard_map_version=9 authority_epoch=2\0\0")
                .expect("parse stale HD002");
        map.record_backend_error_for_node("127.0.0.1:5431", &stale);
        assert_eq!(map.version(), 15);
        assert_eq!(map.snapshot().shards[0].authority_epoch, 4);

        let hd003 =
            parse_shard_error_fields(b"SERROR\0CHD003\0Dreference_version=3\0tcurrencies\0\0")
                .expect("parse HD003");
        assert_eq!(
            hd003,
            ShardBackendError::ReferenceBroadcastRequired {
                reference_version: Some(3),
                table: Some("currencies".into()),
                detail: "reference_version=3".into(),
            }
        );
    }
}
