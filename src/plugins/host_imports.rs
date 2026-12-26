//! Wasmtime-side host imports exposed to WASM plugins.
//!
//! Plugins import these from the `env` module:
//!
//! ```wat
//! (import "env" "kv_get"    (func (param i32 i32 i32 i32) (result i32)))
//! (import "env" "kv_set"    (func (param i32 i32 i32 i32) (result i32)))
//! (import "env" "kv_delete" (func (param i32 i32)         (result i32)))
//! ```
//!
//! The KV namespace is per-plugin: each plugin sees only its own
//! key-value store, keyed off `LoadedPlugin.metadata.name`. State
//! survives across calls because the `KvBackend` is owned by the
//! runtime, not the per-call `Store`.
//!
//! Return-value conventions (i32):
//!
//! - `kv_get`: bytes written, or `-1` for missing key, or `-2` if the
//!   caller's output buffer is too small (caller can retry with a
//!   larger buffer; the value is left intact).
//! - `kv_set`: `0` on success, `-1` on internal error. A configured
//!   cap breach (`kv_max_value_bytes` / `kv_max_keys_per_plugin` /
//!   `kv_max_plugins` / `kv_max_total_bytes`) is surfaced through this
//!   same `-1` — the write is rejected and the store is left unchanged.
//! - `kv_delete`: `0` (idempotent — no error if the key was absent).
//!
//! The implementation is in-process and in-memory. A future slice
//! can swap the backend for a persistent store (sled, redb, …)
//! without changing the import surface.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::RwLock;
use wasmtime::{Caller, Linker, Memory};

use super::runtime::PluginError;

/// Encoded ABI 1.1 version returned by `env.abi_version()` (`(major << 16) | minor`).
pub const HOST_ABI_VERSION_CODE: i32 = 0x0001_0001;

/// Result of an atomic check-and-increment counter operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CounterOutcome {
    /// Increment fit within the limit; carries the new counter value.
    Allowed(i64),
    /// Increment would exceed the limit; counter unchanged, carries current value.
    Exceeded(i64),
}

#[derive(Debug, Clone, Copy, Default)]
struct CounterEntry {
    value: i64,
    window_start_ns: Option<u64>,
}

type PluginCounterMap = HashMap<String, HashMap<Vec<u8>, CounterEntry>>;

/// Thread-safe, per-plugin namespaced atomic counter backend backing ABI 1.1
/// host imports (`counter_get`, `counter_add`, `counter_try_add`,
/// `counter_window_try_add`, `counter_reset`).
///
/// Every read-modify-write executes under one write lock so concurrent hook
/// invocations enforce exact budgets with no lost updates or overshoots.
#[derive(Clone, Default)]
pub struct CounterBackend {
    inner: Arc<RwLock<PluginCounterMap>>,
    max_key_bytes: usize,
    max_keys_per_plugin: usize,
    max_plugins: usize,
}

impl CounterBackend {
    pub fn new() -> Self {
        Self::default()
    }

    /// Construct with explicit caps. `0` on any field means unlimited.
    pub fn with_limits(
        max_key_bytes: usize,
        max_keys_per_plugin: usize,
        max_plugins: usize,
    ) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            max_key_bytes,
            max_keys_per_plugin,
            max_plugins,
        }
    }

    fn can_insert_new_key(
        &self,
        store: &HashMap<String, HashMap<Vec<u8>, CounterEntry>>,
        plugin: &str,
        key: &[u8],
    ) -> bool {
        let ns_exists = store.contains_key(plugin);
        if self.max_plugins != 0 && !ns_exists && store.len() >= self.max_plugins {
            return false;
        }
        let key_exists = store.get(plugin).is_some_and(|m| m.contains_key(key));
        if self.max_keys_per_plugin != 0 && !key_exists {
            let cur = store.get(plugin).map_or(0, |m| m.len());
            if cur >= self.max_keys_per_plugin {
                return false;
            }
        }
        true
    }

    /// Read the current value of `(plugin, key)`. `None` if absent.
    pub fn get(&self, plugin: &str, key: &[u8]) -> Option<i64> {
        let g = self.inner.read();
        g.get(plugin).and_then(|m| m.get(key)).map(|e| e.value)
    }

    /// Atomically add `delta` to `(plugin, key)`, failing closed (`None`) on
    /// integer overflow or cap breach.
    pub fn add(&self, plugin: &str, key: &[u8], delta: i64) -> Option<i64> {
        if self.max_key_bytes != 0 && key.len() > self.max_key_bytes {
            return None;
        }
        let mut g = self.inner.write();
        if !self.can_insert_new_key(&g, plugin, key) {
            return None;
        }
        let current = g
            .get(plugin)
            .and_then(|m| m.get(key))
            .map_or(0, |e| e.value);
        let next = current.checked_add(delta)?;
        if let Some(m) = g.get_mut(plugin) {
            if let Some(entry) = m.get_mut(key) {
                entry.value = next;
            } else {
                m.insert(
                    key.to_vec(),
                    CounterEntry {
                        value: next,
                        window_start_ns: None,
                    },
                );
            }
        } else {
            let mut m = HashMap::new();
            m.insert(
                key.to_vec(),
                CounterEntry {
                    value: next,
                    window_start_ns: None,
                },
            );
            g.insert(plugin.to_string(), m);
        }
        Some(next)
    }

    /// Atomically increment `(plugin, key)` by `delta` iff the resulting value
    /// is `<= limit`. Returns `None` on overflow or cap breach.
    pub fn try_add_within(
        &self,
        plugin: &str,
        key: &[u8],
        delta: i64,
        limit: i64,
    ) -> Option<CounterOutcome> {
        if self.max_key_bytes != 0 && key.len() > self.max_key_bytes {
            return None;
        }
        let mut g = self.inner.write();
        let current = g
            .get(plugin)
            .and_then(|m| m.get(key))
            .map_or(0, |e| e.value);
        let next = current.checked_add(delta)?;
        if next > limit {
            return Some(CounterOutcome::Exceeded(current));
        }
        if !self.can_insert_new_key(&g, plugin, key) {
            return None;
        }
        if let Some(m) = g.get_mut(plugin) {
            if let Some(entry) = m.get_mut(key) {
                entry.value = next;
            } else {
                m.insert(
                    key.to_vec(),
                    CounterEntry {
                        value: next,
                        window_start_ns: None,
                    },
                );
            }
        } else {
            let mut m = HashMap::new();
            m.insert(
                key.to_vec(),
                CounterEntry {
                    value: next,
                    window_start_ns: None,
                },
            );
            g.insert(plugin.to_string(), m);
        }
        Some(CounterOutcome::Allowed(next))
    }

    /// Atomically check-and-increment a monotonic fixed-window counter.
    /// When `now_ns - window_start_ns >= window_ns`, the window resets to `0`
    /// before checking `delta <= limit`. Returns `None` on `window_ns == 0`,
    /// overflow, or cap breach.
    pub fn window_try_add(
        &self,
        plugin: &str,
        key: &[u8],
        delta: i64,
        limit: i64,
        window_ns: u64,
        now_ns: u64,
    ) -> Option<CounterOutcome> {
        if window_ns == 0 || (self.max_key_bytes != 0 && key.len() > self.max_key_bytes) {
            return None;
        }
        let mut g = self.inner.write();
        let existing = g.get(plugin).and_then(|m| m.get(key)).copied();
        let (base, window_start, rolled) = match existing {
            Some(entry) => match entry.window_start_ns {
                Some(start) if now_ns.saturating_sub(start) < window_ns => {
                    (entry.value, start, false)
                }
                _ => (0, now_ns, true),
            },
            None => (0, now_ns, true),
        };
        let next = base.checked_add(delta)?;
        if next > limit {
            if rolled && existing.is_some() {
                if let Some(entry) = g.get_mut(plugin).and_then(|m| m.get_mut(key)) {
                    entry.value = 0;
                    entry.window_start_ns = Some(window_start);
                }
            }
            return Some(CounterOutcome::Exceeded(base));
        }
        if !self.can_insert_new_key(&g, plugin, key) {
            return None;
        }
        if let Some(m) = g.get_mut(plugin) {
            m.insert(
                key.to_vec(),
                CounterEntry {
                    value: next,
                    window_start_ns: Some(window_start),
                },
            );
        } else {
            let mut m = HashMap::new();
            m.insert(
                key.to_vec(),
                CounterEntry {
                    value: next,
                    window_start_ns: Some(window_start),
                },
            );
            g.insert(plugin.to_string(), m);
        }
        Some(CounterOutcome::Allowed(next))
    }

    /// Delete `(plugin, key)`, dropping the namespace if it becomes empty.
    pub fn reset(&self, plugin: &str, key: &[u8]) {
        let mut g = self.inner.write();
        let now_empty = match g.get_mut(plugin) {
            Some(m) => {
                m.remove(key);
                m.is_empty()
            }
            None => false,
        };
        if now_empty {
            g.remove(plugin);
        }
    }
}

/// KV store type alias: plugin-name -> (key -> value)
type KvStore = HashMap<String, HashMap<Vec<u8>, Vec<u8>>>;

/// Locked interior of a [`KvBackend`]: the namespaced store plus a
/// running byte counter kept in lock-step with it. `total_bytes` sums,
/// across every namespace, each stored `key.len() + value.len()` plus
/// every live namespace's name `plugin.len()` (counted once per
/// namespace). Maintaining it incrementally under the same write lock
/// as the store keeps the `max_total_bytes` check O(1) per `set` /
/// `delete` instead of walking the whole map on every write.
#[derive(Default)]
struct KvState {
    store: KvStore,
    total_bytes: usize,
}

/// In-memory KV backend, namespaced by plugin name. The outer map
/// is keyed by plugin name; the inner map by user-supplied key.
///
/// Four optional caps bound how much a caller (plugin or the
/// `/admin/kv` endpoint) can store; `0` on any of them means
/// "unlimited". `new()` / `Default` leave them all at `0` so existing
/// callers and tests keep the historical unbounded behaviour;
/// production wires real values via [`KvBackend::with_limits`].
#[derive(Clone, Default)]
pub struct KvBackend {
    inner: Arc<RwLock<KvState>>,
    /// Max bytes for any single key OR value (`0` = unlimited). BOTH
    /// the user-supplied key and its value are bounded by this cap so
    /// neither axis can grow without limit.
    max_value_bytes: usize,
    /// Max distinct keys per plugin namespace (`0` = unlimited).
    /// Overwriting an existing key never trips this cap.
    max_keys_per_plugin: usize,
    /// Max distinct plugin namespaces / outer-map entries (`0` =
    /// unlimited). Bounds how many namespaces a caller can bring into
    /// existence — notably the `/admin/kv/<plugin>/<key>` endpoint,
    /// which names an arbitrary `<plugin>` and would otherwise let a
    /// token-holder grow memory without bound by writing to
    /// unboundedly-many namespace names. Writing to an already-present
    /// namespace never trips this cap.
    max_plugins: usize,
    /// Max TOTAL retained bytes across ALL namespaces (`0` =
    /// unlimited), summed as each entry's `key + value` bytes plus each
    /// live namespace's name bytes. This is the survivable-default
    /// backstop for the `/admin/kv` surface: even at the maximum
    /// per-axis product (`max_plugins × max_keys_per_plugin ×
    /// max_value_bytes`), which can reach tens of GiB, this single cap
    /// bounds actual retained memory to a tunable ceiling, so a
    /// token-holding admin caller cannot drive the proxy to an OOM by
    /// hammering `PUT /admin/kv`. Tracked incrementally in [`KvState`].
    max_total_bytes: usize,
}

impl KvBackend {
    pub fn new() -> Self {
        Self::default()
    }

    /// Construct with explicit caps. `0` on any field = unlimited.
    pub fn with_limits(
        max_value_bytes: usize,
        max_keys_per_plugin: usize,
        max_plugins: usize,
        max_total_bytes: usize,
    ) -> Self {
        Self {
            max_value_bytes,
            max_keys_per_plugin,
            max_plugins,
            max_total_bytes,
            ..Self::default()
        }
    }

    /// The configured single key/value byte cap (`0` = unlimited).
    /// Lets a caller (e.g. the `/admin/kv` PUT handler) fast-reject an
    /// oversized body before allocating an owned copy of it.
    pub fn max_value_bytes(&self) -> usize {
        self.max_value_bytes
    }

    /// Read a value. None if missing.
    pub fn get(&self, plugin: &str, key: &[u8]) -> Option<Vec<u8>> {
        let g = self.inner.read();
        g.store.get(plugin).and_then(|m| m.get(key).cloned())
    }

    /// Insert / overwrite. Returns `false` (and leaves the store
    /// untouched) when a configured cap would be exceeded:
    /// - the key OR value length exceeds `max_value_bytes`, or
    /// - creating a NEW plugin namespace would push the store past
    ///   `max_plugins`, or
    /// - inserting a NEW key would push the namespace past
    ///   `max_keys_per_plugin`, or
    /// - the resulting `total_bytes` would exceed `max_total_bytes`.
    ///
    /// Overwriting an existing key (or writing another key into an
    /// already-present namespace) never fails the key-count or
    /// namespace cap. Every cap is checked BEFORE any mutation, so a
    /// rejected write leaves the store and the byte counter unchanged.
    pub fn set(&self, plugin: &str, key: Vec<u8>, value: Vec<u8>) -> bool {
        // Size cap first — cheap, and lets us bail before locking. Both
        // the key and the value are bounded so neither can grow without
        // limit (the admin request line already caps their transport
        // length, but this makes the retained size tunable).
        if self.max_value_bytes != 0
            && (key.len() > self.max_value_bytes || value.len() > self.max_value_bytes)
        {
            return false;
        }
        let mut g = self.inner.write();
        // Namespace cap: refuse to bring a NEW plugin namespace into
        // existence once the outer map is full. Writing to a namespace
        // that already EXISTS is always allowed (the count stays
        // constant), so a plugin whose namespace is already present is
        // never starved. NOTE: a loaded plugin's FIRST write — into a
        // namespace that does not yet exist — CAN still be refused here
        // if the cap is already saturated by other namespaces (e.g.
        // ones an admin caller created via `/admin/kv`); the default
        // cap (256) is deliberately far above the typical loaded-plugin
        // count (`max_plugins`, default 20) so this is a corner case,
        // and `kv_set` surfaces the refusal as `-1`. Checked BEFORE
        // `entry().or_default()` so a rejected write never leaves an
        // empty namespace behind.
        let ns_exists = g.store.contains_key(plugin);
        if self.max_plugins != 0 && !ns_exists && g.store.len() >= self.max_plugins {
            return false;
        }
        // Inspect the existing entry ONCE: whether the key is present
        // and, if so, its current value length — so an overwrite is
        // charged only the value-size delta, never the key/namespace
        // bytes again.
        let old_val_len = g
            .store
            .get(plugin)
            .and_then(|m| m.get(&key))
            .map(|v| v.len());
        let key_exists = old_val_len.is_some();
        // Key-count cap applies only to genuinely new keys; an
        // overwrite keeps the namespace size constant, so allow it.
        if self.max_keys_per_plugin != 0 && !key_exists {
            let cur = g.store.get(plugin).map(|m| m.len()).unwrap_or(0);
            if cur >= self.max_keys_per_plugin {
                return false;
            }
        }
        // Total-bytes cap: compute the SIGNED byte delta this write
        // would introduce, then reject if it would push the running
        // total past the ceiling. A new key adds its key bytes; a new
        // namespace adds its name bytes; the value contributes
        // `new_len - old_len` (negative when overwriting with a shorter
        // value).
        let mut delta = value.len() as isize - old_val_len.unwrap_or(0) as isize;
        if !key_exists {
            delta += key.len() as isize;
        }
        if !ns_exists {
            delta += plugin.len() as isize;
        }
        if self.max_total_bytes != 0
            && g.total_bytes as isize + delta > self.max_total_bytes as isize
        {
            return false;
        }
        // All caps satisfied — commit the write and advance the counter
        // in lock-step (fold the possibly-negative delta through isize).
        g.store
            .entry(plugin.to_string())
            .or_default()
            .insert(key, value);
        g.total_bytes = (g.total_bytes as isize + delta) as usize;
        true
    }

    /// Delete; idempotent. Drops the plugin's inner map and its
    /// outer-map slot once the namespace becomes empty, so a
    /// delete-heavy caller actually reclaims memory instead of leaving
    /// zombie namespaces behind — this also keeps the `max_plugins`
    /// namespace count honest (a fully-drained namespace frees a slot).
    /// The reclaimed key/value/namespace bytes are subtracted from the
    /// `total_bytes` counter so the `max_total_bytes` cap tracks the
    /// live footprint exactly.
    pub fn delete(&self, plugin: &str, key: &[u8]) {
        let mut g = self.inner.write();
        // Remove the key inside the inner-map borrow, capturing the
        // reclaimed value length and whether the namespace is now
        // empty, then drop that borrow before touching the outer map
        // again so the outer-map removal never overlaps the inner
        // borrow.
        let removed = match g.store.get_mut(plugin) {
            Some(m) => {
                // Fully finish the mutating `remove` (owned `Option`)
                // before reborrowing `m` immutably for `is_empty`.
                let val_len = m.remove(key).map(|v| v.len());
                val_len.map(|len| (len, m.is_empty()))
            }
            None => None,
        };
        if let Some((val_len, now_empty)) = removed {
            // key bytes + value bytes are reclaimed (only if a key was
            // actually removed).
            g.total_bytes = g.total_bytes.saturating_sub(key.len() + val_len);
            if now_empty {
                // Drop the drained namespace and reclaim its name bytes.
                g.store.remove(plugin);
                g.total_bytes = g.total_bytes.saturating_sub(plugin.len());
            }
        }
    }

    /// Returns the number of keys in the plugin's namespace.
    /// Useful for tests and the admin endpoint.
    pub fn len(&self, plugin: &str) -> usize {
        self.inner
            .read()
            .store
            .get(plugin)
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// List keys (lossy UTF-8) in a plugin's namespace, optionally
    /// filtered by a byte `prefix` (pass `b""` for all keys). Backs
    /// the `GET /admin/kv/<plugin>/` list endpoint.
    pub fn list_keys(&self, plugin: &str, prefix: &[u8]) -> Vec<String> {
        let g = self.inner.read();
        g.store
            .get(plugin)
            .map(|m| {
                m.keys()
                    .filter(|k| k.starts_with(prefix))
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Per-call store data: the plugin name (so host imports route to
/// the right KV namespace) and a clone of the shared KV backend.
/// Carrying the Arc<KvBackend> by value here is cheap (one atomic
/// inc) and lets the import functions call `caller.data()` to
/// retrieve it.
pub struct StoreCtx {
    pub plugin_name: String,
    pub kv: KvBackend,
    /// Shared per-plugin atomic counters (ABI 1.1).
    pub counters: CounterBackend,
    /// Process-local monotonic origin backing `env.monotonic_nanos` and
    /// `env.counter_window_try_add`.
    pub monotonic_origin: Instant,
    /// The call's resource limits (linear-memory size, instance count),
    /// installed as the store's limiter.
    pub limits: wasmtime::StoreLimits,
}

/// Register all host imports under the `env` module against the
/// supplied linker. Idempotent — calling twice replaces prior bindings.
pub fn register_kv_imports(linker: &mut Linker<StoreCtx>) -> Result<(), PluginError> {
    linker
        .func_wrap(
            "env",
            "kv_get",
            |mut caller: Caller<'_, StoreCtx>,
             key_ptr: i32,
             key_len: i32,
             val_out_ptr: i32,
             val_max_len: i32|
             -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let plugin_name = caller.data().plugin_name.clone();
                let kv = caller.data().kv.clone();
                let value = match kv.get(&plugin_name, &key) {
                    Some(v) => v,
                    None => return -1,
                };
                if (value.len() as i32) > val_max_len {
                    return -2;
                }
                if write_bytes(&memory, &mut caller, val_out_ptr, &value).is_err() {
                    return -1;
                }
                value.len() as i32
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link kv_get: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "kv_set",
            |mut caller: Caller<'_, StoreCtx>,
             key_ptr: i32,
             key_len: i32,
             val_ptr: i32,
             val_len: i32|
             -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let val = match read_bytes(&memory, &caller, val_ptr, val_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let plugin_name = caller.data().plugin_name.clone();
                let kv = caller.data().kv.clone();
                // A cap breach (value too big / key-count exceeded)
                // returns false → surface as -1 ("internal error"),
                // which is already part of the documented contract.
                if kv.set(&plugin_name, key, val) {
                    0
                } else {
                    -1
                }
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link kv_set: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "kv_delete",
            |mut caller: Caller<'_, StoreCtx>, key_ptr: i32, key_len: i32| -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let plugin_name = caller.data().plugin_name.clone();
                let kv = caller.data().kv.clone();
                kv.delete(&plugin_name, &key);
                0
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link kv_delete: {}", e)))?;

    Ok(())
}

/// Register the `env.sha256_hex` host import. Plugins call:
///
/// ```text
/// env.sha256_hex(in_ptr: i32, in_len: i32, out_ptr: i32) -> i32
/// ```
///
/// where `out_ptr` must point to at least 64 bytes inside plugin
/// memory (the lower-case hex SHA-256 digest is exactly 64 ASCII
/// chars). Returns 64 on success, -1 on memory error.
///
/// The host computes the digest over the plugin-supplied byte range
/// using the production `sha2` crate; plugins no longer need to
/// embed their own (placeholder) hash and stay small.
pub fn register_crypto_imports(linker: &mut Linker<StoreCtx>) -> Result<(), PluginError> {
    use sha2::{Digest, Sha256};

    linker
        .func_wrap(
            "env",
            "sha256_hex",
            |mut caller: Caller<'_, StoreCtx>, in_ptr: i32, in_len: i32, out_ptr: i32| -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let input = match read_bytes(&memory, &caller, in_ptr, in_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let digest = Sha256::digest(&input);
                // Hex-encode into a fixed 64-byte stack buffer so we
                // don't allocate per call.
                let mut hex = [0u8; 64];
                const HEX: &[u8; 16] = b"0123456789abcdef";
                for (i, b) in digest.iter().enumerate() {
                    hex[i * 2] = HEX[(b >> 4) as usize];
                    hex[i * 2 + 1] = HEX[(b & 0x0f) as usize];
                }
                if write_bytes(&memory, &mut caller, out_ptr, &hex).is_err() {
                    return -1;
                }
                64
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link sha256_hex: {}", e)))?;
    Ok(())
}

/// Register ABI 1.1 host imports under `env`:
///
/// - `abi_version() -> i32`: returns `HOST_ABI_VERSION_CODE` (`0x0001_0001`).
/// - `monotonic_nanos() -> i64`: nanoseconds since runtime creation (non-decreasing).
/// - `counter_get(key_ptr, key_len, out_ptr) -> i32`: writes `i64` LE at `out_ptr`;
///   returns `0` if found, `1` if absent (writes `0`), `-1` on error.
/// - `counter_add(key_ptr, key_len, delta: i64, out_ptr) -> i32`: atomic add;
///   writes new `i64` LE at `out_ptr`; returns `0` on success, `-1` on error/overflow.
/// - `counter_try_add(key_ptr, key_len, delta: i64, limit: i64, out_ptr) -> i32`:
///   atomic check-and-add; returns `0` if allowed (writes new value), `1` if
///   exceeded (counter unchanged, writes current value), `-1` on error/overflow.
/// - `counter_window_try_add(key_ptr, key_len, delta: i64, limit: i64, window_ns: i64, out_ptr) -> i32`:
///   atomic monotonic fixed-window check-and-add; same return codes as `counter_try_add`.
/// - `counter_reset(key_ptr, key_len) -> i32`: deletes key; `0` on success, `-1` on error.
pub fn register_abi_1_1_imports(linker: &mut Linker<StoreCtx>) -> Result<(), PluginError> {
    linker
        .func_wrap("env", "abi_version", |_: Caller<'_, StoreCtx>| -> i32 {
            HOST_ABI_VERSION_CODE
        })
        .map_err(|e| PluginError::RuntimeError(format!("link abi_version: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "monotonic_nanos",
            |caller: Caller<'_, StoreCtx>| -> i64 {
                i64::try_from(caller.data().monotonic_origin.elapsed().as_nanos())
                    .unwrap_or(i64::MAX)
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link monotonic_nanos: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "counter_get",
            |mut caller: Caller<'_, StoreCtx>, key_ptr: i32, key_len: i32, out_ptr: i32| -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let (status, val) = {
                    let data = caller.data();
                    match data.counters.get(&data.plugin_name, &key) {
                        Some(v) => (0, v),
                        None => (1, 0),
                    }
                };
                if write_bytes(&memory, &mut caller, out_ptr, &val.to_le_bytes()).is_err() {
                    return -1;
                }
                status
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link counter_get: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "counter_add",
            |mut caller: Caller<'_, StoreCtx>,
             key_ptr: i32,
             key_len: i32,
             delta: i64,
             out_ptr: i32|
             -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let next = {
                    let data = caller.data();
                    match data.counters.add(&data.plugin_name, &key, delta) {
                        Some(v) => v,
                        None => return -1,
                    }
                };
                if write_bytes(&memory, &mut caller, out_ptr, &next.to_le_bytes()).is_err() {
                    return -1;
                }
                0
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link counter_add: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "counter_try_add",
            |mut caller: Caller<'_, StoreCtx>,
             key_ptr: i32,
             key_len: i32,
             delta: i64,
             limit: i64,
             out_ptr: i32|
             -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let outcome = {
                    let data = caller.data();
                    match data
                        .counters
                        .try_add_within(&data.plugin_name, &key, delta, limit)
                    {
                        Some(o) => o,
                        None => return -1,
                    }
                };
                let (code, val) = match outcome {
                    CounterOutcome::Allowed(v) => (0, v),
                    CounterOutcome::Exceeded(v) => (1, v),
                };
                if write_bytes(&memory, &mut caller, out_ptr, &val.to_le_bytes()).is_err() {
                    return -1;
                }
                code
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link counter_try_add: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "counter_window_try_add",
            |mut caller: Caller<'_, StoreCtx>,
             key_ptr: i32,
             key_len: i32,
             delta: i64,
             limit: i64,
             window_ns: i64,
             out_ptr: i32|
             -> i32 {
                if window_ns <= 0 {
                    return -1;
                }
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let outcome = {
                    let data = caller.data();
                    let now_ns = u64::try_from(data.monotonic_origin.elapsed().as_nanos())
                        .unwrap_or(u64::MAX);
                    match data.counters.window_try_add(
                        &data.plugin_name,
                        &key,
                        delta,
                        limit,
                        window_ns as u64,
                        now_ns,
                    ) {
                        Some(o) => o,
                        None => return -1,
                    }
                };
                let (code, val) = match outcome {
                    CounterOutcome::Allowed(v) => (0, v),
                    CounterOutcome::Exceeded(v) => (1, v),
                };
                if write_bytes(&memory, &mut caller, out_ptr, &val.to_le_bytes()).is_err() {
                    return -1;
                }
                code
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link counter_window_try_add: {}", e)))?;

    linker
        .func_wrap(
            "env",
            "counter_reset",
            |mut caller: Caller<'_, StoreCtx>, key_ptr: i32, key_len: i32| -> i32 {
                let memory = match get_memory(&mut caller) {
                    Some(m) => m,
                    None => return -1,
                };
                let key = match read_bytes(&memory, &caller, key_ptr, key_len) {
                    Some(b) => b,
                    None => return -1,
                };
                let data = caller.data();
                data.counters.reset(&data.plugin_name, &key);
                0
            },
        )
        .map_err(|e| PluginError::RuntimeError(format!("link counter_reset: {}", e)))?;

    Ok(())
}

fn get_memory(caller: &mut Caller<'_, StoreCtx>) -> Option<Memory> {
    caller.get_export("memory").and_then(|e| e.into_memory())
}

fn read_bytes(
    memory: &Memory,
    caller: &Caller<'_, StoreCtx>,
    ptr: i32,
    len: i32,
) -> Option<Vec<u8>> {
    if ptr < 0 || len < 0 {
        return None;
    }
    let start = ptr as usize;
    let end = start.checked_add(len as usize)?;
    let data = memory.data(caller);
    data.get(start..end).map(|s| s.to_vec())
}

fn write_bytes(
    memory: &Memory,
    caller: &mut Caller<'_, StoreCtx>,
    ptr: i32,
    bytes: &[u8],
) -> Result<(), ()> {
    if ptr < 0 {
        return Err(());
    }
    let start = ptr as usize;
    let end = start.checked_add(bytes.len()).ok_or(())?;
    let data = memory.data_mut(caller);
    let slot = data.get_mut(start..end).ok_or(())?;
    slot.copy_from_slice(bytes);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kv_namespaced_per_plugin() {
        let kv = KvBackend::new();
        kv.set("plugin-a", b"k".to_vec(), b"v1".to_vec());
        kv.set("plugin-b", b"k".to_vec(), b"v2".to_vec());
        assert_eq!(kv.get("plugin-a", b"k"), Some(b"v1".to_vec()));
        assert_eq!(kv.get("plugin-b", b"k"), Some(b"v2".to_vec()));
        assert_eq!(kv.get("plugin-c", b"k"), None);
    }

    #[test]
    fn kv_overwrite_is_idempotent() {
        let kv = KvBackend::new();
        kv.set("p", b"k".to_vec(), b"v1".to_vec());
        kv.set("p", b"k".to_vec(), b"v2".to_vec());
        assert_eq!(kv.get("p", b"k"), Some(b"v2".to_vec()));
        assert_eq!(kv.len("p"), 1);
    }

    #[test]
    fn kv_delete_idempotent_on_missing() {
        let kv = KvBackend::new();
        kv.delete("p", b"never-set");
        kv.set("p", b"k".to_vec(), b"v".to_vec());
        kv.delete("p", b"k");
        assert_eq!(kv.get("p", b"k"), None);
    }

    #[test]
    fn kv_list_keys_empty_namespace_is_empty() {
        let kv = KvBackend::new();
        assert!(kv.list_keys("nobody", b"").is_empty());
    }

    #[test]
    fn kv_list_keys_filters_by_prefix() {
        let kv = KvBackend::new();
        kv.set("p", b"budget/a".to_vec(), b"1".to_vec());
        kv.set("p", b"budget/b".to_vec(), b"2".to_vec());
        kv.set("p", b"region_map".to_vec(), b"3".to_vec());

        // No prefix → every key (order-independent).
        let mut all = kv.list_keys("p", b"");
        all.sort();
        assert_eq!(all, vec!["budget/a", "budget/b", "region_map"]);

        // Prefix filter keeps only the matching keys.
        let mut budget = kv.list_keys("p", b"budget/");
        budget.sort();
        assert_eq!(budget, vec!["budget/a", "budget/b"]);
    }

    #[test]
    fn kv_value_cap_rejects_oversized_value() {
        let kv = KvBackend::with_limits(4, 0, 0, 0);
        // 4 bytes is exactly the cap — allowed.
        assert!(kv.set("p", b"k".to_vec(), b"1234".to_vec()));
        // 5 bytes exceeds it — rejected, store unchanged.
        assert!(!kv.set("p", b"k".to_vec(), b"12345".to_vec()));
        assert_eq!(kv.get("p", b"k"), Some(b"1234".to_vec()));
    }

    #[test]
    fn kv_value_cap_also_bounds_key_length() {
        let kv = KvBackend::with_limits(4, 0, 0, 0);
        // A 4-byte key is at the cap — allowed.
        assert!(kv.set("p", b"kkkk".to_vec(), b"v".to_vec()));
        // A 5-byte key exceeds the cap — rejected, store unchanged.
        assert!(!kv.set("p", b"kkkkk".to_vec(), b"v".to_vec()));
        assert_eq!(kv.get("p", b"kkkkk"), None);
        assert_eq!(kv.len("p"), 1);
    }

    #[test]
    fn kv_namespace_cap_blocks_new_plugins_but_allows_existing() {
        let kv = KvBackend::with_limits(0, 0, 2, 0);
        // Two distinct namespaces fit under the cap of 2.
        assert!(kv.set("a", b"k".to_vec(), b"1".to_vec()));
        assert!(kv.set("b", b"k".to_vec(), b"2".to_vec()));
        // A third distinct namespace would exceed it — rejected, and no
        // empty namespace is left behind.
        assert!(!kv.set("c", b"k".to_vec(), b"3".to_vec()));
        assert_eq!(kv.get("c", b"k"), None);
        assert!(kv.list_keys("c", b"").is_empty());
        // Writing MORE keys into an already-present namespace is always
        // allowed — the namespace count stays constant.
        assert!(kv.set("a", b"k2".to_vec(), b"9".to_vec()));
        assert_eq!(kv.len("a"), 2);
    }

    #[test]
    fn kv_delete_reclaims_empty_namespace_slot() {
        // With a namespace cap of 1, draining the sole namespace must
        // free its slot so a different namespace can then be created.
        let kv = KvBackend::with_limits(0, 0, 1, 0);
        assert!(kv.set("a", b"k".to_vec(), b"1".to_vec()));
        // Cap is full — a second namespace is refused.
        assert!(!kv.set("b", b"k".to_vec(), b"2".to_vec()));
        // Drain "a"; its now-empty namespace is dropped, freeing a slot.
        kv.delete("a", b"k");
        assert_eq!(kv.len("a"), 0);
        // The reclaimed slot lets a fresh namespace be created.
        assert!(kv.set("b", b"k".to_vec(), b"2".to_vec()));
        assert_eq!(kv.get("b", b"k"), Some(b"2".to_vec()));
    }

    #[test]
    fn kv_key_count_cap_blocks_new_keys_but_allows_overwrite() {
        let kv = KvBackend::with_limits(0, 2, 0, 0);
        assert!(kv.set("p", b"a".to_vec(), b"1".to_vec()));
        assert!(kv.set("p", b"b".to_vec(), b"2".to_vec()));
        // Third distinct key would exceed the cap of 2 — rejected.
        assert!(!kv.set("p", b"c".to_vec(), b"3".to_vec()));
        assert_eq!(kv.len("p"), 2);
        // Overwriting an existing key under a full cap still succeeds.
        assert!(kv.set("p", b"a".to_vec(), b"updated".to_vec()));
        assert_eq!(kv.get("p", b"a"), Some(b"updated".to_vec()));
        assert_eq!(kv.len("p"), 2);
    }

    #[test]
    fn kv_zero_caps_mean_unlimited() {
        let kv = KvBackend::with_limits(0, 0, 0, 0);
        // A large value and many keys both succeed under 0 = unlimited.
        assert!(kv.set("p", b"big".to_vec(), vec![0u8; 1_000_000]));
        for i in 0..1000u32 {
            assert!(kv.set("p", i.to_le_bytes().to_vec(), b"v".to_vec()));
        }
        assert_eq!(kv.len("p"), 1001);
    }

    #[test]
    fn kv_total_bytes_cap_counts_key_value_and_namespace() {
        // Cap of 10 total bytes. The first write charges the namespace
        // name "p" (1) + key "k" (1) + value "abc" (3) = 5 bytes — fits.
        let kv = KvBackend::with_limits(0, 0, 0, 10);
        assert!(kv.set("p", b"k".to_vec(), b"abc".to_vec()));
        // A second key in the SAME namespace: key "k2" (2) + value
        // "xy" (2) = +4 → total 9 (the namespace name is not recounted).
        assert!(kv.set("p", b"k2".to_vec(), b"xy".to_vec()));
        // A further +2 bytes (key "z" + value "q") would reach 11 > 10 —
        // rejected, and the store is left unchanged.
        assert!(!kv.set("p", b"z".to_vec(), b"q".to_vec()));
        assert_eq!(kv.get("p", b"z"), None);
        assert_eq!(kv.len("p"), 2);
    }

    #[test]
    fn kv_total_bytes_cap_charges_overwrite_value_delta_only() {
        // Cap 8. Namespace "p" (1) + key "k" (1) + value "aa" (2) = 4.
        let kv = KvBackend::with_limits(0, 0, 0, 8);
        assert!(kv.set("p", b"k".to_vec(), b"aa".to_vec()));
        // Overwrite with a 4-byte value: only the value delta (+2) is
        // charged (key/namespace already counted) → total 6, fits.
        assert!(kv.set("p", b"k".to_vec(), b"aaaa".to_vec()));
        assert_eq!(kv.get("p", b"k"), Some(b"aaaa".to_vec()));
        // Overwrite with a 7-byte value: delta +3 → total 9 > 8 —
        // rejected, and the previous value survives intact.
        assert!(!kv.set("p", b"k".to_vec(), b"aaaaaaa".to_vec()));
        assert_eq!(kv.get("p", b"k"), Some(b"aaaa".to_vec()));
    }

    #[test]
    fn kv_total_bytes_cap_reclaimed_on_delete() {
        // Cap 6: namespace "p" (1) + key "k" (1) + value "aaaa" (4) = 6,
        // which fills the cap exactly.
        let kv = KvBackend::with_limits(0, 0, 0, 6);
        assert!(kv.set("p", b"k".to_vec(), b"aaaa".to_vec()));
        // No room for anything more.
        assert!(!kv.set("p", b"k2".to_vec(), b"z".to_vec()));
        // Deleting the sole key drains the namespace and reclaims all 6
        // bytes (key + value + namespace name), so a fresh write of the
        // same size into a different namespace now fits.
        kv.delete("p", b"k");
        assert!(kv.set("q", b"k".to_vec(), b"aaaa".to_vec()));
        assert_eq!(kv.get("q", b"k"), Some(b"aaaa".to_vec()));
    }

    #[test]
    fn counter_backend_enforces_isolation_caps_overflow_and_windows() {
        let c = CounterBackend::with_limits(8, 2, 2);
        assert_eq!(c.get("a", b"k"), None);
        assert_eq!(
            c.try_add_within("a", b"k", 2, 3),
            Some(CounterOutcome::Allowed(2))
        );
        assert_eq!(
            c.try_add_within("a", b"k", 2, 3),
            Some(CounterOutcome::Exceeded(2))
        );
        assert_eq!(c.get("a", b"k"), Some(2));
        // Separate plugin namespace is isolated.
        assert_eq!(c.get("b", b"k"), None);
        assert_eq!(c.add("b", b"k", 10), Some(10));
        // Plugin namespace cap of 2 blocks "c".
        assert_eq!(c.add("c", b"k", 1), None);
        // Key cap of 2 per plugin blocks third key in "a", oversized key refused.
        assert_eq!(c.add("a", b"k2", 1), Some(1));
        assert_eq!(c.add("a", b"k3", 1), None);
        assert_eq!(c.add("a", b"123456789", 1), None);
        // Exceeded budget does not insert a phantom key when key is absent.
        assert_eq!(
            c.try_add_within("a", b"k3", 5, 3),
            Some(CounterOutcome::Exceeded(0))
        );
        // Overflow fails closed.
        assert_eq!(c.add("a", b"k", i64::MAX), None);
        // Reset reclaims namespace slot when drained.
        c.reset("b", b"k");
        assert_eq!(c.add("c", b"k", 7), Some(7));

        // Monotonic window counter resets when window elapses.
        let wc = CounterBackend::new();
        assert_eq!(
            wc.window_try_add("p", b"w", 1, 2, 1_000, 100),
            Some(CounterOutcome::Allowed(1))
        );
        assert_eq!(
            wc.window_try_add("p", b"w", 1, 2, 1_000, 500),
            Some(CounterOutcome::Allowed(2))
        );
        assert_eq!(
            wc.window_try_add("p", b"w", 1, 2, 1_000, 900),
            Some(CounterOutcome::Exceeded(2))
        );
        assert_eq!(
            wc.window_try_add("p", b"w", 1, 2, 1_000, 1_100),
            Some(CounterOutcome::Allowed(1))
        );
        assert_eq!(wc.window_try_add("p", b"w", 1, 2, 0, 1_200), None);
    }
}
