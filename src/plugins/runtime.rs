//! WASM Plugin Runtime
//!
//! Real wasmtime-backed plugin executor.
//!
//! ## ABI
//!
//! Plugins export, at minimum:
//!
//! - `memory` (default linear memory).
//! - `alloc(size: i32) -> i32` — host calls this to obtain a slot
//!   in plugin memory it can write input bytes into.
//! - `dealloc(ptr: i32, size: i32)` — host calls this to free either
//!   the input slot (after the call) or the output slot (after the
//!   host has read the result).
//! - One function per declared hook, with one of two signatures:
//!   - **Result-returning hooks** (`pre_query`, `route`,
//!     `authenticate`, `rewrite`): `(ptr: i32, len: i32) -> i64`
//!     where the i64 is `(result_ptr << 32) | result_len`.
//!     `result_ptr == 0 && result_len == 0` is a valid "no result"
//!     reply (host treats it as the default per-hook outcome).
//!   - **Observer hooks** (`post_query`, `metrics`, `on_connect`,
//!     `on_disconnect`): `(ptr: i32, len: i32)` with no return —
//!     the host ignores any output the plugin may have written.
//!
//! The runtime tries the result-returning signature first; if the
//! exported function has the no-return shape it falls back.
//!
//! [`WasmPluginRuntime::instantiate`] checks these exports, and links the
//! module's imports, when a plugin is loaded: a module that cannot be called
//! is refused then rather than failing every hook call later.
//!
//! ## Limits
//!
//! Each call runs in a fresh `Store` bounded by the plugin's memory limit
//! (`[plugins] memory_limit_mb`, or a lower `max_memory` from its manifest:
//! growing past it fails, an initial memory above it fails instantiation),
//! by `timeout_ms` (epoch interruption) and, when `fuel_metering` is on, by
//! `fuel_limit`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use wasmtime::{Engine, Instance, InstancePre, Linker, Memory, Module, Store, TypedFunc};

use super::config::PluginRuntimeConfig;
use super::host_imports::{
    register_abi_1_1_imports, register_crypto_imports, register_kv_imports, CounterBackend,
    KvBackend, StoreCtx,
};
use super::sandbox::{PluginSandbox, ResourceLimits, SecurityPolicy};
use super::{
    AuthRequest, AuthResult, HookType, PluginMetadata, PreQueryResult, QueryContext, RouteResult,
};

/// Plugin ABI version (`major.minor`).
///
/// Plugins omitting both a `helios_abi_version` export and custom section are
/// treated as ABI `1.0` for full backward compatibility. Plugins declaring a
/// different major version or a minor version newer than [`HOST_ABI_VERSION`]
/// are refused at instantiation time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AbiVersion {
    pub major: u16,
    pub minor: u16,
}

impl AbiVersion {
    /// Original ABI version (KV + crypto host imports, no version marker required).
    pub const V1_0: Self = Self { major: 1, minor: 0 };
    /// ABI 1.1 (adds monotonic clock, atomic counters, and version check).
    pub const V1_1: Self = Self { major: 1, minor: 1 };

    /// Encode as `(major << 16) | minor`.
    pub const fn encode_i32(self) -> i32 {
        (((self.major as u32) << 16) | (self.minor as u32)) as i32
    }

    /// Decode from `(major << 16) | minor`, rejecting negative values.
    pub const fn from_i32(raw: i32) -> Option<Self> {
        if raw < 0 {
            return None;
        }
        let bits = raw as u32;
        Some(Self {
            major: (bits >> 16) as u16,
            minor: (bits & 0xFFFF) as u16,
        })
    }

    /// Parse `"major.minor"` (UTF-8 custom section payload).
    pub fn parse_str(s: &str) -> Option<Self> {
        let (maj, min) = s.trim().split_once('.')?;
        let major = maj.parse::<u16>().ok()?;
        let minor = min.parse::<u16>().ok()?;
        Some(Self { major, minor })
    }
}

impl std::fmt::Display for AbiVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

/// Highest ABI version supported by this runtime host.
pub const HOST_ABI_VERSION: AbiVersion = AbiVersion::V1_1;

/// Error types for plugin operations
#[derive(Debug, Clone)]
pub enum PluginError {
    /// Failed to load plugin
    LoadError(String),

    /// Failed to instantiate plugin
    InstantiationError(String),

    /// Plugin execution failed
    ExecutionError(String),

    /// Plugin timed out
    Timeout(String),

    /// Memory limit exceeded
    MemoryExceeded(String),

    /// Security policy violation
    SecurityViolation(String),

    /// Invalid plugin manifest
    InvalidManifest(String),

    /// Hook not found
    HookNotFound(String),

    /// Internal runtime error
    RuntimeError(String),
}

impl std::fmt::Display for PluginError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PluginError::LoadError(msg) => write!(f, "Load error: {}", msg),
            PluginError::InstantiationError(msg) => write!(f, "Instantiation error: {}", msg),
            PluginError::ExecutionError(msg) => write!(f, "Execution error: {}", msg),
            PluginError::Timeout(msg) => write!(f, "Timeout: {}", msg),
            PluginError::MemoryExceeded(msg) => write!(f, "Memory exceeded: {}", msg),
            PluginError::SecurityViolation(msg) => write!(f, "Security violation: {}", msg),
            PluginError::InvalidManifest(msg) => write!(f, "Invalid manifest: {}", msg),
            PluginError::HookNotFound(msg) => write!(f, "Hook not found: {}", msg),
            PluginError::RuntimeError(msg) => write!(f, "Runtime error: {}", msg),
        }
    }
}

impl std::error::Error for PluginError {}

/// Plugin state
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PluginState {
    /// Plugin is loading
    Loading,

    /// Plugin is ready
    Running,

    /// Plugin is paused
    Paused,

    /// Plugin has errored
    Error(String),

    /// Plugin is unloading
    Unloading,
}

/// A loaded and instantiated plugin
pub struct LoadedPlugin {
    /// Plugin metadata
    pub metadata: PluginMetadata,

    /// Current state
    pub state: PluginState,

    /// File path
    pub path: PathBuf,

    /// Compiled wasmtime module — cheap to clone (internally Arc'd)
    /// and shared across invocations.
    module: Module,

    /// Pre-resolved instantiation plan (module imports linked against the
    /// runtime's shared `Linker`). Set when the plugin is instantiated, so
    /// per-dispatch cost is `Store::new` + `InstancePre::instantiate` — no
    /// per-call `Linker` allocation, host-import re-registration, or
    /// import-name resolution. (Filled on first use for a plugin built
    /// with [`LoadedPlugin::new`] directly.)
    instance_pre: OnceLock<InstancePre<StoreCtx>>,

    /// Lower-case hex SHA-256 of the module bytes (empty for a plugin
    /// built with [`LoadedPlugin::new`] directly).
    wasm_sha256: String,

    /// Negotiated plugin ABI version (`1.0` if undeclared).
    abi_version: AbiVersion,

    /// Security sandbox
    sandbox: PluginSandbox,

    /// Linear-memory size after the latest call, in bytes.
    memory_used: AtomicUsize,

    /// Fuel the latest call consumed (when metering is on).
    fuel_consumed: AtomicU64,

    /// Creation timestamp
    loaded_at: Instant,

    /// Nanoseconds after `loaded_at` of the latest call, plus one; zero
    /// before the first call. Atomic so concurrent calls never contend.
    last_invoked_ns: AtomicU64,

    /// Invocation count
    invocation_count: AtomicU64,
}

impl LoadedPlugin {
    /// Create a new loaded plugin
    pub fn new(
        metadata: PluginMetadata,
        path: PathBuf,
        module: Module,
        sandbox: PluginSandbox,
    ) -> Self {
        Self {
            metadata,
            state: PluginState::Running,
            path,
            module,
            instance_pre: OnceLock::new(),
            wasm_sha256: String::new(),
            abi_version: AbiVersion::V1_0,
            sandbox,
            memory_used: AtomicUsize::new(0),
            fuel_consumed: AtomicU64::new(0),
            loaded_at: Instant::now(),
            last_invoked_ns: AtomicU64::new(0),
            invocation_count: AtomicU64::new(0),
        }
    }

    /// Security sandbox this plugin runs under
    pub fn sandbox(&self) -> &PluginSandbox {
        &self.sandbox
    }

    /// Lower-case hex SHA-256 of the module bytes.
    pub fn wasm_sha256(&self) -> &str {
        &self.wasm_sha256
    }

    /// Negotiated plugin ABI version (`1.0` for legacy plugins without a version marker).
    pub fn abi_version(&self) -> AbiVersion {
        self.abi_version
    }

    /// Linear-memory size after the latest call, in bytes.
    pub fn memory_used(&self) -> usize {
        self.memory_used.load(Ordering::Relaxed)
    }

    /// Fuel the latest call consumed (zero without fuel metering).
    pub fn fuel_consumed(&self) -> u64 {
        self.fuel_consumed.load(Ordering::Relaxed)
    }

    /// Get invocation count
    pub fn invocation_count(&self) -> u64 {
        self.invocation_count.load(Ordering::Relaxed)
    }

    /// Get uptime
    pub fn uptime(&self) -> Duration {
        self.loaded_at.elapsed()
    }

    /// Get last invoked time
    pub fn last_invoked(&self) -> Option<Instant> {
        match self.last_invoked_ns.load(Ordering::Relaxed) {
            0 => None,
            n => Some(self.loaded_at + Duration::from_nanos(n - 1)),
        }
    }

    /// Record an invocation
    pub fn record_invocation(&self) {
        self.invocation_count.fetch_add(1, Ordering::Relaxed);
        let since = u64::try_from(self.loaded_at.elapsed().as_nanos()).unwrap_or(u64::MAX - 1);
        self.last_invoked_ns
            .store(since.saturating_add(1), Ordering::Relaxed);
    }
}

/// WASM plugin runtime
pub struct WasmPluginRuntime {
    /// Runtime configuration
    config: PluginRuntimeConfig,

    /// wasmtime engine — shared across all plugins. Compiles modules
    /// once; modules cheaply share a reference to it.
    engine: Engine,

    /// Shared host-import linker, built once with the `env::*` KV and
    /// crypto imports. Reused to pre-resolve every plugin's instantiation
    /// plan instead of allocating a fresh `Linker` and re-registering host
    /// functions on every hook call.
    linker: Linker<StoreCtx>,

    /// Stop flag for the background epoch ticker thread (see `new`).
    epoch_stop: Arc<AtomicBool>,

    /// Per-plugin KV backend bridged into wasmtime imports. Survives
    /// across calls so plugins can persist state between hooks.
    kv: KvBackend,

    /// Per-plugin atomic counter backend backing ABI 1.1 counter imports.
    counters: CounterBackend,

    /// Compiled modules by the SHA-256 of their bytes (when
    /// `cache_modules` is on). A reload of unchanged bytes — a sidecar or
    /// trust-root change, a rename — reuses the compiled module instead of
    /// compiling it again. The plugin manager keeps it to the modules of
    /// loaded plugins ([`WasmPluginRuntime::retain_modules`]).
    module_cache: RwLock<HashMap<String, Module>>,

    /// Default security policy
    default_policy: SecurityPolicy,

    /// Creation timestamp
    created_at: Instant,
}

impl WasmPluginRuntime {
    /// Create a new WASM runtime
    pub fn new(config: &PluginRuntimeConfig) -> Result<Self, PluginError> {
        if config.enable_threads {
            return Err(PluginError::RuntimeError(
                "enable_threads: this build's WebAssembly engine has no threads support \
                 (shared memories); leave it off"
                    .to_string(),
            ));
        }
        if let Some(dir) = &config.cache_dir {
            return Err(PluginError::RuntimeError(format!(
                "cache_dir {}: compiled modules are not cached on disk (loading native code \
                 from a directory would bypass the plugin signature check); leave it unset — \
                 cache_modules keeps compiled modules in memory",
                dir.display()
            )));
        }
        let mut engine_config = wasmtime::Config::new();
        if config.fuel_metering {
            engine_config.consume_fuel(true);
        }
        // Relaxed SIMD builds on SIMD: both follow `enable_simd`.
        engine_config.wasm_simd(config.enable_simd);
        engine_config.wasm_relaxed_simd(config.enable_simd);
        // Epoch-based interrupts let us bound execution time without
        // polling fuel from inside the call.
        engine_config.epoch_interruption(true);

        let engine = Engine::new(&engine_config)
            .map_err(|e| PluginError::RuntimeError(format!("wasmtime engine init: {}", e)))?;

        // Build the host-import linker once. The KV/crypto imports read
        // their state from each call's `Store` data (Caller<StoreCtx>), so
        // a single shared linker is correct across all plugins and calls.
        let mut linker: Linker<StoreCtx> = Linker::new(&engine);
        register_kv_imports(&mut linker)?;
        register_crypto_imports(&mut linker)?;
        register_abi_1_1_imports(&mut linker)?;

        // Background epoch ticker: bumps the engine epoch every ~1ms so
        // that per-call epoch deadlines actually enforce a wall-clock
        // timeout on plugin execution (previously the deadline was set to
        // u64::MAX, so the configured timeout was never enforced). A
        // std::thread is used so enforcement works with or without a tokio
        // runtime; it exits within ~1ms of the runtime being dropped.
        let epoch_stop = Arc::new(AtomicBool::new(false));
        {
            let engine = engine.clone();
            let stop = epoch_stop.clone();
            std::thread::Builder::new()
                .name("wasm-epoch-ticker".into())
                .spawn(move || {
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(1));
                        engine.increment_epoch();
                    }
                })
                .ok();
        }

        let default_policy = SecurityPolicy {
            allowed_hosts: vec!["localhost".to_string()],
            allowed_paths: vec![config.plugin_dir.clone()],
            max_memory: config.memory_limit,
            max_execution_time: config.timeout,
            allow_network: false,
            allow_filesystem: false,
        };

        Ok(Self {
            config: config.clone(),
            engine,
            linker,
            epoch_stop,
            kv: KvBackend::with_limits(
                config.kv_max_value_bytes,
                config.kv_max_keys_per_plugin,
                config.kv_max_plugins,
                config.kv_max_total_bytes,
            ),
            counters: CounterBackend::with_limits(
                config.kv_max_value_bytes,
                config.kv_max_keys_per_plugin,
                config.kv_max_plugins,
            ),
            module_cache: RwLock::new(HashMap::new()),
            default_policy,
            created_at: Instant::now(),
        })
    }

    /// Expose the per-plugin KV backend so admin/test code can seed
    /// or inspect a plugin's state without going through WASM.
    pub fn kv(&self) -> &KvBackend {
        &self.kv
    }

    /// Expose the shared per-plugin atomic counter backend (ABI 1.1).
    pub fn counters(&self) -> &CounterBackend {
        &self.counters
    }
    /// Expose the engine so tests can build new `Store`s against it.
    #[cfg(test)]
    pub(crate) fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Expose the runtime config so the plugin manager can consult
    /// fields it owns (e.g. `trust_root`) without holding a separate
    /// copy.
    pub fn config(&self) -> &PluginRuntimeConfig {
        &self.config
    }

    /// Instantiate a plugin from manifest and WASM bytes
    pub fn instantiate(
        &self,
        manifest: &super::loader::PluginManifest,
        wasm_bytes: &[u8],
    ) -> Result<LoadedPlugin, PluginError> {
        // Validate WASM module (basic magic number check)
        if wasm_bytes.len() < 8 {
            return Err(PluginError::LoadError("WASM module too small".to_string()));
        }

        // WASM magic number: 0x00 0x61 0x73 0x6d (\\0asm)
        if &wasm_bytes[0..4] != b"\x00asm" {
            return Err(PluginError::LoadError(
                "Invalid WASM magic number".to_string(),
            ));
        }

        // Build metadata from manifest
        let metadata = PluginMetadata {
            name: manifest.name.clone(),
            version: manifest.version.clone(),
            description: manifest.description.clone(),
            author: manifest.author.clone(),
            hooks: manifest.hooks.clone(),
            permissions: manifest.permissions.clone(),
            min_memory: manifest.min_memory,
            max_memory: manifest.max_memory.min(self.config.memory_limit),
        };

        // Build sandbox with merged policy
        let resource_limits = ResourceLimits {
            max_memory: metadata.max_memory,
            max_execution_time: self.config.timeout,
            max_fuel: if self.config.fuel_metering {
                Some(self.config.fuel_limit)
            } else {
                None
            },
            max_table_elements: 10000,
            max_instances: 1,
        };

        let sandbox = PluginSandbox::new(
            self.default_policy.clone(),
            resource_limits,
            manifest.permissions.clone(),
        );

        // Compile via wasmtime — this validates the module and produces
        // an Arc-wrapped Module ready for repeated instantiation — unless
        // the same bytes are already compiled.
        let digest = crate::plugin_artefact::sha256_hex(wasm_bytes);
        let cached = if self.config.cache_modules {
            self.module_cache.read().get(&digest).cloned()
        } else {
            None
        };
        let module = match cached {
            Some(module) => module,
            None => {
                let module = Module::from_binary(&self.engine, wasm_bytes).map_err(|e| {
                    PluginError::InstantiationError(format!("wasmtime compile: {}", e))
                })?;
                if self.config.cache_modules {
                    self.module_cache
                        .write()
                        .insert(digest.clone(), module.clone());
                }
                module
            }
        };

        // Refuse a module the hooks cannot call, and link its imports now:
        // a plugin that would fail every call is refused at load.
        check_exports(&module, &metadata.name, &metadata.hooks)?;
        let instance_pre = self.linker.instantiate_pre(&module).map_err(|e| {
            PluginError::InstantiationError(format!("link {}: {}", metadata.name, e))
        })?;
        let abi_version = self.check_abi_version(
            &module,
            &instance_pre,
            wasm_bytes,
            &metadata.name,
            metadata.max_memory,
        )?;

        let mut plugin = LoadedPlugin::new(metadata, manifest.path.clone(), module, sandbox);
        plugin.wasm_sha256 = digest;
        plugin.abi_version = abi_version;
        plugin.instance_pre = OnceLock::from(instance_pre);
        Ok(plugin)
    }

    /// Drop compiled modules no loaded plugin uses: keep only the digests
    /// in `live` (the plugin manager passes its plugins' `wasm_sha256`).
    pub fn retain_modules<'a>(&self, live: impl IntoIterator<Item = &'a str>) {
        let live: std::collections::HashSet<&str> = live.into_iter().collect();
        self.module_cache
            .write()
            .retain(|digest, _| live.contains(digest.as_str()));
    }

    /// Call a hook on a plugin via wasmtime.
    ///
    /// 1. Build a fresh `Store` (wasmtime stores are not Sync, so each
    ///    invocation is isolated), bounded by the plugin's memory limit.
    /// 2. Apply fuel metering (per-call fuel cap) when configured, and the
    ///    epoch deadline for `timeout`.
    /// 3. Instantiate the module from its pre-linked plan (the runtime's
    ///    host imports: KV and crypto).
    /// 4. Look up `memory`, `alloc`, `dealloc`, and the named hook
    ///    function exports.
    /// 5. Allocate a slot in plugin memory, write `args`, call the
    ///    hook, decode `(result_ptr, result_len)`, copy the result
    ///    bytes out.
    /// 6. Free both input and output slots via `dealloc`.
    /// 7. Drop the store; the plugin's per-call state is gone.
    pub fn call_hook(
        &self,
        plugin: &LoadedPlugin,
        hook: HookType,
        args: &[u8],
    ) -> Result<Vec<u8>, PluginError> {
        // Check if plugin supports this hook
        if !plugin.metadata.hooks.contains(&hook) {
            return Err(PluginError::HookNotFound(format!(
                "Plugin {} does not support hook {:?}",
                plugin.metadata.name, hook
            )));
        }

        // Check state
        if plugin.state != PluginState::Running {
            return Err(PluginError::ExecutionError(format!(
                "Plugin {} is not running (state: {:?})",
                plugin.metadata.name, plugin.state
            )));
        }

        // Record invocation
        plugin.record_invocation();

        // Fail fast before instantiating WASM if the serialized input cannot
        // fit within the plugin's linear-memory ceiling or ABI i32 length.
        let in_len = i32::try_from(args.len()).map_err(|_| {
            PluginError::MemoryExceeded(format!(
                "plugin {} input exceeds ABI i32 limit ({} bytes)",
                plugin.metadata.name,
                args.len()
            ))
        })?;
        if args.len() > plugin.metadata.max_memory {
            return Err(PluginError::MemoryExceeded(format!(
                "plugin {} input ({} bytes) exceeds memory limit ({} bytes)",
                plugin.metadata.name,
                args.len(),
                plugin.metadata.max_memory
            )));
        }

        // Fresh per-call store; not Sync, so we never share across calls.
        // The data carries the plugin's identity + a clone of the shared
        // KV backend so host imports can route to the right namespace.
        let store_ctx = StoreCtx {
            plugin_name: plugin.metadata.name.clone(),
            kv: self.kv.clone(),
            counters: self.counters.clone(),
            monotonic_origin: self.created_at,
            limits: wasmtime::StoreLimitsBuilder::new()
                .memory_size(plugin.metadata.max_memory)
                .instances(1)
                .build(),
        };
        let mut store: Store<StoreCtx> = Store::new(&self.engine, store_ctx);
        store.limiter(|ctx| &mut ctx.limits);
        if self.config.fuel_metering {
            // wasmtime's set_fuel returns Result; cap is per-call.
            store
                .set_fuel(self.config.fuel_limit)
                .map_err(|e| PluginError::RuntimeError(format!("set_fuel: {}", e)))?;
        }
        // Epoch interruption was enabled at engine init and a background
        // ticker bumps the engine epoch every ~1ms. Set the deadline to
        // `timeout` worth of ticks so a runaway plugin traps at its
        // configured wall-clock timeout instead of blocking the caller
        // indefinitely. (Set after Store::new, before the call.)
        let deadline_ticks = self.config.timeout.as_millis().max(1).min(u64::MAX as u128) as u64;
        store.set_epoch_deadline(deadline_ticks);

        // Instantiate from the plugin's pre-resolved plan, computed once
        // against the runtime's shared host-import linker and cached on the
        // plugin. Per call this is just a linear-memory/table init — no
        // Linker allocation, no host-import re-registration, no import-name
        // resolution.
        let instance_pre = match plugin.instance_pre.get() {
            Some(ip) => ip,
            None => {
                let ip = self.linker.instantiate_pre(&plugin.module).map_err(|e| {
                    PluginError::InstantiationError(format!(
                        "pre-instantiate {}: {}",
                        plugin.metadata.name, e
                    ))
                })?;
                // Race-tolerant: if another thread set it first, keep theirs.
                let _ = plugin.instance_pre.set(ip);
                plugin.instance_pre.get().expect("just set")
            }
        };
        let instance = instance_pre.instantiate(&mut store).map_err(|e| {
            PluginError::InstantiationError(format!("instantiate {}: {}", plugin.metadata.name, e))
        })?;

        let memory = instance.get_memory(&mut store, "memory").ok_or_else(|| {
            PluginError::ExecutionError(format!(
                "plugin {} does not export `memory`",
                plugin.metadata.name
            ))
        })?;

        let alloc = get_typed::<_, i32, i32>(&instance, &mut store, "alloc")?;
        let dealloc = get_typed::<_, (i32, i32), ()>(&instance, &mut store, "dealloc")?;

        // Allocate input slot inside the plugin's address space and
        // copy `args` in.
        let in_ptr = alloc
            .call(&mut store, in_len)
            .map_err(|e| PluginError::ExecutionError(format!("alloc({}): {}", in_len, e)))?;
        if in_len > 0 {
            if in_ptr <= 0 {
                return Err(PluginError::ExecutionError(format!(
                    "alloc({}) returned invalid pointer {}",
                    in_len, in_ptr
                )));
            }
            write_memory(&memory, &mut store, in_ptr, args)?;
        }

        // Try the result-returning ABI first; if the export has the
        // observer ABI (no return), fall back to that.
        let export_name = hook.export_name();
        let result_bytes = match get_typed::<_, (i32, i32), i64>(&instance, &mut store, export_name)
        {
            Ok(hook_fn) => {
                let packed = hook_fn.call(&mut store, (in_ptr, in_len)).map_err(|e| {
                    PluginError::ExecutionError(format!("hook {} call: {}", export_name, e))
                })?;
                let out_ptr = (packed >> 32) as i32;
                let out_len = (packed & 0xFFFF_FFFF) as i32;
                if out_len < 0 || (out_len > 0 && out_ptr < 0) {
                    return Err(PluginError::ExecutionError(format!(
                        "hook {} returned invalid slice ({}, {})",
                        export_name, out_ptr, out_len
                    )));
                }
                if out_len > 0 {
                    let bytes = read_memory(&memory, &store, out_ptr, out_len)?;
                    // Free the plugin-allocated output slot.
                    let _ = dealloc.call(&mut store, (out_ptr, out_len));
                    bytes
                } else {
                    Vec::new()
                }
            }
            Err(_) => {
                // Observer ABI: (i32, i32) → ()
                let observer = get_typed::<_, (i32, i32), ()>(&instance, &mut store, export_name)?;
                observer.call(&mut store, (in_ptr, in_len)).map_err(|e| {
                    PluginError::ExecutionError(format!(
                        "observer hook {} call: {}",
                        export_name, e
                    ))
                })?;
                Vec::new()
            }
        };

        // Free the input slot. Best-effort; failure here doesn't
        // abort the call (the store is about to be dropped anyway).
        let _ = dealloc.call(&mut store, (in_ptr, in_len));

        // Update per-plugin instance accounting.
        if self.config.fuel_metering {
            if let Ok(remaining) = store.get_fuel() {
                let consumed = self.config.fuel_limit.saturating_sub(remaining);
                plugin.fuel_consumed.store(consumed, Ordering::Relaxed);
            }
        }
        plugin
            .memory_used
            .store(memory.data_size(&store), Ordering::Relaxed);

        Ok(result_bytes)
    }

    /// Call pre-query hook
    pub fn call_pre_query(
        &self,
        plugin: &LoadedPlugin,
        ctx: &QueryContext,
    ) -> Result<PreQueryResult, PluginError> {
        // Serialize context
        let args = serde_json::to_vec(ctx).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to serialize context: {}", e))
        })?;

        // Call the hook
        let result = self.call_hook(plugin, HookType::PreQuery, &args)?;

        // Deserialize result (or return default)
        if result.is_empty() {
            return Ok(PreQueryResult::Continue);
        }

        serde_json::from_slice(&result).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to deserialize result: {}", e))
        })
    }

    /// Call authenticate hook
    pub fn call_authenticate(
        &self,
        plugin: &LoadedPlugin,
        request: &AuthRequest,
    ) -> Result<AuthResult, PluginError> {
        // Serialize request
        let args = serde_json::to_vec(request).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to serialize request: {}", e))
        })?;

        // Call the hook
        let result = self.call_hook(plugin, HookType::Authenticate, &args)?;

        // Deserialize result (or return default)
        if result.is_empty() {
            return Ok(AuthResult::Defer);
        }

        serde_json::from_slice(&result).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to deserialize result: {}", e))
        })
    }

    /// Call rewrite hook
    pub fn call_rewrite(
        &self,
        plugin: &LoadedPlugin,
        ctx: &QueryContext,
    ) -> Result<PreQueryResult, PluginError> {
        let args = serde_json::to_vec(ctx).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to serialize context: {}", e))
        })?;

        let result = self.call_hook(plugin, HookType::Rewrite, &args)?;

        if result.is_empty() {
            return Ok(PreQueryResult::Continue);
        }

        serde_json::from_slice(&result).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to deserialize result: {}", e))
        })
    }

    /// Call route hook
    pub fn call_route(
        &self,
        plugin: &LoadedPlugin,
        ctx: &QueryContext,
    ) -> Result<RouteResult, PluginError> {
        // Serialize context
        let args = serde_json::to_vec(ctx).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to serialize context: {}", e))
        })?;

        // Call the hook
        let result = self.call_hook(plugin, HookType::Route, &args)?;

        // Deserialize result (or return default)
        if result.is_empty() {
            return Ok(RouteResult::Default);
        }

        serde_json::from_slice(&result).map_err(|e| {
            PluginError::ExecutionError(format!("Failed to deserialize result: {}", e))
        })
    }

    /// Get runtime statistics
    pub fn stats(&self) -> RuntimeStats {
        RuntimeStats {
            uptime: self.created_at.elapsed(),
            cached_modules: self.module_cache.read().len(),
            fuel_metering_enabled: self.config.fuel_metering,
            memory_limit: self.config.memory_limit,
            timeout: self.config.timeout,
        }
    }

    /// Negotiate and verify the plugin's declared ABI version.
    ///
    /// Plugins omitting both a `helios_abi_version` custom section and export
    /// default to ABI `1.0` (backward compatibility). Declared versions must
    /// agree if both are present, have the same major version as
    /// [`HOST_ABI_VERSION`], and not exceed its minor version.
    fn check_abi_version(
        &self,
        module: &Module,
        instance_pre: &InstancePre<StoreCtx>,
        wasm_bytes: &[u8],
        plugin_name: &str,
        max_memory: usize,
    ) -> Result<AbiVersion, PluginError> {
        use wasmtime::ExternType;
        let section_version = read_abi_version_custom_section(wasm_bytes, plugin_name)?;
        let export_version = match module.get_export("helios_abi_version") {
            None => None,
            Some(ExternType::Func(func_ty)) => {
                if func_ty.params().len() != 0
                    || func_ty.results().len() != 1
                    || !func_ty.results().next().is_some_and(|t| t.is_i32())
                {
                    return Err(PluginError::InstantiationError(format!(
                        "plugin {plugin_name}: `helios_abi_version` export must be () -> i32"
                    )));
                }
                let store_ctx = StoreCtx {
                    plugin_name: plugin_name.to_string(),
                    kv: self.kv.clone(),
                    counters: self.counters.clone(),
                    monotonic_origin: self.created_at,
                    limits: wasmtime::StoreLimitsBuilder::new()
                        .memory_size(max_memory)
                        .instances(1)
                        .build(),
                };
                let mut store = Store::new(&self.engine, store_ctx);
                store.limiter(|ctx| &mut ctx.limits);
                if self.config.fuel_metering {
                    store
                        .set_fuel(self.config.fuel_limit)
                        .map_err(|e| PluginError::RuntimeError(format!("set_fuel: {e}")))?;
                }
                let deadline_ticks =
                    self.config.timeout.as_millis().max(1).min(u64::MAX as u128) as u64;
                store.set_epoch_deadline(deadline_ticks);
                let instance = instance_pre.instantiate(&mut store).map_err(|e| {
                    PluginError::InstantiationError(format!(
                        "plugin {plugin_name}: instantiate for ABI check: {e}"
                    ))
                })?;
                let ver_fn = get_typed::<_, (), i32>(&instance, &mut store, "helios_abi_version")?;
                let raw = ver_fn.call(&mut store, ()).map_err(|e| {
                    PluginError::InstantiationError(format!(
                        "plugin {plugin_name}: call `helios_abi_version`: {e}"
                    ))
                })?;
                Some(AbiVersion::from_i32(raw).ok_or_else(|| {
                    PluginError::InstantiationError(format!(
                        "plugin {plugin_name}: invalid `helios_abi_version` return value {raw}"
                    ))
                })?)
            }
            Some(_) => {
                return Err(PluginError::InstantiationError(format!(
                    "plugin {plugin_name}: `helios_abi_version` export is not a function"
                )));
            }
        };

        let declared = match (section_version, export_version) {
            (Some(sec), Some(exp)) if sec != exp => {
                return Err(PluginError::InstantiationError(format!(
                    "plugin {plugin_name}: `helios_abi_version` mismatch between custom section ({sec}) and export ({exp})"
                )));
            }
            (Some(v), _) | (_, Some(v)) => v,
            (None, None) => return Ok(AbiVersion::V1_0),
        };

        if declared.major != HOST_ABI_VERSION.major || declared.minor > HOST_ABI_VERSION.minor {
            return Err(PluginError::InstantiationError(format!(
                "plugin {plugin_name}: incompatible ABI version {declared} (host supports {HOST_ABI_VERSION})"
            )));
        }
        Ok(declared)
    }
}

impl Drop for WasmPluginRuntime {
    fn drop(&mut self) {
        // Signal the epoch ticker thread to exit; it polls the flag every
        // ~1ms and then releases its Engine clone.
        self.epoch_stop.store(true, Ordering::Relaxed);
    }
}

/// Runtime statistics
#[derive(Debug, Clone)]
pub struct RuntimeStats {
    /// Uptime
    pub uptime: Duration,

    /// Number of cached modules
    pub cached_modules: usize,

    /// Whether fuel metering is enabled
    pub fuel_metering_enabled: bool,

    /// Memory limit per plugin
    pub memory_limit: usize,

    /// Execution timeout
    pub timeout: Duration,
}

// Serialization support for hook types — written by hand because the
// types live in `super` and we can't derive without touching every
// field's type chain. Includes hook_context so plugins can read
// per-request attributes (tenant_id, agent_id, ai_traffic, etc).
impl serde::Serialize for QueryContext {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("QueryContext", 5)?;
        state.serialize_field("query", &self.query)?;
        state.serialize_field("normalized", &self.normalized)?;
        state.serialize_field("tables", &self.tables)?;
        state.serialize_field("is_read_only", &self.is_read_only)?;
        state.serialize_field("hook_context", &self.hook_context)?;
        state.end()
    }
}

/// Parse an optional `helios_abi_version` WASM custom section (`"major.minor"` UTF-8).
fn read_abi_version_custom_section(
    wasm_bytes: &[u8],
    plugin_name: &str,
) -> Result<Option<AbiVersion>, PluginError> {
    fn read_uleb128_u32(bytes: &[u8], pos: &mut usize) -> Option<u32> {
        let mut result: u32 = 0;
        let mut shift: u32 = 0;
        loop {
            let b = *bytes.get(*pos)?;
            *pos += 1;
            let low = (b & 0x7f) as u32;
            if shift == 28 && low > 0x0f {
                return None;
            }
            result |= low << shift;
            if b & 0x80 == 0 {
                return Some(result);
            }
            shift += 7;
            if shift > 28 {
                return None;
            }
        }
    }

    if wasm_bytes.len() < 8 {
        return Ok(None);
    }
    let mut pos = 8;
    let mut found: Option<AbiVersion> = None;
    while pos < wasm_bytes.len() {
        let section_id = wasm_bytes[pos];
        pos += 1;
        let Some(section_len) = read_uleb128_u32(wasm_bytes, &mut pos) else {
            return Err(PluginError::InstantiationError(format!(
                "plugin {plugin_name}: malformed WASM section length"
            )));
        };
        let Some(section_end) = pos.checked_add(section_len as usize) else {
            return Err(PluginError::InstantiationError(format!(
                "plugin {plugin_name}: truncated WASM section"
            )));
        };
        let Some(payload) = wasm_bytes.get(pos..section_end) else {
            return Err(PluginError::InstantiationError(format!(
                "plugin {plugin_name}: truncated WASM section"
            )));
        };
        pos = section_end;

        if section_id != 0 {
            continue;
        }
        let mut cpos = 0;
        let Some(name_len) = read_uleb128_u32(payload, &mut cpos) else {
            continue;
        };
        let Some(name_end) = cpos.checked_add(name_len as usize) else {
            continue;
        };
        let Some(name) = payload.get(cpos..name_end) else {
            continue;
        };
        if name != b"helios_abi_version" {
            continue;
        }
        if found.is_some() {
            return Err(PluginError::InstantiationError(format!(
                "plugin {plugin_name}: duplicate `helios_abi_version` custom section"
            )));
        }
        let raw_val = &payload[name_end..];
        let text = std::str::from_utf8(raw_val).map_err(|_| {
            PluginError::InstantiationError(format!(
                "plugin {plugin_name}: `helios_abi_version` custom section is not valid UTF-8"
            ))
        })?;
        let version = AbiVersion::parse_str(text).ok_or_else(|| {
            PluginError::InstantiationError(format!(
                "plugin {plugin_name}: invalid `helios_abi_version` custom section {text:?}"
            ))
        })?;
        found = Some(version);
    }
    Ok(found)
}

/// Check that `module` exports what the ABI calls: `memory`,
/// `alloc(i32) -> i32`, `dealloc(i32, i32)`, and for every hook in `hooks` a
/// function `(i32, i32) -> i64` (result-returning) or `(i32, i32)`
/// (observer).
fn check_exports(module: &Module, plugin: &str, hooks: &[HookType]) -> Result<(), PluginError> {
    use wasmtime::{ExternType, ValType};
    let refuse = |what: String| {
        PluginError::InstantiationError(format!("plugin {plugin} cannot be called: {what}"))
    };
    let func = |name: &str| match module.get_export(name) {
        Some(ExternType::Func(f)) => Ok(f),
        Some(_) => Err(refuse(format!("export `{name}` is not a function"))),
        None => Err(refuse(format!("it does not export `{name}`"))),
    };
    fn i32s(mut types: impl ExactSizeIterator<Item = ValType>, n: usize) -> bool {
        types.len() == n && types.all(|t| t.is_i32())
    }
    match module.get_export("memory") {
        Some(ExternType::Memory(_)) => {}
        _ => return Err(refuse("it does not export `memory`".to_string())),
    }
    let alloc = func("alloc")?;
    if !(i32s(alloc.params(), 1) && i32s(alloc.results(), 1)) {
        return Err(refuse("`alloc` must be (i32) -> i32".to_string()));
    }
    let dealloc = func("dealloc")?;
    if !(i32s(dealloc.params(), 2) && dealloc.results().len() == 0) {
        return Err(refuse("`dealloc` must be (i32, i32) -> ()".to_string()));
    }
    for hook in hooks {
        let name = hook.export_name();
        let f = func(name)?;
        let mut results = f.results();
        let returns = match results.len() {
            0 => true,
            1 => results.next().is_some_and(|t| t.is_i64()),
            _ => false,
        };
        if !(i32s(f.params(), 2) && returns) {
            return Err(refuse(format!(
                "hook `{name}` must be (i32, i32) -> i64 or (i32, i32) -> ()"
            )));
        }
    }
    Ok(())
}

/// Look up a typed exported function on an instance, with a uniform
/// "missing/wrong-shape" error message.
fn get_typed<T, P, R>(
    instance: &Instance,
    store: &mut Store<T>,
    name: &str,
) -> Result<TypedFunc<P, R>, PluginError>
where
    P: wasmtime::WasmParams,
    R: wasmtime::WasmResults,
{
    instance
        .get_typed_func::<P, R>(store, name)
        .map_err(|e| PluginError::ExecutionError(format!("export `{}`: {}", name, e)))
}

/// Copy `bytes` into the plugin's linear memory at `ptr`. Bounds-
/// checked via wasmtime's safe `Memory::write`.
fn write_memory<T>(
    memory: &Memory,
    store: &mut Store<T>,
    ptr: i32,
    bytes: &[u8],
) -> Result<(), PluginError> {
    memory
        .write(store, ptr as usize, bytes)
        .map_err(|e| PluginError::ExecutionError(format!("memory.write @ {}: {}", ptr, e)))
}

/// Copy `len` bytes out of plugin memory starting at `ptr`.
fn read_memory<T>(
    memory: &Memory,
    store: &Store<T>,
    ptr: i32,
    len: i32,
) -> Result<Vec<u8>, PluginError> {
    if len <= 0 {
        return Ok(Vec::new());
    }
    let mut out = vec![0u8; len as usize];
    memory.read(store, ptr as usize, &mut out).map_err(|e| {
        PluginError::ExecutionError(format!("memory.read @ {}+{}: {}", ptr, len, e))
    })?;
    Ok(out)
}

impl serde::Serialize for AuthRequest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("AuthRequest", 5)?;
        state.serialize_field("headers", &self.headers)?;
        state.serialize_field("username", &self.username)?;
        state.serialize_field("password", &self.password)?;
        state.serialize_field("client_ip", &self.client_ip)?;
        state.serialize_field("database", &self.database)?;
        state.end()
    }
}

impl<'de> serde::Deserialize<'de> for PreQueryResult {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Two spellings are on the wire: this proxy's own (`action` with
        // `value` / `data`) and the plugin ABI's (`helios-plugin-abi`:
        // `kind` with `sql` / `reason` / `bytes`), which the first-party
        // plugins write. Reading only the first made every first-party Block
        // and Rewrite a decode error, and the query ran as if the plugin had
        // said nothing. An answer that is neither, or a Rewrite or Cached
        // answer without its payload, is an error (the hook failed), never a
        // silent Continue.
        #[derive(serde::Deserialize)]
        struct Helper {
            #[serde(default)]
            action: Option<String>,
            #[serde(default)]
            kind: Option<String>,
            #[serde(default)]
            value: Option<String>,
            #[serde(default)]
            sql: Option<String>,
            #[serde(default)]
            reason: Option<String>,
            #[serde(default)]
            data: Option<Vec<u8>>,
            #[serde(default)]
            bytes: Option<Vec<u8>>,
        }
        use serde::de::Error as _;

        let helper = Helper::deserialize(deserializer)?;
        let tag = helper
            .action
            .or(helper.kind)
            .ok_or_else(|| D::Error::custom("pre-query result has neither `action` nor `kind`"))?;
        match tag.as_str() {
            "continue" => Ok(PreQueryResult::Continue),
            "rewrite" => helper
                .sql
                .or(helper.value)
                .map(PreQueryResult::Rewrite)
                .ok_or_else(|| D::Error::custom("pre-query rewrite without its SQL")),
            "block" => Ok(PreQueryResult::Block(
                helper
                    .reason
                    .or(helper.value)
                    .unwrap_or_else(|| "blocked by plugin".to_string()),
            )),
            "cached" => helper
                .bytes
                .or(helper.data)
                .map(PreQueryResult::Cached)
                .ok_or_else(|| D::Error::custom("pre-query cached answer without its bytes")),
            other => Err(D::Error::custom(format!(
                "unknown pre-query answer {other:?}"
            ))),
        }
    }
}

impl<'de> serde::Deserialize<'de> for AuthResult {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Helper {
            action: String,
            #[serde(default)]
            identity: Option<IdentityHelper>,
            #[serde(default)]
            message: Option<String>,
        }

        #[derive(serde::Deserialize)]
        struct IdentityHelper {
            user_id: String,
            username: String,
            #[serde(default)]
            roles: Vec<String>,
            #[serde(default)]
            tenant_id: Option<String>,
        }

        let helper = Helper::deserialize(deserializer)?;
        match helper.action.as_str() {
            "success" => {
                let id = helper.identity.unwrap_or(IdentityHelper {
                    user_id: String::new(),
                    username: String::new(),
                    roles: Vec::new(),
                    tenant_id: None,
                });
                Ok(AuthResult::Success(super::Identity {
                    user_id: id.user_id,
                    username: id.username,
                    roles: id.roles,
                    tenant_id: id.tenant_id,
                    claims: std::collections::HashMap::new(),
                }))
            }
            "denied" => Ok(AuthResult::Denied(helper.message.unwrap_or_default())),
            "defer" => Ok(AuthResult::Defer),
            _ => Ok(AuthResult::Defer),
        }
    }
}

impl<'de> serde::Deserialize<'de> for RouteResult {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Helper {
            action: String,
            #[serde(default)]
            target: Option<String>,
            #[serde(default)]
            reason: Option<String>,
        }

        let helper = Helper::deserialize(deserializer)?;
        match helper.action.as_str() {
            "default" => Ok(RouteResult::Default),
            "node" => Ok(RouteResult::Node(helper.target.unwrap_or_default())),
            "primary" => Ok(RouteResult::Primary),
            "standby" => Ok(RouteResult::Standby),
            "branch" => Ok(RouteResult::Branch(helper.target.unwrap_or_default())),
            // Block carries a human-readable reason in its own field so
            // it doesn't overload `target` (which is a node identifier
            // for the other variants).
            "block" => Ok(RouteResult::Block(
                helper
                    .reason
                    .unwrap_or_else(|| "blocked by plugin".to_string()),
            )),
            // An answer the proxy does not know is the hook failing, not a
            // silent default.
            other => Err(serde::de::Error::custom(format!(
                "unknown route answer {other:?}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {

    /// Both spellings of a pre-query answer decode: the proxy's own and the
    /// plugin ABI's (`helios-plugin-abi`, what the first-party plugins write).
    /// An unknown answer or one without its payload is an error, never a
    /// silent Continue.
    #[test]
    fn pre_query_answers_decode_in_both_spellings() {
        let decode = |json: &str| serde_json::from_str::<PreQueryResult>(json);
        for (json, expected) in [
            (r#"{"kind":"continue"}"#, "Continue"),
            (r#"{"action":"continue"}"#, "Continue"),
            (
                r#"{"kind":"block","reason":"budget spent"}"#,
                "Block(budget spent)",
            ),
            (
                r#"{"action":"block","value":"budget spent"}"#,
                "Block(budget spent)",
            ),
            (
                r#"{"kind":"rewrite","sql":"select 'masked'"}"#,
                "Rewrite(select 'masked')",
            ),
            (
                r#"{"action":"rewrite","value":"select 'masked'"}"#,
                "Rewrite(select 'masked')",
            ),
            (r#"{"kind":"cached","bytes":[1,2]}"#, "Cached([1, 2])"),
            (r#"{"action":"cached","data":[1,2]}"#, "Cached([1, 2])"),
        ] {
            let got = match decode(json).unwrap_or_else(|e| panic!("{json}: {e}")) {
                PreQueryResult::Continue => "Continue".to_string(),
                PreQueryResult::Block(r) => format!("Block({r})"),
                PreQueryResult::Rewrite(q) => format!("Rewrite({q})"),
                PreQueryResult::Cached(b) => format!("Cached({b:?})"),
            };
            assert_eq!(got, expected, "{json}");
        }
        for json in [
            r#"{"kind":"blok"}"#,
            r#"{"kind":"rewrite"}"#,
            r#"{"kind":"cached"}"#,
            r#"{"reason":"no tag"}"#,
        ] {
            assert!(decode(json).is_err(), "{json} must not decode");
        }
        assert!(serde_json::from_str::<RouteResult>(r#"{"action":"teleport"}"#).is_err());
    }

    use super::*;

    /// Build a tiny WAT module for runtime tests against a specific
    /// engine. wasmtime requires Module and instantiating Engine to
    /// match — so this takes the runtime's engine rather than
    /// constructing one locally.
    ///
    /// Exports `memory`, `alloc`, `dealloc`, a `pre_query` hook that
    /// ignores its input and returns a fixed payload at offset 1024,
    /// and a `post_query` observer hook.
    fn build_test_module(engine: &Engine) -> Module {
        const PAYLOAD: &[u8] = b"hello-from-wasm";
        let payload_hex: String = PAYLOAD.iter().map(|b| format!("\\{:02x}", b)).collect();
        let wat = format!(
            r#"
            (module
              (memory (export "memory") 1)

              ;; Trivial alloc: always returns offset 4096 (test inputs
              ;; are tiny so non-overlapping reuse is fine here). Real
              ;; plugins ship a real allocator; the runtime only cares
              ;; that `alloc` returns a writable address.
              (func (export "alloc") (param $size i32) (result i32)
                (i32.const 4096))

              (func (export "dealloc") (param $ptr i32) (param $size i32)
                (drop (local.get $ptr))
                (drop (local.get $size)))

              ;; Result-returning hook: writes PAYLOAD at offset 1024 and
              ;; returns (1024 << 32) | PAYLOAD.len.
              (func (export "pre_query")
                (param $in_ptr i32) (param $in_len i32) (result i64)
                (i64.or
                  (i64.shl (i64.const 1024) (i64.const 32))
                  (i64.const {payload_len})))

              ;; Observer hook: takes args, returns nothing.
              (func (export "post_query")
                (param $in_ptr i32) (param $in_len i32)
                (drop (local.get $in_ptr)))

              (data (i32.const 1024) "{payload}")
            )
            "#,
            payload = payload_hex,
            payload_len = PAYLOAD.len(),
        );
        let bytes = wat::parse_str(&wat).expect("wat parses");
        Module::from_binary(engine, &bytes).expect("module compiles")
    }

    /// A module whose `pre_query` hook spins forever — used to prove the
    /// epoch-deadline wall-clock timeout actually interrupts a runaway
    /// plugin instead of blocking the caller indefinitely.
    fn build_spin_module(engine: &Engine) -> Module {
        let wat = r#"
            (module
              (memory (export "memory") 1)
              (func (export "alloc") (param i32) (result i32) (i32.const 4096))
              (func (export "dealloc") (param i32) (param i32))
              (func (export "pre_query") (param i32) (param i32) (result i64)
                (loop $l (br $l))
                (i64.const 0)))
        "#;
        let bytes = wat::parse_str(wat).expect("wat parses");
        Module::from_binary(engine, &bytes).expect("module compiles")
    }

    /// A runaway plugin must trap at its configured timeout (enforced by
    /// the background epoch ticker), not hang the caller. Guarded by a 5s
    /// join so a regression fails fast instead of hanging the test binary.
    #[test]
    fn test_call_hook_enforces_timeout() {
        let config = PluginRuntimeConfig {
            fuel_metering: false, // isolate epoch enforcement from fuel
            timeout: Duration::from_millis(100),
            ..Default::default()
        };
        let runtime = Arc::new(WasmPluginRuntime::new(&config).unwrap());

        let module = build_spin_module(runtime.engine());
        let metadata = PluginMetadata {
            name: "spin".to_string(),
            hooks: vec![HookType::PreQuery],
            ..Default::default()
        };
        let plugin = Arc::new(LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/spin.wasm"),
            module,
            PluginSandbox::default(),
        ));

        let (tx, rx) = std::sync::mpsc::channel();
        {
            let r = runtime.clone();
            let p = plugin.clone();
            std::thread::spawn(move || {
                let res = r.call_hook(&p, HookType::PreQuery, b"{}");
                let _ = tx.send(res.is_err());
            });
        }
        match rx.recv_timeout(Duration::from_secs(5)) {
            Ok(is_err) => assert!(is_err, "runaway plugin should trap with an error"),
            Err(_) => panic!("call_hook did not return within 5s — epoch timeout not enforced"),
        }
    }

    #[test]
    fn test_plugin_error_display() {
        let err = PluginError::LoadError("test".to_string());
        assert!(err.to_string().contains("Load error"));

        let err = PluginError::Timeout("plugin-a".to_string());
        assert!(err.to_string().contains("Timeout"));
    }

    #[test]
    fn test_plugin_state() {
        assert_eq!(PluginState::Running, PluginState::Running);
        assert_ne!(PluginState::Running, PluginState::Paused);
    }

    #[test]
    fn test_runtime_creation() {
        let config = PluginRuntimeConfig::default();
        let runtime = WasmPluginRuntime::new(&config);
        assert!(runtime.is_ok());
    }

    #[test]
    fn test_runtime_stats() {
        let config = PluginRuntimeConfig::default();
        let runtime = WasmPluginRuntime::new(&config).unwrap();
        let stats = runtime.stats();

        assert_eq!(stats.cached_modules, 0);
        assert!(stats.fuel_metering_enabled);
    }

    #[test]
    fn test_loaded_plugin_invocation_count() {
        // Re-use the test module — its compiled `Module` is what
        // the LoadedPlugin needs now that the field is wasmtime-typed.
        let engine = Engine::default();
        let module = build_test_module(&engine);
        let metadata = PluginMetadata::default();
        let sandbox = PluginSandbox::default();
        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/plugin.wasm"),
            module,
            sandbox,
        );

        assert_eq!(plugin.invocation_count(), 0);
        plugin.record_invocation();
        assert_eq!(plugin.invocation_count(), 1);
        plugin.record_invocation();
        assert_eq!(plugin.invocation_count(), 2);
    }

    /// End-to-end: load a WAT-built module, call `pre_query`, observe
    /// the plugin's payload comes back through the (ptr, len) ABI.
    /// This is the killer test that proves the wasmtime path is
    /// real, not a stub.
    #[test]
    fn test_call_hook_roundtrips_real_wasm() {
        let config = PluginRuntimeConfig {
            // Disable fuel metering — the test module is trivial and we
            // don't want to debug fuel exhaustion in unit tests.
            fuel_metering: false,
            ..Default::default()
        };
        let runtime = WasmPluginRuntime::new(&config).unwrap();

        let module = build_test_module(runtime.engine());
        let metadata = PluginMetadata {
            name: "test-roundtrip".to_string(),
            hooks: vec![HookType::PreQuery, HookType::PostQuery],
            ..Default::default()
        };

        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/roundtrip.wasm"),
            module,
            PluginSandbox::default(),
        );
        // Force into Running state — Loading would block.
        // (LoadedPlugin::new already sets Running by default.)

        let bytes = runtime
            .call_hook(&plugin, HookType::PreQuery, b"ignored input")
            .expect("pre_query call");
        assert_eq!(bytes, b"hello-from-wasm");
        assert_eq!(plugin.invocation_count(), 1);

        // Observer ABI: post_query has no return; should yield empty.
        let out = runtime
            .call_hook(&plugin, HookType::PostQuery, b"some bytes")
            .expect("post_query call");
        assert!(out.is_empty());
        assert_eq!(plugin.invocation_count(), 2);
    }

    /// A plugin that doesn't declare a hook in its metadata cannot
    /// invoke that hook even if the WASM exports the function.
    #[test]
    fn test_call_rewrite_executes_wasm_hook() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig::default()).unwrap();
        let bytes = wat::parse_str(
            r#"(module
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "rewrite") (param i32 i32) (result i64)
                   (i64.or (i64.shl (i64.const 1024) (i64.const 32)) (i64.const 36)))
                 (data (i32.const 1024) "{\"kind\":\"rewrite\",\"sql\":\"SELECT 42\"}"))"#,
        )
        .unwrap();
        let module = wasmtime::Module::new(runtime.engine(), &bytes).unwrap();
        let metadata = PluginMetadata {
            hooks: vec![HookType::Rewrite],
            ..Default::default()
        };
        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/rewrite.wasm"),
            module,
            PluginSandbox::default(),
        );
        let ctx = QueryContext {
            query: "SELECT 1".into(),
            normalized: "SELECT ?".into(),
            tables: Vec::new(),
            is_read_only: true,
            hook_context: super::super::HookContext::default(),
        };
        match runtime.call_rewrite(&plugin, &ctx).unwrap() {
            PreQueryResult::Rewrite(sql) => assert_eq!(sql, "SELECT 42"),
            other => panic!("expected Rewrite, got {other:?}"),
        }
    }

    #[test]
    fn test_call_hook_rejects_undeclared_hook() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig::default()).unwrap();
        let module = build_test_module(runtime.engine());
        let metadata = PluginMetadata {
            hooks: vec![], // declares nothing
            ..Default::default()
        };
        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/empty.wasm"),
            module,
            PluginSandbox::default(),
        );
        let err = runtime
            .call_hook(&plugin, HookType::PreQuery, &[])
            .unwrap_err();
        assert!(matches!(err, PluginError::HookNotFound(_)));
    }

    /// Calling a hook whose export name is missing surfaces as
    /// `ExecutionError`, not a panic.
    #[test]
    fn test_call_hook_missing_export_returns_error() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig::default()).unwrap();
        let module = build_test_module(runtime.engine());
        let metadata = PluginMetadata {
            // Declare a hook the test module doesn't export.
            hooks: vec![HookType::Authenticate],
            ..Default::default()
        };
        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/missing.wasm"),
            module,
            PluginSandbox::default(),
        );
        let err = runtime
            .call_hook(&plugin, HookType::Authenticate, &[])
            .unwrap_err();
        assert!(matches!(err, PluginError::ExecutionError(_)));
    }

    /// Build a WAT module that imports kv_set + kv_get from `env` and
    /// calls kv_set on `pre_query`. Used to validate the host-import
    /// bridge end-to-end through wasmtime.
    fn build_kv_test_module(engine: &Engine) -> Module {
        // Layout:
        //   offset 100: 3 bytes "key"
        //   offset 200: 5 bytes "value"
        let wat = r#"
            (module
              (import "env" "kv_set"
                (func $kv_set (param i32 i32 i32 i32) (result i32)))
              (memory (export "memory") 1)

              (data (i32.const 100) "key")
              (data (i32.const 200) "value")

              (func (export "alloc") (param i32) (result i32) (i32.const 4096))
              (func (export "dealloc") (param i32 i32))

              ;; pre_query: kv_set("key", "value"); return 0 (no payload).
              (func (export "pre_query")
                (param $in_ptr i32) (param $in_len i32) (result i64)
                (drop (call $kv_set
                  (i32.const 100) (i32.const 3)
                  (i32.const 200) (i32.const 5)))
                (i64.const 0))
            )
        "#;
        let bytes = wat::parse_str(wat).expect("kv-wat parses");
        Module::from_binary(engine, &bytes).expect("kv module compiles")
    }

    /// Calls a WASM `pre_query` hook that invokes the host's kv_set
    /// import. Verifies the value lands in the runtime's KvBackend
    /// under the plugin's namespace and is readable from Rust.
    #[test]
    fn test_host_kv_import_persists_value() {
        let config = PluginRuntimeConfig {
            fuel_metering: false,
            ..Default::default()
        };
        let runtime = WasmPluginRuntime::new(&config).unwrap();

        let module = build_kv_test_module(runtime.engine());
        let metadata = PluginMetadata {
            name: "kv-test-plugin".to_string(),
            hooks: vec![HookType::PreQuery],
            ..Default::default()
        };

        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/kv.wasm"),
            module,
            PluginSandbox::default(),
        );

        // Sanity: namespace empty before the call.
        assert_eq!(runtime.kv().get("kv-test-plugin", b"key"), None);

        let _ = runtime
            .call_hook(&plugin, HookType::PreQuery, &[])
            .expect("pre_query call");

        // The plugin called kv_set("key", "value") inside WASM; the
        // host should have stored it under this plugin's namespace.
        assert_eq!(
            runtime.kv().get("kv-test-plugin", b"key"),
            Some(b"value".to_vec())
        );
        // And nowhere else.
        assert_eq!(runtime.kv().get("other-plugin", b"key"), None);
    }

    /// Build a WAT module that imports kv_get from `env` and, on
    /// `pre_query`, reads the key "seed" into offset 300 and returns
    /// the packed `(300 << 32) | bytes_written` so the host can read
    /// the value back out of plugin memory.
    fn build_kv_read_test_module(engine: &Engine) -> Module {
        let wat = r#"
            (module
              (import "env" "kv_get"
                (func $kv_get (param i32 i32 i32 i32) (result i32)))
              (memory (export "memory") 1)

              (data (i32.const 100) "seed")

              (func (export "alloc") (param i32) (result i32) (i32.const 4096))
              (func (export "dealloc") (param i32 i32))

              ;; pre_query: kv_get("seed") -> offset 300; return (300<<32)|n.
              (func (export "pre_query")
                (param $in_ptr i32) (param $in_len i32) (result i64)
                (local $n i32)
                (local.set $n (call $kv_get
                  (i32.const 100) (i32.const 4)
                  (i32.const 300) (i32.const 64)))
                (i64.or
                  (i64.shl (i64.const 300) (i64.const 32))
                  (i64.extend_i32_u (local.get $n))))
            )
        "#;
        let bytes = wat::parse_str(wat).expect("kv-read-wat parses");
        Module::from_binary(engine, &bytes).expect("kv-read module compiles")
    }

    /// A value written straight into the `KvBackend` — exactly what the
    /// `PUT /admin/kv/<plugin>/<key>` admin path does — must be visible
    /// to the plugin through its `kv_get` host import.
    #[test]
    fn test_kv_backend_set_visible_to_plugin_kv_get() {
        let config = PluginRuntimeConfig {
            fuel_metering: false,
            ..PluginRuntimeConfig::default()
        };
        let runtime = WasmPluginRuntime::new(&config).unwrap();

        // Seed as the admin PUT path does: into the shared backend
        // under the plugin's namespace.
        assert!(runtime
            .kv()
            .set("kv-read-plugin", b"seed".to_vec(), b"live-value".to_vec()));

        let module = build_kv_read_test_module(runtime.engine());
        let metadata = PluginMetadata {
            name: "kv-read-plugin".to_string(),
            hooks: vec![HookType::PreQuery],
            ..Default::default()
        };

        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/kv-read.wasm"),
            module,
            PluginSandbox::default(),
        );

        // The plugin reads "seed" via kv_get and hands the bytes back;
        // they must equal the host-written value.
        let out = runtime
            .call_hook(&plugin, HookType::PreQuery, &[])
            .expect("pre_query call");
        assert_eq!(&out[..], b"live-value");
    }

    /// Build a WAT module that imports `env.sha256_hex` and exposes a
    /// `pre_query` hook which:
    ///   1. computes sha256_hex over an embedded "abc" payload at
    ///      offset 100 (3 bytes)
    ///   2. writes the 64-byte hex digest at offset 200
    ///   3. returns the packed (200 << 32) | 64
    ///      so the host can read the digest out of plugin memory.
    fn build_sha256_test_module(engine: &Engine) -> Module {
        let wat = r#"
            (module
              (import "env" "sha256_hex"
                (func $sha256_hex (param i32 i32 i32) (result i32)))
              (memory (export "memory") 1)

              (data (i32.const 100) "abc")

              (func (export "alloc") (param i32) (result i32) (i32.const 4096))
              (func (export "dealloc") (param i32 i32))

              (func (export "pre_query")
                (param $in_ptr i32) (param $in_len i32) (result i64)
                (drop (call $sha256_hex
                  (i32.const 100) (i32.const 3)
                  (i32.const 200)))
                (i64.or
                  (i64.shl (i64.const 200) (i64.const 32))
                  (i64.const 64)))
            )
        "#;
        let bytes = wat::parse_str(wat).expect("sha256-wat parses");
        Module::from_binary(engine, &bytes).expect("sha256 module compiles")
    }

    /// RouteResult deserialiser handles the new Block variant via a
    /// `reason` field separate from `target` (which the other variants
    /// use as a node identifier).
    #[test]
    fn test_route_result_deserialises_block_with_reason() {
        let json = r#"{"action":"block","reason":"cross-region read forbidden"}"#;
        let r: RouteResult = serde_json::from_str(json).expect("block deserialises");
        match r {
            RouteResult::Block(reason) => {
                assert_eq!(reason, "cross-region read forbidden");
            }
            other => panic!("expected Block, got {:?}", other),
        }
    }

    /// Block without a reason field falls back to a generic message —
    /// keeps the deserialiser permissive when plugins forget the field.
    #[test]
    fn test_route_result_block_defaults_reason_when_missing() {
        let json = r#"{"action":"block"}"#;
        let r: RouteResult = serde_json::from_str(json).expect("block deserialises");
        match r {
            RouteResult::Block(reason) => {
                assert!(!reason.is_empty(), "default reason should not be empty");
            }
            other => panic!("expected Block, got {:?}", other),
        }
    }

    /// SHA-256 of "abc" is the canonical RFC 6234 test vector. Verifies
    /// the host-import bridge produces real cryptographic output, not
    /// the FNV-flavoured placeholder that audit-chain ships today.
    #[test]
    fn test_host_sha256_import_matches_rfc_6234_vector() {
        const SHA256_OF_ABC: &[u8; 64] =
            b"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

        let config = PluginRuntimeConfig {
            fuel_metering: false,
            ..Default::default()
        };
        let runtime = WasmPluginRuntime::new(&config).unwrap();

        let module = build_sha256_test_module(runtime.engine());
        let metadata = PluginMetadata {
            name: "sha256-test-plugin".to_string(),
            hooks: vec![HookType::PreQuery],
            ..Default::default()
        };

        let plugin = LoadedPlugin::new(
            metadata,
            PathBuf::from("/test/sha256.wasm"),
            module,
            PluginSandbox::default(),
        );

        let out = runtime
            .call_hook(&plugin, HookType::PreQuery, &[])
            .expect("pre_query call");
        assert_eq!(out.len(), 64);
        assert_eq!(&out[..], SHA256_OF_ABC);
    }

    fn manifest(name: &str, hooks: Vec<HookType>) -> crate::plugins::loader::PluginManifest {
        crate::plugins::loader::PluginManifest {
            name: name.to_string(),
            version: "1.0.0".to_string(),
            hooks,
            path: PathBuf::from(format!("/test/{name}.wasm")),
            ..Default::default()
        }
    }

    /// A hook module whose `pre_query` grows memory by `pages` and answers
    /// the 4-byte result of `memory.grow` (the old size, or -1 when refused).
    fn grow_module(initial_pages: u32, pages: u32) -> Vec<u8> {
        wat::parse_str(format!(
            r#"(module
              (memory (export "memory") {initial_pages})
              (func (export "alloc") (param i32) (result i32) (i32.const 4096))
              (func (export "dealloc") (param i32) (param i32))
              (func (export "pre_query") (param i32) (param i32) (result i64)
                (i32.store (i32.const 0) (memory.grow (i32.const {pages})))
                (i64.const 4)))"#
        ))
        .expect("wat parses")
    }

    /// A module that cannot serve a declared hook is refused when it is
    /// loaded, not on every later call.
    #[test]
    fn instantiate_refuses_a_module_the_hooks_cannot_call() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig::default()).unwrap();
        let bytes = grow_module(1, 0);
        let err = runtime
            .instantiate(&manifest("p", vec![HookType::Authenticate]), &bytes)
            .err()
            .expect("refused");
        assert!(
            err.to_string().contains("does not export `authenticate`"),
            "{err}"
        );

        let no_alloc = wat::parse_str(
            r#"(module (memory (export "memory") 1)
                 (func (export "pre_query") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .unwrap();
        let err = runtime
            .instantiate(&manifest("p", vec![HookType::PreQuery]), &no_alloc)
            .err()
            .expect("refused");
        assert!(err.to_string().contains("`alloc`"), "{err}");

        let wrong_shape = wat::parse_str(
            r#"(module (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 0))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "pre_query") (param i32) (result i32) (i32.const 0)))"#,
        )
        .unwrap();
        let err = runtime
            .instantiate(&manifest("p", vec![HookType::PreQuery]), &wrong_shape)
            .err()
            .expect("refused");
        assert!(err.to_string().contains("must be (i32, i32)"), "{err}");

        let unknown_import = wat::parse_str(
            r#"(module (import "env" "no_such_import" (func))
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 0))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "pre_query") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .unwrap();
        let err = runtime
            .instantiate(&manifest("p", vec![HookType::PreQuery]), &unknown_import)
            .err()
            .expect("refused");
        assert!(err.to_string().contains("link p"), "{err}");
    }

    /// The same bytes compile once; `retain_modules` drops what no plugin
    /// uses; with `cache_modules` off nothing is kept.
    #[test]
    fn compiled_modules_are_shared_by_content() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig {
            fuel_metering: false,
            ..Default::default()
        })
        .unwrap();
        let bytes = grow_module(1, 0);
        let a = runtime
            .instantiate(&manifest("a", vec![HookType::PreQuery]), &bytes)
            .unwrap();
        let b = runtime
            .instantiate(&manifest("b", vec![HookType::PreQuery]), &bytes)
            .unwrap();
        assert_eq!(a.wasm_sha256(), b.wasm_sha256());
        assert_eq!(a.wasm_sha256(), crate::plugin_artefact::sha256_hex(&bytes));
        assert_eq!(runtime.stats().cached_modules, 1);
        runtime.retain_modules([a.wasm_sha256()]);
        assert_eq!(runtime.stats().cached_modules, 1);
        runtime.retain_modules([]);
        assert_eq!(runtime.stats().cached_modules, 0);
        // Both still run: a plugin owns its compiled module.
        assert!(runtime.call_hook(&b, HookType::PreQuery, b"{}").is_ok());

        let uncached = WasmPluginRuntime::new(&PluginRuntimeConfig {
            cache_modules: false,
            ..Default::default()
        })
        .unwrap();
        uncached
            .instantiate(&manifest("a", vec![HookType::PreQuery]), &bytes)
            .unwrap();
        assert_eq!(uncached.stats().cached_modules, 0);
    }

    /// `memory_limit` bounds a call's linear memory: growing past it fails
    /// (the module sees -1) and a module whose initial memory is above it
    /// cannot be called.
    #[test]
    fn the_memory_limit_bounds_each_call() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig {
            fuel_metering: false,
            memory_limit: 1024 * 1024, // 16 pages
            ..Default::default()
        })
        .unwrap();
        let grow = |pages| {
            let plugin = runtime
                .instantiate(
                    &manifest("g", vec![HookType::PreQuery]),
                    &grow_module(1, pages),
                )
                .unwrap();
            let out = runtime
                .call_hook(&plugin, HookType::PreQuery, b"{}")
                .unwrap();
            (
                i32::from_le_bytes(out[..4].try_into().unwrap()),
                plugin.memory_used(),
            )
        };
        assert_eq!(grow(4), (1, 5 * 65536), "within the limit: the old size");
        assert_eq!(grow(32).0, -1, "past the limit: refused");

        let big = runtime
            .instantiate(
                &manifest("big", vec![HookType::PreQuery]),
                &grow_module(40, 0),
            )
            .unwrap();
        let err = runtime
            .call_hook(&big, HookType::PreQuery, b"{}")
            .unwrap_err();
        assert!(matches!(err, PluginError::InstantiationError(_)), "{err:?}");
    }

    /// `enable_simd = false` refuses SIMD modules; threads and an on-disk
    /// module cache are refused outright.
    #[test]
    fn engine_options_are_applied_or_refused() {
        let simd = wat::parse_str(
            r#"(module (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 0))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "pre_query") (param i32 i32) (result i64)
                   (drop (v128.const i32x4 0 0 0 0)) (i64.const 0)))"#,
        )
        .unwrap();
        let with = WasmPluginRuntime::new(&PluginRuntimeConfig::default()).unwrap();
        assert!(with
            .instantiate(&manifest("s", vec![HookType::PreQuery]), &simd)
            .is_ok());
        let without = WasmPluginRuntime::new(&PluginRuntimeConfig {
            enable_simd: false,
            ..Default::default()
        })
        .unwrap();
        let err = without
            .instantiate(&manifest("s", vec![HookType::PreQuery]), &simd)
            .err()
            .expect("SIMD refused");
        assert!(err.to_string().contains("compile"), "{err}");

        assert!(WasmPluginRuntime::new(&PluginRuntimeConfig {
            enable_threads: true,
            ..Default::default()
        })
        .is_err());
        assert!(WasmPluginRuntime::new(&PluginRuntimeConfig {
            cache_dir: Some(PathBuf::from("/tmp/modules")),
            ..Default::default()
        })
        .is_err());
    }

    fn append_custom_section(wasm: &mut Vec<u8>, name: &str, value: &[u8]) {
        fn push_uleb128(out: &mut Vec<u8>, mut v: usize) {
            loop {
                let mut byte = (v & 0x7f) as u8;
                v >>= 7;
                if v != 0 {
                    byte |= 0x80;
                }
                out.push(byte);
                if v == 0 {
                    break;
                }
            }
        }
        let mut body = Vec::new();
        push_uleb128(&mut body, name.len());
        body.extend_from_slice(name.as_bytes());
        body.extend_from_slice(value);
        wasm.push(0); // custom section id
        push_uleb128(wasm, body.len());
        wasm.extend_from_slice(&body);
    }

    #[test]
    fn abi_1_0_backward_compat_and_abi_1_1_version_check() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig {
            fuel_metering: false,
            ..Default::default()
        })
        .unwrap();

        // 1. Legacy ABI 1.0 module (no export, no custom section) loads as 1.0.
        let legacy = grow_module(1, 0);
        let p = runtime
            .instantiate(&manifest("legacy", vec![HookType::PreQuery]), &legacy)
            .unwrap();
        assert_eq!(p.abi_version(), AbiVersion::V1_0);

        // 2. Module with ABI 1.1 custom section loads as 1.1.
        let mut with_sec = grow_module(1, 0);
        append_custom_section(&mut with_sec, "helios_abi_version", b"1.1");
        let p = runtime
            .instantiate(&manifest("sec11", vec![HookType::PreQuery]), &with_sec)
            .unwrap();
        assert_eq!(p.abi_version(), AbiVersion::V1_1);

        // 3. Module with ABI 1.1 export + matching custom section loads as 1.1.
        let with_exp = wat::parse_str(
            r#"(module
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "helios_abi_version") (result i32) (i32.const 65537))
                 (func (export "pre_query") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .unwrap();
        let p = runtime
            .instantiate(&manifest("exp11", vec![HookType::PreQuery]), &with_exp)
            .unwrap();
        assert_eq!(p.abi_version(), AbiVersion::V1_1);
        let mut both_match = with_exp.clone();
        append_custom_section(&mut both_match, "helios_abi_version", b"1.1");
        assert_eq!(
            runtime
                .instantiate(&manifest("both11", vec![HookType::PreQuery]), &both_match)
                .unwrap()
                .abi_version(),
            AbiVersion::V1_1
        );

        // 4. Mismatched section vs export is refused.
        let mut mismatch = with_exp;
        append_custom_section(&mut mismatch, "helios_abi_version", b"1.0");
        assert!(runtime
            .instantiate(&manifest("mismatch", vec![HookType::PreQuery]), &mismatch)
            .is_err());

        // 5. Incompatible minor (1.2) and major (2.0) and duplicate/bad sections are refused.
        for bad in [b"1.2".as_slice(), b"2.0".as_slice(), b"nope".as_slice()] {
            let mut m = grow_module(1, 0);
            append_custom_section(&mut m, "helios_abi_version", bad);
            assert!(
                runtime
                    .instantiate(&manifest("bad", vec![HookType::PreQuery]), &m)
                    .is_err(),
                "expected refusal for {bad:?}"
            );
        }
        let mut dup = grow_module(1, 0);
        append_custom_section(&mut dup, "helios_abi_version", b"1.1");
        append_custom_section(&mut dup, "helios_abi_version", b"1.1");
        assert!(runtime
            .instantiate(&manifest("dup", vec![HookType::PreQuery]), &dup)
            .is_err());

        // 6. Negative return and wrong signature on export are refused.
        let neg = wat::parse_str(
            r#"(module
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "helios_abi_version") (result i32) (i32.const -1))
                 (func (export "pre_query") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .unwrap();
        assert!(runtime
            .instantiate(&manifest("neg", vec![HookType::PreQuery]), &neg)
            .is_err());
        let bad_sig = wat::parse_str(
            r#"(module
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "helios_abi_version") (result i64) (i64.const 65537))
                 (func (export "pre_query") (param i32 i32) (result i64) (i64.const 0)))"#,
        )
        .unwrap();
        assert!(runtime
            .instantiate(&manifest("badsig", vec![HookType::PreQuery]), &bad_sig)
            .is_err());
    }

    #[test]
    fn abi_1_1_monotonic_clock_and_host_version_work() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig {
            fuel_metering: false,
            ..Default::default()
        })
        .unwrap();
        let bytes = wat::parse_str(
            r#"(module
                 (import "env" "abi_version" (func $abi_version (result i32)))
                 (import "env" "monotonic_nanos" (func $mono (result i64)))
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "helios_abi_version") (result i32) (i32.const 65537))
                 (func (export "pre_query") (param i32 i32) (result i64)
                   (i32.store (i32.const 100) (call $abi_version))
                   (i64.store (i32.const 104) (call $mono))
                   (i64.or (i64.shl (i64.const 100) (i64.const 32)) (i64.const 12))))"#,
        )
        .unwrap();
        let plugin = runtime
            .instantiate(&manifest("clock", vec![HookType::PreQuery]), &bytes)
            .unwrap();
        let a = runtime
            .call_hook(&plugin, HookType::PreQuery, b"{}")
            .unwrap();
        std::thread::sleep(Duration::from_millis(2));
        let b = runtime
            .call_hook(&plugin, HookType::PreQuery, b"{}")
            .unwrap();
        let ver_a = i32::from_le_bytes(a[0..4].try_into().unwrap());
        let t_a = i64::from_le_bytes(a[4..12].try_into().unwrap());
        let t_b = i64::from_le_bytes(b[4..12].try_into().unwrap());
        assert_eq!(ver_a, AbiVersion::V1_1.encode_i32());
        assert!(t_a >= 0);
        assert!(t_b >= t_a, "monotonic clock went backwards: {t_a} -> {t_b}");
    }

    #[test]
    fn abi_1_1_atomic_counter_budget_enforced_across_64_concurrent_tasks() {
        let runtime = Arc::new(
            WasmPluginRuntime::new(&PluginRuntimeConfig {
                fuel_metering: false,
                ..Default::default()
            })
            .unwrap(),
        );
        // Calls env.counter_try_add("budget", 1, 3, out_ptr=200);
        // returns {"kind":"continue"} when rc == 0, else {"kind":"block","reason":"over"}.
        let bytes = wat::parse_str(
            r#"(module
                 (import "env" "counter_try_add"
                   (func $try_add (param i32 i32 i64 i64 i32) (result i32)))
                 (memory (export "memory") 1)
                 (data (i32.const 100) "budget")
                 (data (i32.const 300) "{\"kind\":\"continue\"}")
                 (data (i32.const 400) "{\"kind\":\"block\",\"reason\":\"over\"}")
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "helios_abi_version") (result i32) (i32.const 65537))
                 (func (export "pre_query") (param i32 i32) (result i64)
                   (if (result i64)
                     (i32.eqz
                       (call $try_add
                         (i32.const 100) (i32.const 6)
                         (i64.const 1) (i64.const 3)
                         (i32.const 200)))
                     (then (i64.or (i64.shl (i64.const 300) (i64.const 32)) (i64.const 19)))
                     (else (i64.or (i64.shl (i64.const 400) (i64.const 32)) (i64.const 32))))))"#,
        )
        .unwrap();
        let plugin = Arc::new(
            runtime
                .instantiate(&manifest("budget64", vec![HookType::PreQuery]), &bytes)
                .unwrap(),
        );
        let ctx = Arc::new(QueryContext {
            query: "SELECT 1".into(),
            normalized: "SELECT ?".into(),
            tables: Vec::new(),
            is_read_only: true,
            hook_context: super::super::HookContext::default(),
        });

        const TASKS: usize = 64;
        let barrier = Arc::new(std::sync::Barrier::new(TASKS));
        let mut handles = Vec::with_capacity(TASKS);
        for _ in 0..TASKS {
            let rt = Arc::clone(&runtime);
            let p = Arc::clone(&plugin);
            let c = Arc::clone(&ctx);
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                rt.call_pre_query(&p, &c).unwrap()
            }));
        }

        let mut allowed = 0usize;
        let mut blocked = 0usize;
        for h in handles {
            match h.join().unwrap() {
                PreQueryResult::Continue => allowed += 1,
                PreQueryResult::Block(_) => blocked += 1,
                other => panic!("unexpected result: {other:?}"),
            }
        }
        assert_eq!(
            allowed, 3,
            "exact budget 3 must be enforced under 64 concurrent tasks"
        );
        assert_eq!(blocked, TASKS - 3);
        assert_eq!(runtime.counters().get("budget64", b"budget"), Some(3));
    }

    #[test]
    fn abi_1_1_window_counter_resets_via_wasm_host_import() {
        let runtime = WasmPluginRuntime::new(&PluginRuntimeConfig {
            fuel_metering: false,
            ..Default::default()
        })
        .unwrap();
        // Window = 20_000_000 ns (20 ms), limit = 2.
        let bytes = wat::parse_str(
            r#"(module
                 (import "env" "counter_window_try_add"
                   (func $win_add (param i32 i32 i64 i64 i64 i32) (result i32)))
                 (memory (export "memory") 1)
                 (data (i32.const 100) "win")
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "helios_abi_version") (result i32) (i32.const 65537))
                 (func (export "pre_query") (param i32 i32) (result i64)
                   (i32.store (i32.const 200)
                     (call $win_add
                       (i32.const 100) (i32.const 3)
                       (i64.const 1) (i64.const 2) (i64.const 20000000)
                       (i32.const 208)))
                   (i64.or (i64.shl (i64.const 200) (i64.const 32)) (i64.const 4))))"#,
        )
        .unwrap();
        let plugin = runtime
            .instantiate(&manifest("winp", vec![HookType::PreQuery]), &bytes)
            .unwrap();
        let rc = || {
            let out = runtime
                .call_hook(&plugin, HookType::PreQuery, b"{}")
                .unwrap();
            i32::from_le_bytes(out[0..4].try_into().unwrap())
        };
        assert_eq!(rc(), 0);
        assert_eq!(rc(), 0);
        assert_eq!(rc(), 1);
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(rc(), 0);
    }
}
