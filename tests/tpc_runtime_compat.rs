//! Row 33 + Row 16 integration tests:
//! - Explicit incompatibility diagnostics for all 6 configurations that fail or
//!   degrade silently under `[runtime] mode = "thread_per_core"`.
//! - Configurable and recorded worker counts in both `work_stealing` and
//!   `thread_per_core` modes (`plan_runtime_with_env` & `build_tokio_runtime`).

#![forbid(unsafe_code)]

use heliosdb_proxy::config::{
    BackendTlsMode, IoDriver, PoolingMode, ProxyConfig, RuntimeConfig, RuntimeMode, TlsConfig,
};
use heliosdb_proxy::runtime::{
    build_tokio_runtime, plan_runtime_with_env, validate_runtime_compatibility,
    validate_runtime_compatibility_for_platform, RuntimeCompatCode, RuntimeDiagnosticSeverity,
    RuntimePlatform, WorkerCountSource,
};

fn clean_tpc_config() -> ProxyConfig {
    let mut cfg = ProxyConfig::default();
    cfg.add_node("127.0.0.1:5432", "primary").unwrap();
    cfg.runtime.mode = RuntimeMode::ThreadPerCore;
    cfg.runtime.workers = 4;
    cfg.runtime.pin_cores = true;
    cfg.runtime.driver = IoDriver::Auto;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 16;
    cfg
}

const LINUX_8_CPU: RuntimePlatform = RuntimePlatform {
    is_linux: true,
    affinity_cpus: 8,
    available_parallelism: 8,
};

const MACOS_8_CPU: RuntimePlatform = RuntimePlatform {
    is_linux: false,
    affinity_cpus: 8,
    available_parallelism: 8,
};

#[test]
fn work_stealing_and_default_tpc_report_zero_diagnostics() {
    let mut ws = ProxyConfig::default();
    ws.runtime.mode = RuntimeMode::WorkStealing;
    let ws_report = validate_runtime_compatibility(&ws);
    assert!(ws_report.is_clean(), "{ws_report:?}");
    assert!(ws_report.check().is_ok());

    let mut default_tpc = ProxyConfig::default();
    default_tpc.add_node("127.0.0.1:5432", "primary").unwrap();
    default_tpc.pool_mode.mode = PoolingMode::Transaction;
    default_tpc.pool_mode.max_pool_size = 16;
    assert_eq!(default_tpc.runtime.mode, RuntimeMode::ThreadPerCore);
    assert!(!default_tpc.runtime.pin_cores);
    assert_eq!(default_tpc.runtime.driver, IoDriver::Auto);
    assert!(
        validate_runtime_compatibility_for_platform(&default_tpc, LINUX_8_CPU).is_clean(),
        "default thread_per_core (pin_cores=false, driver=auto) must be clean on Linux"
    );
    assert!(
        validate_runtime_compatibility_for_platform(&default_tpc, MACOS_8_CPU).is_clean(),
        "default thread_per_core (pin_cores=false, driver=auto) must be clean on macOS"
    );

    let tpc = clean_tpc_config();
    let tpc_report = validate_runtime_compatibility_for_platform(&tpc, LINUX_8_CPU);
    assert!(tpc_report.is_clean(), "{tpc_report:?}");
    assert!(tpc_report.check_strict(true).is_ok());
}

/// Configuration 1: Non-Linux platform requesting `driver = "epoll"` (hard
/// error) or `pin_cores = true` (actionable warning).
#[test]
fn compat_1_non_linux_epoll_is_error_and_pin_cores_warns() {
    let mut cfg = clean_tpc_config();
    cfg.runtime.driver = IoDriver::Epoll;
    cfg.runtime.pin_cores = true;

    let report = validate_runtime_compatibility_for_platform(&cfg, MACOS_8_CPU);
    assert!(report.contains(RuntimeCompatCode::TpcNonLinuxPlatform));
    assert!(report.has_errors());
    assert_eq!(report.errors().count(), 1);
    assert_eq!(report.warnings().count(), 1);
    let err = report.check().unwrap_err().to_string();
    assert!(err.contains("TPC_NON_LINUX_PLATFORM"), "{err}");
    assert!(err.contains("epoll"), "{err}");

    // Switching driver to Auto removes the error; keeping pin_cores=true still warns.
    cfg.runtime.driver = IoDriver::Auto;
    let warn_only = validate_runtime_compatibility_for_platform(&cfg, MACOS_8_CPU);
    assert!(!warn_only.has_errors());
    assert_eq!(warn_only.warnings().count(), 1);
    assert!(warn_only.contains(RuntimeCompatCode::TpcNonLinuxPlatform));
}

/// Configuration 2: CPU core pinning oversubscription (`workers > affinity_cpus`)
/// or cgroup CPU quota silently disabling pinning.
#[test]
fn compat_2_pin_oversubscription_and_cgroup_quota_emit_diagnostics() {
    // 2a. workers = 16 on an 8-CPU affinity mask with pin_cores = true
    let mut over = clean_tpc_config();
    over.runtime.workers = 16;
    over.runtime.pin_cores = true;
    over.pool_mode.max_pool_size = 32;
    let report = validate_runtime_compatibility_for_platform(&over, LINUX_8_CPU);
    assert!(report.contains(RuntimeCompatCode::TpcPinOversubscribedOrQuota));
    assert_eq!(
        report.diagnostics[0].severity,
        RuntimeDiagnosticSeverity::Warning
    );
    assert!(report.diagnostics[0]
        .message
        .contains("exceeds allowed affinity"));

    // 2b. workers = 0 under a 2-CPU cgroup quota on an 8-CPU host
    let mut quota = clean_tpc_config();
    quota.runtime.workers = 0;
    quota.runtime.pin_cores = true;
    let quota_platform = RuntimePlatform {
        is_linux: true,
        affinity_cpus: 8,
        available_parallelism: 2,
    };
    let q_report = validate_runtime_compatibility_for_platform(&quota, quota_platform);
    assert!(q_report.contains(RuntimeCompatCode::TpcPinOversubscribedOrQuota));
    assert!(q_report.diagnostics[0].message.contains("CPU quota"));
}

/// Configuration 3: Pooling mismatch (`mode = "session"` or
/// `max_pool_size < workers`).
#[test]
fn compat_3_session_pooling_and_undersized_pool_emit_diagnostics() {
    let mut session = clean_tpc_config();
    session.pool_mode.mode = PoolingMode::Session;
    let rep_sess = validate_runtime_compatibility_for_platform(&session, LINUX_8_CPU);
    assert!(rep_sess.contains(RuntimeCompatCode::TpcPoolShardingMismatch));
    assert!(rep_sess.diagnostics[0].message.contains("session"));

    let mut undersized = clean_tpc_config();
    undersized.pool_mode.mode = PoolingMode::Transaction;
    undersized.runtime.workers = 6;
    undersized.pool_mode.max_pool_size = 2;
    let rep_small = validate_runtime_compatibility_for_platform(&undersized, LINUX_8_CPU);
    assert!(rep_small.contains(RuntimeCompatCode::TpcPoolShardingMismatch));
    assert!(rep_small.diagnostics[0].message.contains("max_pool_size"));
}

/// Configuration 4: Outbound backend TLS in pooled multi-worker `thread_per_core`.
#[test]
fn compat_4_backend_tls_cross_worker_emits_diagnostic() {
    let mut cfg = clean_tpc_config();
    cfg.tls = Some(TlsConfig {
        backend_tls_mode: BackendTlsMode::Require,
        ..Default::default()
    });
    let report = validate_runtime_compatibility_for_platform(&cfg, LINUX_8_CPU);
    assert!(report.contains(RuntimeCompatCode::TpcBackendTlsCrossWorker));
    assert!(report.diagnostics[0].message.contains("backend TLS"));
    assert!(report.check_strict(true).is_err());
}

/// Configuration 5: Synchronous WASM plugins on single-threaded `LocalSet`
/// workers.
#[test]
fn compat_5_blocking_wasm_plugins_emit_diagnostic() {
    let mut cfg = clean_tpc_config();
    cfg.plugins.enabled = true;
    let report = validate_runtime_compatibility_for_platform(&cfg, LINUX_8_CPU);
    assert!(report.contains(RuntimeCompatCode::TpcBlockingWasmPlugins));
    assert!(report.diagnostics[0].message.contains("WASM plugin hooks"));
}

/// Configuration 6: Coordinator-hosted HTTP/GraphQL/MCP gateways or cross-core
/// sharding / INSERT batching alongside `thread_per_core`.
#[test]
fn compat_6_coordinator_gateways_sharding_and_batch_emit_diagnostic() {
    let mut cfg = clean_tpc_config();
    cfg.http_gateway.enabled = true;
    cfg.graphql_gateway.enabled = true;
    cfg.mcp.enabled = true;
    cfg.sharding.enabled = true;
    cfg.batch.enabled = true;

    let report = validate_runtime_compatibility_for_platform(&cfg, LINUX_8_CPU);
    assert!(report.contains(RuntimeCompatCode::TpcCoordinatorGatewaysOrSharding));
    let msg = &report.diagnostics[0].message;
    for name in [
        "http_gateway",
        "graphql_gateway",
        "mcp",
        "sharding",
        "batch",
    ] {
        assert!(msg.contains(name), "expected {name} in: {msg}");
    }
}

/// Row 16: Worker count is cleanly configurable and accurately planned/built in
/// BOTH `work_stealing` and `thread_per_core` modes.
#[test]
fn row16_worker_count_is_configurable_and_recorded_in_both_modes() {
    // Work-stealing honors explicit `[runtime] workers` over env/auto.
    let ws_cfg = RuntimeConfig {
        mode: RuntimeMode::WorkStealing,
        workers: 3,
        pin_cores: false,
        driver: IoDriver::Auto,
        metrics_flush_interval_ms: 100,
    };
    let ws_plan = plan_runtime_with_env(&ws_cfg, Some("9"));
    assert_eq!(ws_plan.mode, RuntimeMode::WorkStealing);
    assert_eq!(ws_plan.configured_workers, 3);
    assert_eq!(ws_plan.effective_workers, 3);
    assert_eq!(ws_plan.source, WorkerCountSource::ConfigRuntimeWorkers);
    assert!(ws_plan.pinned_cores.is_empty());

    // Building the actual Tokio runtime produces exact worker_threads == 3.
    let (ws_rt, built_plan) = build_tokio_runtime(&ws_cfg).unwrap();
    assert_eq!(built_plan.effective_workers, 3);
    assert_eq!(ws_rt.metrics().num_workers(), 3);
    drop(ws_rt);

    // Work-stealing with workers = 0 falls back to TOKIO_WORKER_THREADS then available_parallelism.
    let ws_env_cfg = RuntimeConfig {
        mode: RuntimeMode::WorkStealing,
        workers: 0,
        ..Default::default()
    };
    let env_plan = plan_runtime_with_env(&ws_env_cfg, Some("5"));
    assert_eq!(env_plan.effective_workers, 5);
    assert_eq!(env_plan.source, WorkerCountSource::EnvTokioWorkerThreads);

    let auto_plan = plan_runtime_with_env(&ws_env_cfg, None);
    assert_eq!(auto_plan.source, WorkerCountSource::AvailableParallelism);
    assert!(auto_plan.effective_workers >= 1);

    // Thread-per-core plans exact worker count and builds a lean coordinator runtime.
    let tpc_cfg = RuntimeConfig {
        mode: RuntimeMode::ThreadPerCore,
        workers: 4,
        pin_cores: false,
        driver: IoDriver::Auto,
        metrics_flush_interval_ms: 100,
    };
    let tpc_plan = plan_runtime_with_env(&tpc_cfg, None);
    assert_eq!(tpc_plan.mode, RuntimeMode::ThreadPerCore);
    assert_eq!(tpc_plan.configured_workers, 4);
    assert_eq!(tpc_plan.effective_workers, 4);
    assert_eq!(tpc_plan.source, WorkerCountSource::ConfigRuntimeWorkers);

    let (tpc_coord_rt, built_tpc_plan) = build_tokio_runtime(&tpc_cfg).unwrap();
    assert_eq!(built_tpc_plan.effective_workers, 4);
    assert!(tpc_coord_rt.metrics().num_workers() >= 1);
    drop(tpc_coord_rt);
}
