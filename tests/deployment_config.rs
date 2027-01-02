//! Deployment archive regressions exercised through the actual file loader.
#[path = "common_tmp.rs"]
mod common_tmp;

use heliosdb_proxy::config::{NodeRole, ProxyConfig, TrMode};

fn load(text: &str) -> heliosdb_proxy::Result<ProxyConfig> {
    let dir = common_tmp::tempdir();
    let path = dir.path().join("proxy.toml");
    std::fs::write(&path, text).unwrap();
    ProxyConfig::from_file(path.to_str().unwrap())
}

#[test]
fn deployment_issue2_unsupported_ha_has_actionable_error() {
    for strict in [false, true] {
        let mut config = ProxyConfig {
            strict_config: strict,
            ..ProxyConfig::default()
        };
        config.add_node("127.0.0.1:5432", "primary").unwrap();
        let source = format!(
            "{}\n[ha]\nauto_failover = true\n",
            toml::to_string(&config).unwrap()
        );
        let error = load(&source).unwrap_err().to_string();
        assert!(error.contains("does not automatically promote"), "{error}");
        assert!(
            error.contains("[topology]") && error.contains("external HA manager"),
            "{error}"
        );
    }
}

#[test]
fn deployment_issue4_minimal_config_uses_operational_defaults() {
    let config = load("[[nodes]]\nhost = '127.0.0.1'\nrole = 'primary'\n").unwrap();
    assert_eq!(config.listen_address, "0.0.0.0:5432");
    assert_eq!(config.admin_address, "127.0.0.1:9090");
    assert!(config.admin_token.is_none());
    assert!(!config.admin_allow_insecure);
    assert!(config.tr_enabled);
    assert_eq!(config.tr_mode, TrMode::Session);
    assert_eq!(config.nodes[0].role, NodeRole::Primary);
    assert_eq!(config.nodes[0].port, 5432);
    assert_eq!(config.nodes[0].weight, 100);
    assert!(config.nodes[0].enabled);
    assert_eq!(
        config.pool.max_connections,
        ProxyConfig::default().pool.max_connections
    );
}

#[test]
fn deployment_issue4_partial_sections_preserve_explicit_values() {
    let config = load("[pool]\nmax_connections = 12\n[pool_mode]\nmode = 'transaction'\n[health]\ncheck_interval_secs = 2\n[load_balancer]\nread_write_split = false\n[[nodes]]\nhost = '127.0.0.1'\nport = 6432\nrole = 'primary'\nweight = 7\nenabled = false\n").unwrap();
    assert_eq!(config.pool.max_connections, 12);
    assert_eq!(
        config.pool.min_connections,
        ProxyConfig::default().pool.min_connections
    );
    assert_eq!(config.health.check_interval_secs, 2);
    assert!(!config.load_balancer.read_write_split);
    assert_eq!(config.nodes[0].port, 6432);
    assert_eq!(config.nodes[0].weight, 7);
    assert!(!config.nodes[0].enabled);
}

#[test]
fn deployment_issue4_defaults_do_not_bypass_validation() {
    assert!(load("")
        .unwrap_err()
        .to_string()
        .contains("No backend nodes"));
    assert!(load("[[nodes]]\nrole = 'primary'\n")
        .unwrap_err()
        .to_string()
        .contains("host"));
    assert!(load("[[nodes]]\nhost = '127.0.0.1'\n")
        .unwrap_err()
        .to_string()
        .contains("role"));
    assert!(load(
        "admin_address = '0.0.0.0:9090'\n[[nodes]]\nhost = '127.0.0.1'\nrole = 'primary'\n"
    )
    .unwrap_err()
    .to_string()
    .contains("admin_token"));
    // 3.1: `[pool] max_connections = 0` means unlimited, and an
    // `acquire_timeout_secs` of 0 (which timed every dial out) is warned
    // about and read as the default: both load.
    assert!(
        load("[pool]\nmax_connections = 0\n[[nodes]]\nhost = '127.0.0.1'\nrole = 'primary'\n")
            .is_ok()
    );
    assert!(load(
        "[pool]\nacquire_timeout_secs = 0\n[[nodes]]\nhost = '127.0.0.1'\nrole = 'primary'\n"
    )
    .is_ok());
    assert!(load("strict_config = true\n[health]\ncheck_intervl_secs = 1\n[[nodes]]\nhost = '127.0.0.1'\nrole = 'primary'\n").unwrap_err().to_string().contains("health.check_intervl_secs"));
}

#[test]
fn subsystem_profiles_parse_validate_and_match_expected_defaults() {
    use heliosdb_proxy::config::{PoolingMode, RuntimeMode};

    let cases = [
        (
            "config/profiles/dedicated-pg.toml",
            RuntimeMode::ThreadPerCore,
            true,
            PoolingMode::Transaction,
            true,
            false,
        ),
        (
            "config/profiles/colocated-nano.toml",
            RuntimeMode::ThreadPerCore,
            false,
            PoolingMode::Transaction,
            true,
            false,
        ),
        (
            "config/profiles/sharded.toml",
            RuntimeMode::ThreadPerCore,
            false,
            PoolingMode::Transaction,
            false,
            true,
        ),
        (
            "config/profiles/direct-sessions.toml",
            RuntimeMode::ThreadPerCore,
            false,
            PoolingMode::Session,
            true,
            false,
        ),
    ];

    for (rel_path, exp_rt, exp_pin, exp_pool, exp_tr, exp_shard) in cases {
        let cfg = ProxyConfig::from_file(rel_path)
            .unwrap_or_else(|e| panic!("profile {rel_path} failed to load: {e}"));
        cfg.validate()
            .unwrap_or_else(|e| panic!("profile {rel_path} failed validate(): {e}"));
        assert_eq!(cfg.runtime.mode, exp_rt, "{rel_path}: runtime.mode");
        assert_eq!(cfg.runtime.workers, 0, "{rel_path}: runtime.workers");
        assert_eq!(cfg.runtime.pin_cores, exp_pin, "{rel_path}: pin_cores");
        assert_eq!(cfg.pool_mode.mode, exp_pool, "{rel_path}: pool_mode.mode");
        assert!(
            !cfg.pool_mode.reset_on_owner_change,
            "{rel_path}: reset_on_owner_change must default false"
        );
        assert!(
            !cfg.pool_mode.skip_clean_reset,
            "{rel_path}: skip_clean_reset must default false"
        );
        assert_eq!(cfg.tr_enabled, exp_tr, "{rel_path}: tr_enabled");
        assert_eq!(
            cfg.sharding.enabled, exp_shard,
            "{rel_path}: sharding.enabled"
        );
        if exp_shard {
            assert!(
                cfg.sharding.group_commit_enabled,
                "{rel_path}: group_commit"
            );
            assert_eq!(cfg.sharding.group_commit_max_batch, 64);
        }
        assert!(
            heliosdb_proxy::capabilities::unavailable_enabled(&cfg).is_empty(),
            "{rel_path}: unexpected unavailable_enabled entries"
        );
    }
}
