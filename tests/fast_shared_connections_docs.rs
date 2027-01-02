//! Verifies that `docs/recipes/fast-shared-connections.md`, `docs/configuration.md`,
//! and `docs/upgrading-to-4.0.md` match actual defaults, `/api/stats` field names,
//! and documented server-side bypass limitations.

#![forbid(unsafe_code)]
#![cfg(feature = "pool-modes")]

use heliosdb_proxy::config::PoolModeConfig;

#[test]
fn fast_shared_connections_docs_match_defaults_and_stats_fields() {
    let defaults = PoolModeConfig::default();
    assert!(
        !defaults.skip_clean_reset,
        "PoolModeConfig::default().skip_clean_reset must stay false"
    );
    assert!(
        !defaults.reset_on_owner_change,
        "PoolModeConfig::default().reset_on_owner_change must stay false"
    );
    assert!(
        !defaults.multiplex_session_settings,
        "PoolModeConfig::default().multiplex_session_settings must stay false"
    );

    let recipe = include_str!("../docs/recipes/fast-shared-connections.md");
    assert!(recipe.contains("skip_clean_reset = false"));
    assert!(recipe.contains("reset_on_owner_change = false"));
    assert!(recipe.contains("resets_skipped_total"));
    assert!(recipe.contains("parked_total"));
    assert!(recipe.contains("two HeliosProxy instances"));
    assert!(recipe.contains("[[pool_mode.overrides]]"));
    assert!(recipe.contains("[[multi_tenancy.tenant_settings]]"));
    // Every documented server-side bypass mechanism must be called out honestly.
    for mech in [
        "trigger",
        "view",
        "column_default",
        "custom_operator",
        "rewrite_rule",
        "do_block",
        "extension_qualified_fn",
    ] {
        assert!(
            recipe.contains(mech),
            "recipe missing documented mechanism `{mech}`"
        );
    }

    // Ensure the stale claim was removed from configuration docs.
    let cfg_doc = include_str!("../docs/configuration.md");
    assert!(
        !cfg_doc.contains(
            "a misclassification only ever costs an unnecessary reset, never leaks state"
        ),
        "docs/configuration.md still contains stale never-leaks-state claim"
    );
    assert!(
        cfg_doc.contains("docs/recipes/fast-shared-connections.md")
            || cfg_doc.contains("recipes/fast-shared-connections.md")
    );

    // Ensure upgrading-to-4.0.md does not falsely claim reset_on_owner_change defaults to true
    // and names both opt-in UDF leak windows.
    let upgrade_doc = include_str!("../docs/upgrading-to-4.0.md");
    assert!(
        !upgrade_doc.contains("now default to `reset_on_owner_change = true`"),
        "docs/upgrading-to-4.0.md still claims reset_on_owner_change defaults to true"
    );
    assert!(upgrade_doc.contains("keep `reset_on_owner_change = false` by"));
    assert!(upgrade_doc.contains("skip_clean_reset = true"));
    assert!(upgrade_doc.contains("1.4.0"));
    assert!(upgrade_doc.contains("reset_on_owner_change = true"));
    assert!(upgrade_doc.contains("3.6.0"));
    assert!(upgrade_doc.contains("3.6.1"));

    // Ensure recipe covers both opt-in UDF leak windows, thorough audit SQL, and app leak check.
    assert!(recipe.contains("skip_clean_reset = true"));
    assert!(recipe.contains("1.4.0"));
    assert!(recipe.contains("3.6.0"));
    assert!(recipe.contains("3.6.1"));
    assert!(recipe.contains("adb98bf"));
    assert!(recipe.contains("d7af954"));
    for needle in [
        "pg_trigger",
        "pg_settings",
        "source = 'session'",
        "pg_prepared_statements",
        "pg_listening_channels",
        "pg_locks",
        "current_user",
        "empty result",
        "fsync = off",
    ] {
        assert!(recipe.contains(needle), "recipe missing `{needle}`");
    }

    // Ensure CHANGELOG.md does not falsely say reset_on_owner_change defaults to true.
    let changelog = include_str!("../CHANGELOG.md");
    assert!(
        !changelog.contains("reset_on_owner_change` now defaults to `true`"),
        "CHANGELOG.md still claims reset_on_owner_change defaults to true"
    );
    assert!(
        !changelog.contains("reset_on_owner_change = true` default"),
        "CHANGELOG.md still claims reset_on_owner_change = true default"
    );

    // Ensure benchmark doc cites commit, headline fsync note, Nano 5.6.1 results, and durable write interpretation.
    let bench_doc = include_str!("../docs/benchmarks/proxy-4.0.0-reset-on-owner-change.md");
    assert!(bench_doc.contains("adb98bf"));
    assert!(bench_doc.contains("d7af954"));
    assert!(bench_doc.contains("no measurable difference"));
    assert!(bench_doc.contains("fsync = off"));
    assert!(bench_doc.contains("HeliosDB-Nano `5.6.1`"));
    assert!(bench_doc.contains("0.0939 ms"));
    assert!(bench_doc.contains("1.02×"));
    assert!(bench_doc.contains("0.96×–1.07×"));
    assert!(bench_doc.contains("1.20×"));
    assert!(bench_doc.contains("1.13×–1.27×"));
    assert!(bench_doc.contains("60"));
    assert!(bench_doc.contains("less certain"));
    assert!(!bench_doc.contains("+4.09%"));
    assert!(!bench_doc.contains("+22.82%"));
    assert!(!bench_doc.contains("Pending `5.6.1` release"));
    assert!(!bench_doc.contains("2-3x"));
    assert!(!recipe.contains("+4.09%"));
    assert!(!recipe.contains("+22.82%"));
    assert!(!recipe.contains("Pending `5.6.1` release"));
    assert!(!recipe.contains("2-3x"));
    assert!(recipe.contains("1.02×"));
    assert!(recipe.contains("1.20×"));
    assert!(recipe.contains("less certain"));
    assert!(recipe.contains("HeliosDB-Nano (minimum version `5.6.1`)"));

    // Verify `/api/stats` really emits the exact documented field name.
    let stats_src = include_str!("../src/admin/stats.rs");
    assert!(stats_src.contains("resets_skipped_total: u64"));
    assert!(stats_src.contains("parked_total: u64"));
}
