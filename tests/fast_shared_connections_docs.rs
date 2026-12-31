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

    // Ensure upgrading-to-4.0.md does not falsely claim reset_on_owner_change defaults to true.
    let upgrade_doc = include_str!("../docs/upgrading-to-4.0.md");
    assert!(
        !upgrade_doc.contains("now default to `reset_on_owner_change = true`"),
        "docs/upgrading-to-4.0.md still claims reset_on_owner_change defaults to true"
    );
    assert!(upgrade_doc.contains("keep `reset_on_owner_change = false` by"));

    // Verify `/api/stats` really emits the exact documented field name.
    let stats_src = include_str!("../src/admin/stats.rs");
    assert!(stats_src.contains("resets_skipped_total: u64"));
    assert!(stats_src.contains("parked_total: u64"));
}
