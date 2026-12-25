//! Differentiator `D4` — `heliosdb-proxy check` offline pre-flight validator.
//!
//! Validates a `proxy.toml` file **offline** (opening zero network or database
//! sockets) so CI pipelines, Kubernetes initContainers, and operators can catch
//! configuration errors, typos, uncompiled feature flags, broken `[[hba]]`
//! CIDRs, missing/malformed `[auth]` credential files, expired or mismatched
//! `[tls]` PEM certificates, and invalid or untrusted `[plugins]` artefacts
//! before deploying or sending `SIGHUP`.

use std::path::{Path, PathBuf};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use serde::Serialize;

use crate::config::ProxyConfig;
use crate::plugin_artefact::{self, ArtefactKind, TrustRoot};

/// Seconds before `notAfter` within which `heliosdb-proxy check` emits an
/// expiring-soon warning (7 days).
const CERT_EXPIRY_WARNING_SECS: i64 = 7 * 24 * 3600;

/// Options passed to [`run_check`] (`heliosdb-proxy check -c <path> [--strict] [--json]`).
#[derive(Debug, Clone)]
pub struct CheckOptions {
    /// Path to `proxy.toml`.
    pub config_path: PathBuf,
    /// Force `strict_config = true` (unknown keys and uncompiled enabled
    /// features become hard validation errors).
    pub strict: bool,
    /// Render output as machine-readable JSON.
    pub json: bool,
}

/// One error or warning discovered during [`run_check`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CheckIssue {
    /// Subsystem that produced the finding (`"config"`, `"capabilities"`,
    /// `"hba"`, `"auth"`, `"tls"`, `"plugins"`).
    pub subsystem: String,
    /// Human-readable diagnostic message.
    pub message: String,
}

/// High-level counts of subsystems inspected during [`run_check`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CheckSummary {
    /// Configured `[[nodes]]` entries.
    pub nodes: usize,
    /// Configured `[[hba]]` rules checked.
    pub hba_rules: usize,
    /// True when `[tls] enabled = true` (or `backend_ca_path`) was checked.
    pub tls_checked: bool,
    /// True when `[auth]` files/keys were checked.
    pub auth_checked: bool,
    /// Number of `.wasm` / `.tar.gz` artefacts checked in `[plugins] plugin_dir`.
    pub plugins_checked: usize,
}

/// Complete offline validation report returned by [`run_check`].
#[derive(Debug, Clone, Serialize)]
pub struct CheckReport {
    /// `true` iff `errors` is empty (`heliosdb-proxy check` exits `0`).
    pub valid: bool,
    /// Inspected configuration file path.
    pub config_path: String,
    /// Effective strict mode (`opts.strict || config.strict_config`).
    pub strict: bool,
    /// Hard validation errors (non-empty => exit status `1`).
    pub errors: Vec<CheckIssue>,
    /// Non-fatal operational warnings.
    pub warnings: Vec<CheckIssue>,
    /// Unknown dotted TOML key paths ignored by `ProxyConfig`.
    pub ignored_keys: Vec<String>,
    /// Enabled subsystems whose cargo feature is not compiled into this binary.
    pub unavailable_features: Vec<String>,
    /// Subsystem inspection counts.
    pub summary: CheckSummary,
}

impl CheckReport {
    fn error(&mut self, subsystem: &str, message: impl Into<String>) {
        self.errors.push(CheckIssue {
            subsystem: subsystem.to_string(),
            message: message.into(),
        });
    }

    fn warn(&mut self, subsystem: &str, message: impl Into<String>) {
        self.warnings.push(CheckIssue {
            subsystem: subsystem.to_string(),
            message: message.into(),
        });
    }

    /// Render the report as pretty JSON (`--json`).
    pub fn to_json_pretty(&self) -> String {
        serde_json::to_string_pretty(self).unwrap_or_else(|_| "{}".to_string())
    }

    /// Render a crisp human-readable summary for terminal / CI logs.
    pub fn to_human(&self) -> String {
        let mut out = String::new();
        let verdict = if self.valid { "OK" } else { "INVALID" };
        out.push_str(&format!(
            "heliosdb-proxy check: {verdict} ({}{})\n",
            self.config_path,
            if self.strict { ", strict" } else { "" }
        ));
        out.push_str(&format!(
            "  checked: {} node(s), {} hba rule(s), tls={}, auth={}, {} plugin artefact(s)\n",
            self.summary.nodes,
            self.summary.hba_rules,
            if self.summary.tls_checked {
                "yes"
            } else {
                "off"
            },
            if self.summary.auth_checked {
                "yes"
            } else {
                "passthrough"
            },
            self.summary.plugins_checked,
        ));
        for w in &self.warnings {
            out.push_str(&format!("  warning [{}]: {}\n", w.subsystem, w.message));
        }
        for e in &self.errors {
            out.push_str(&format!("  error [{}]: {}\n", e.subsystem, e.message));
        }
        out
    }
}

/// Execute offline pre-flight validation on `opts.config_path` at the current
/// UTC clock.
pub fn run_check(opts: &CheckOptions) -> CheckReport {
    run_check_at(opts, chrono::Utc::now().timestamp())
}

/// Execute offline pre-flight validation using `now_epoch` (Unix seconds UTC)
/// for X.509 certificate `notBefore` / `notAfter` checks.
pub fn run_check_at(opts: &CheckOptions, now_epoch: i64) -> CheckReport {
    let mut report = CheckReport {
        valid: false,
        config_path: opts.config_path.display().to_string(),
        strict: opts.strict,
        errors: Vec::new(),
        warnings: Vec::new(),
        ignored_keys: Vec::new(),
        unavailable_features: Vec::new(),
        summary: CheckSummary::default(),
    };

    let mut config = match ProxyConfig::load_unvalidated_for_check(&opts.config_path) {
        Ok(c) => c,
        Err(e) => {
            report.error("config", e.to_string());
            return report;
        }
    };

    let effective_strict = opts.strict || config.strict_config;
    report.strict = effective_strict;
    report.ignored_keys = config.ignored_keys.clone();

    // 1. Unknown / ignored TOML keys.
    if !config.ignored_keys.is_empty() {
        let known = crate::config::known_config_keys();
        for key in &config.ignored_keys {
            let desc = crate::config::describe_ignored_key(key, &known);
            if effective_strict {
                report.error("config", desc);
            } else {
                report.warn("config", desc);
            }
        }
    }

    // 2. Capabilities manifest: enabled features missing from this binary.
    let unavailable: Vec<String> = crate::capabilities::unavailable_enabled(&config)
        .into_iter()
        .map(str::to_string)
        .collect();
    for feat in &unavailable {
        let msg = format!(
            "`{feat}` is set in config, but the cargo feature it needs is not compiled into this binary"
        );
        if effective_strict {
            report.error("capabilities", msg);
        } else {
            report.warn("capabilities", msg);
        }
    }
    report.unavailable_features = unavailable;

    // 3. Structural `ProxyConfig::validate()` (run with `strict_config = false`
    //    because `unavailable_enabled` was already recorded above with clean
    //    subsystem attribution).
    let saved_strict = config.strict_config;
    config.strict_config = false;
    if let Err(e) = config.validate() {
        report.error("config", e.to_string());
    }
    config.strict_config = effective_strict || saved_strict;

    report.summary.nodes = config.nodes.len();
    report.summary.hba_rules = config.hba.len();

    // 4. `[[hba]]` rules (redundant-safe even if `config.validate()` stopped early).
    check_hba(&config, &mut report);

    // 5. `[auth]` files (`auth_file`, `api_keys.file`, static JWT keys, secret files).
    check_auth(&config, &mut report);

    // 6. `[tls]` PEM files, key pair match, and leaf/CA X.509 validity (`notBefore`/`notAfter`).
    check_tls(&config, now_epoch, &mut report);

    // 7. `[plugins]` directory artefacts (`.tar.gz`, `.wasm`) and Ed25519 `trust_root` signatures.
    check_plugins(&config, &mut report);
    let unseen = config.gateways_without_plugins();
    if !unseen.is_empty() {
        let unseen = unseen.join(", ");
        report.warn(
            "plugins",
            format!(
                "plugins run for PostgreSQL-wire sessions only: requests to {unseen} are not \
                 blocked, masked or audited by any plugin"
            ),
        );
    }

    // 8. `[sharding]` 2PC compatibility diagnostics.
    check_sharding(&config, effective_strict, &mut report);
    check_oads(&config, &mut report);

    // 9. `[lag_routing]` / causal-LSN `[health] user` diagnostics.
    check_lag_routing(&config, &mut report);

    report.valid = report.errors.is_empty();
    report
}

/// Return a warning if lag measurement or HTTP `X-Helios-Commit-LSN` is active
/// while `[health] user` is unset (credential-less SSLRequest probes cannot
/// query primary WAL positions).
pub(crate) fn lag_or_causal_lsn_health_user_warning(config: &ProxyConfig) -> Option<&'static str> {
    if config.health.user.is_some() {
        return None;
    }
    if config.lag_routing.enabled {
        Some(
            "lag_routing.enabled = true without health.user: health checks run credential-less \
             SSLRequest probes and cannot measure WAL lag or sample primary LSNs; \
             set [health] user (e.g. user = \"postgres\")",
        )
    } else if config.lag_routing.causal_token_secret.is_some()
        || (config.http_gateway.enabled && config.lag_routing.causal_lsn)
    {
        Some(
            "causal LSN / HTTP X-Helios-Commit-LSN active without health.user: primary WAL LSN \
             cannot be sampled by credential-less health probes, so X-Helios-Commit-LSN will \
             be omitted until [health] user is set",
        )
    } else {
        None
    }
}

fn check_lag_routing(config: &ProxyConfig, report: &mut CheckReport) {
    if let Some(msg) = lag_or_causal_lsn_health_user_warning(config) {
        report.warn("lag_routing", msg);
    }
}

fn check_sharding(config: &ProxyConfig, strict: bool, report: &mut CheckReport) {
    let Some(message) = config.sharding.two_phase_without_log() else {
        return;
    };
    let on = config.sharding.resolved_two_phase_mode() == crate::config::TwoPhaseCommitMode::On;
    if strict && on {
        report.error("sharding", message.to_string());
    } else {
        report.warn("sharding", message.to_string());
    }
}

fn check_oads(config: &ProxyConfig, report: &mut CheckReport) {
    if config.oads.enabled {
        for key in config.oads.unapplied_keys() {
            let message = format!("oads.{key} is accepted but not applied by this version");
            report.warn("oads", message);
        }
    }
}

fn check_hba(config: &ProxyConfig, report: &mut CheckReport) {
    for (idx, rule) in config.hba.iter().enumerate() {
        if rule.user.trim().is_empty() {
            report.error("hba", format!("hba[{idx}]: `user` must not be empty"));
        }
        if rule.database.trim().is_empty() {
            report.error("hba", format!("hba[{idx}]: `database` must not be empty"));
        }
        if !crate::server::ProxyServer::valid_hba_addr(&rule.address) {
            report.error(
                "hba",
                format!(
                    "hba[{idx}]: invalid address {:?} (expected 'all', IP, or CIDR)",
                    rule.address
                ),
            );
        }
    }
}

fn check_auth(config: &ProxyConfig, report: &mut CheckReport) {
    let auth = &config.auth;
    if let Some(path) = auth.auth_file.as_deref() {
        report.summary.auth_checked = true;
        match crate::auth_scram::AuthFile::load(path) {
            Ok(af) => {
                if af.is_empty() {
                    report.warn("auth", format!("auth_file {path:?} contains zero users"));
                }
            }
            Err(e) => report.error("auth", e),
        }
    }

    if auth.mode.is_identity() {
        report.summary.auth_checked = true;
        #[cfg(feature = "auth-proxy")]
        {
            if let Err(e) = crate::auth::AuthGateway::from_config(config) {
                report.error("auth", e);
            }
        }
        #[cfg(not(feature = "auth-proxy"))]
        {
            check_auth_files_without_feature(auth, report);
        }
    }
}

#[cfg(not(feature = "auth-proxy"))]
fn check_auth_files_without_feature(auth: &crate::config::AuthConfig, report: &mut CheckReport) {
    if let Some(api_keys) = auth.api_keys.as_ref() {
        if !api_keys.file.is_empty() {
            match std::fs::read_to_string(&api_keys.file) {
                Ok(contents) => {
                    for (idx, raw) in contents.lines().enumerate() {
                        let line = raw.trim();
                        if line.is_empty() || line.starts_with('#') {
                            continue;
                        }
                        let Some((digest, rest)) = line.split_once(':') else {
                            report.error(
                                "auth",
                                format!(
                                    "{}:{}: expected `<sha256_hex>:<user>[:roles]`",
                                    api_keys.file,
                                    idx + 1
                                ),
                            );
                            continue;
                        };
                        let hex = digest.strip_prefix("sha256:").unwrap_or(digest);
                        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                            report.error(
                                "auth",
                                format!(
                                    "{}:{}: invalid 64-char hex SHA-256 digest",
                                    api_keys.file,
                                    idx + 1
                                ),
                            );
                        }
                        if rest.trim().is_empty() {
                            report.error(
                                "auth",
                                format!("{}:{}: missing user identity", api_keys.file, idx + 1),
                            );
                        }
                    }
                }
                Err(e) => report.error(
                    "auth",
                    format!("reading auth.api_keys.file {:?}: {e}", api_keys.file),
                ),
            }
        }
    }
    if let Some(jwt) = auth.jwt.as_ref() {
        if let Some(jwks_file) = jwt.jwks_file.as_deref() {
            match std::fs::read_to_string(jwks_file) {
                Ok(doc) => {
                    if let Err(e) = serde_json::from_str::<serde_json::Value>(&doc) {
                        report.error(
                            "auth",
                            format!("auth.jwt.jwks_file {jwks_file:?}: invalid JSON: {e}"),
                        );
                    }
                }
                Err(e) => report.error(
                    "auth",
                    format!("reading auth.jwt.jwks_file {jwks_file:?}: {e}"),
                ),
            }
        }
        if let Some(secret_file) = jwt.hs256_secret_file.as_deref() {
            if let Err(e) = std::fs::read(secret_file) {
                report.error(
                    "auth",
                    format!("reading auth.jwt.hs256_secret_file {secret_file:?}: {e}"),
                );
            }
        }
    }
    if let Some(oauth) = auth.oauth.as_ref() {
        if let Some(secret_file) = oauth.client_secret_file.as_deref() {
            if let Err(e) = std::fs::read(secret_file) {
                report.error(
                    "auth",
                    format!("reading auth.oauth.client_secret_file {secret_file:?}: {e}"),
                );
            }
        }
    }
    if let Some(ldap) = auth.ldap.as_ref() {
        if let Some(pw_file) = ldap.bind_password_file.as_deref() {
            if let Err(e) = std::fs::read(pw_file) {
                report.error(
                    "auth",
                    format!("reading auth.ldap.bind_password_file {pw_file:?}: {e}"),
                );
            }
        }
    }
}

fn check_tls(config: &ProxyConfig, now_epoch: i64, report: &mut CheckReport) {
    if let Some(tls) = config.tls.as_ref() {
        if tls.enabled {
            report.summary.tls_checked = true;
            if let Err(e) = crate::client_tls::build_tls_acceptor(tls) {
                report.error("tls", e);
            }
            check_pem_cert_validity(&tls.cert_path, "tls.cert_path", true, now_epoch, report);
            if let Some(ca_path) = tls.ca_path.as_deref() {
                check_pem_cert_validity(ca_path, "tls.ca_path", false, now_epoch, report);
            }
        }
        if let Some(backend_ca) = config.backend_ca_path() {
            report.summary.tls_checked = true;
            if let Err(e) = crate::backend::tls::client_config_with_ca(Some(backend_ca)) {
                report.error("tls", format!("tls.backend_ca_path: {e}"));
            }
            check_pem_cert_validity(backend_ca, "tls.backend_ca_path", false, now_epoch, report);
        }
    }
    for node in &config.nodes {
        if let Some(sni) = node.tls_sni.as_deref() {
            let trimmed = sni.trim();
            if trimmed.is_empty()
                || rustls::pki_types::ServerName::try_from(trimmed.to_string()).is_err()
            {
                report.error(
                    "tls",
                    format!("nodes ({}): invalid tls_sni {sni:?}", node.address()),
                );
            }
        }
    }
}

fn check_pem_cert_validity(
    path: &str,
    field: &str,
    leaf_only: bool,
    now_epoch: i64,
    report: &mut CheckReport,
) {
    let Ok(data) = std::fs::read(path) else {
        // Already reported by `build_tls_acceptor` / `client_config_with_ca`.
        return;
    };
    let certs: Vec<CertificateDer<'static>> =
        match CertificateDer::pem_slice_iter(&data).collect::<Result<Vec<_>, _>>() {
            Ok(v) => v,
            Err(e) => {
                report.error("tls", format!("{field} ({path}): PEM parse failed: {e}"));
                return;
            }
        };
    for (idx, cert) in certs.iter().enumerate() {
        if leaf_only && idx > 0 {
            break;
        }
        if let Err(e) = crate::x509_leaf::parse_x509_leaf(cert.as_ref()) {
            report.error("tls", format!("{field} ({path}) cert[{idx}]: {e}"));
            continue;
        }
        match crate::x509_leaf::check_x509_validity_at(cert.as_ref(), now_epoch) {
            Ok(v) => {
                let remaining = v.not_after_epoch.saturating_sub(now_epoch);
                if remaining <= CERT_EXPIRY_WARNING_SECS {
                    report.warn(
                        "tls",
                        format!(
                            "{field} ({path}) cert[{idx}] expires in {}h",
                            remaining / 3600
                        ),
                    );
                }
            }
            Err(e) => report.error("tls", format!("{field} ({path}) cert[{idx}]: {e}")),
        }
    }
}

fn check_plugins(config: &ProxyConfig, report: &mut CheckReport) {
    if !config.plugins.enabled {
        return;
    }
    let trust = match config.plugins.trust_root.as_deref() {
        Some(spec) => match TrustRoot::load(spec) {
            Ok(tr) => {
                if tr.key_count() == 0 {
                    report.error(
                        "plugins",
                        format!("plugins.trust_root {spec:?} contains zero public keys"),
                    );
                    None
                } else {
                    Some(tr)
                }
            }
            Err(e) => {
                report.error("plugins", format!("plugins.trust_root {spec:?}: {e}"));
                None
            }
        },
        None => None,
    };

    let dir = Path::new(&config.plugins.plugin_dir);
    let entries = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) => {
            report.error(
                "plugins",
                format!("plugins.plugin_dir {:?}: {e}", config.plugins.plugin_dir),
            );
            return;
        }
    };

    let mut paths: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|de| de.path()))
        .filter(|p| ArtefactKind::of(p).is_some())
        .collect();
    paths.sort();

    let max_bytes = config.plugins.max_artefact_bytes;
    let require_manifest_sig = config.plugins.require_signed_manifest;
    if paths.len() > config.plugins.max_plugins {
        report.error(
            "plugins",
            format!(
                "plugin_dir {:?} holds {} plugins, exceeding max_plugins = {}",
                config.plugins.plugin_dir,
                paths.len(),
                config.plugins.max_plugins
            ),
        );
    }

    for path in &paths {
        report.summary.plugins_checked += 1;
        let Some(kind) = ArtefactKind::of(path) else {
            continue;
        };
        match kind {
            ArtefactKind::TarGz => match plugin_artefact::read(path, max_bytes) {
                Ok(artefact) => {
                    if let Err(e) = plugin_artefact::wasm_sections(&artefact.wasm) {
                        report.error("plugins", format!("{}: {e}", path.display()));
                    }
                    if let Some(ref tr) = trust {
                        if let Err(e) =
                            plugin_artefact::verify_artefact(&artefact, tr, require_manifest_sig)
                        {
                            report.error("plugins", format!("{}: {e}", path.display()));
                        }
                    }
                }
                Err(e) => report.error("plugins", format!("{}: {e}", path.display())),
            },
            ArtefactKind::Wasm => match plugin_artefact::read_bounded(path, max_bytes) {
                Ok(wasm_bytes) => {
                    if !plugin_artefact::is_wasm(&wasm_bytes) {
                        report.error(
                            "plugins",
                            format!("{}: missing WebAssembly magic header", path.display()),
                        );
                    } else if let Err(e) = plugin_artefact::wasm_sections(&wasm_bytes) {
                        report.error("plugins", format!("{}: {e}", path.display()));
                    }
                    check_wasm_sidecars(path, report);
                    if let Some(ref tr) = trust {
                        if require_manifest_sig {
                            report.error(
                                "plugins",
                                format!(
                                    "{}: bare .wasm module has no signed manifest.json (require_signed_manifest = true requires .tar.gz artefacts)",
                                    path.display()
                                ),
                            );
                        } else {
                            let sig_path = path.with_extension("sig");
                            match std::fs::read_to_string(&sig_path) {
                                Ok(sig) => {
                                    if let Err(e) = tr.verify(&wasm_bytes, sig.trim()) {
                                        report.error(
                                            "plugins",
                                            format!("{}: signature check failed: {e}", path.display()),
                                        );
                                    }
                                }
                                Err(e) => report.error(
                                    "plugins",
                                    format!(
                                        "{}: trust_root is set but sidecar signature {} could not be read: {e}",
                                        path.display(),
                                        sig_path.display()
                                    ),
                                ),
                            }
                        }
                    }
                }
                Err(e) => report.error("plugins", format!("{}: {e}", path.display())),
            },
        }
    }
}

fn check_wasm_sidecars(wasm_path: &Path, report: &mut CheckReport) {
    let yaml_path = wasm_path.with_extension("yaml");
    if yaml_path.exists() {
        match std::fs::read_to_string(&yaml_path) {
            Ok(text) => {
                if let Err(e) = plugin_artefact::parse_yaml_manifest(&text) {
                    report.error("plugins", format!("{}: {e}", yaml_path.display()));
                }
            }
            Err(e) => report.error("plugins", format!("{}: {e}", yaml_path.display())),
        }
    }
    let json_path = wasm_path.with_extension("json");
    if json_path.exists() {
        match std::fs::read_to_string(&json_path) {
            Ok(text) => {
                if let Err(e) = plugin_artefact::parse_json_manifest(&text) {
                    report.error("plugins", format!("{}: {e}", json_path.display()));
                }
            }
            Err(e) => report.error("plugins", format!("{}: {e}", json_path.display())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_valid_toml() -> String {
        r#"
listen_address = "127.0.0.1:15432"
admin_address = "127.0.0.1:19090"

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"
"#
        .to_string()
    }

    #[test]
    fn valid_minimal_config_passes_both_human_and_json() {
        let dir = crate::test_tmp::tempdir();
        let cfg_path = dir.path().join("proxy.toml");
        std::fs::write(&cfg_path, minimal_valid_toml()).unwrap();

        let report = run_check(&CheckOptions {
            config_path: cfg_path,
            strict: true,
            json: true,
        });
        assert!(report.valid, "errors: {:?}", report.errors);
        assert_eq!(report.summary.nodes, 1);
        assert!(report.to_human().contains("heliosdb-proxy check: OK"));
        let parsed: serde_json::Value = serde_json::from_str(&report.to_json_pretty()).unwrap();
        assert_eq!(parsed["valid"], true);
        assert_eq!(parsed["summary"]["nodes"], 1);
    }

    #[test]
    fn keys_without_effect_are_reported() {
        let dir = crate::test_tmp::tempdir();
        let config_path = dir.path().join("proxy.toml");
        let toml = "[oads]\nenabled = true\nstrict_headers = true\n";
        std::fs::write(&config_path, minimal_valid_toml() + toml).unwrap();
        let report = run_check(&CheckOptions {
            config_path,
            strict: false,
            json: false,
        });
        assert!(report.valid, "errors: {:?}", report.errors);
        let warnings = report.warnings.iter().filter(|w| w.subsystem == "oads");
        let warnings: Vec<_> = warnings.map(|w| w.message.as_str()).collect();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("oads.strict_headers"), "{warnings:?}");
    }

    /// No plugin sees the requests of a gateway: `check` names it.
    #[test]
    fn gateways_that_skip_the_plugins_are_reported() {
        let dir = crate::test_tmp::tempdir();
        let config_path = dir.path().join("proxy.toml");
        let toml = format!(
            "[plugins]\nenabled = true\nplugin_dir = {:?}\n[mcp]\nenabled = true\n",
            dir.path()
        );
        std::fs::write(&config_path, minimal_valid_toml() + &toml).unwrap();
        let report = run_check(&CheckOptions {
            config_path,
            strict: false,
            json: false,
        });
        let mut warnings = report.warnings.iter();
        assert!(
            warnings.any(|w| w.subsystem == "plugins" && w.message.contains("[mcp]")),
            "{:?}",
            report.warnings
        );
    }

    #[test]
    fn ignored_keys_warn_normally_and_fail_under_strict() {
        let dir = crate::test_tmp::tempdir();
        let cfg_path = dir.path().join("proxy.toml");
        let toml = format!("unknown_top_level_typo = 42\n{}", minimal_valid_toml());
        std::fs::write(&cfg_path, toml).unwrap();

        let permissive = run_check(&CheckOptions {
            config_path: cfg_path.clone(),
            strict: false,
            json: false,
        });
        assert!(permissive.valid);
        assert_eq!(permissive.ignored_keys, vec!["unknown_top_level_typo"]);
        assert_eq!(permissive.warnings.len(), 1);

        let strict = run_check(&CheckOptions {
            config_path: cfg_path,
            strict: true,
            json: false,
        });
        assert!(!strict.valid);
        assert!(strict.errors.iter().any(|e| e.subsystem == "config"));
    }

    #[test]
    fn invalid_hba_and_auth_file_are_reported() {
        let dir = crate::test_tmp::tempdir();
        let bad_auth = dir.path().join("users.txt");
        std::fs::write(&bad_auth, "alice_missing_colon\n").unwrap();
        let cfg_path = dir.path().join("proxy.toml");
        let toml = format!(
            r#"
{}
[auth]
mode = "scram"
auth_file = {:?}

[[hba]]
action = "allow"
user = "all"
database = "all"
address = "999.999.999.999/99"
"#,
            minimal_valid_toml(),
            bad_auth.to_string_lossy()
        );
        std::fs::write(&cfg_path, toml).unwrap();

        let report = run_check(&CheckOptions {
            config_path: cfg_path,
            strict: false,
            json: false,
        });
        assert!(!report.valid);
        assert!(report.errors.iter().any(|e| e.subsystem == "hba"));
        assert!(report.errors.iter().any(|e| e.subsystem == "auth"));
    }

    #[test]
    fn tls_cert_validity_passes_within_window_and_fails_when_expired() {
        let dir = crate::test_tmp::tempdir();
        let cert_path = format!(
            "{}/tests/fixtures/tls/server-ec.pem",
            env!("CARGO_MANIFEST_DIR")
        );
        let key_path = format!(
            "{}/tests/fixtures/tls/server-ec.pkcs8.pem",
            env!("CARGO_MANIFEST_DIR")
        );
        let cfg_path = dir.path().join("proxy.toml");
        let toml = format!(
            r#"
{}
[tls]
enabled = true
cert_path = {:?}
key_path = {:?}
"#,
            minimal_valid_toml(),
            cert_path,
            key_path
        );
        std::fs::write(&cfg_path, toml).unwrap();

        let pem = std::fs::read(&cert_path).unwrap();
        let der = CertificateDer::from_pem_slice(&pem).unwrap();
        let validity = crate::x509_leaf::parse_x509_validity(der.as_ref()).unwrap();

        let ok_report = run_check_at(
            &CheckOptions {
                config_path: cfg_path.clone(),
                strict: false,
                json: false,
            },
            validity.not_before_epoch + 3600,
        );
        assert!(ok_report.valid, "errors: {:?}", ok_report.errors);
        assert!(ok_report.summary.tls_checked);

        let expired_report = run_check_at(
            &CheckOptions {
                config_path: cfg_path,
                strict: false,
                json: false,
            },
            validity.not_after_epoch + 60,
        );
        assert!(!expired_report.valid);
        assert!(expired_report
            .errors
            .iter()
            .any(|e| e.subsystem == "tls" && e.message.contains("expired")));
    }

    #[test]
    fn signed_plugin_artefact_passes_and_untrusted_key_fails() {
        let dir = crate::test_tmp::tempdir();
        let plugin_dir = dir.path().join("plugins");
        std::fs::create_dir_all(&plugin_dir).unwrap();

        let good_key = plugin_artefact::generate_signing_key().unwrap();
        let wrong_key = plugin_artefact::generate_signing_key().unwrap();
        let good_pub = dir.path().join("good.pub");
        let wrong_pub = dir.path().join("wrong.pub");
        std::fs::write(
            &good_pub,
            plugin_artefact::public_key_pem(&good_key.verifying_key()),
        )
        .unwrap();
        std::fs::write(
            &wrong_pub,
            plugin_artefact::public_key_pem(&wrong_key.verifying_key()),
        )
        .unwrap();

        // Minimal valid WebAssembly module (`\0asm` version 1).
        let minimal_wasm = b"\x00asm\x01\x00\x00\x00";
        let (_manifest, packed) = plugin_artefact::pack(
            &plugin_artefact::PackInput {
                name: "demo-check".to_string(),
                version: "1.0.0".to_string(),
                description: "test".to_string(),
                license: "Apache-2.0".to_string(),
                hooks: Vec::new(),
                wasm: minimal_wasm.to_vec(),
                wasm_signature: None,
            },
            Some(&good_key),
        )
        .unwrap();
        std::fs::write(plugin_dir.join("demo-check.tar.gz"), &packed).unwrap();

        let ok_cfg = dir.path().join("ok.toml");
        std::fs::write(
            &ok_cfg,
            format!(
                r#"
{}
[plugins]
enabled = true
plugin_dir = {:?}
trust_root = {:?}
require_signed_manifest = true
"#,
                minimal_valid_toml(),
                plugin_dir.to_string_lossy(),
                good_pub.to_string_lossy(),
            ),
        )
        .unwrap();

        let ok_res = run_check(&CheckOptions {
            config_path: ok_cfg,
            strict: false,
            json: false,
        });
        assert!(ok_res.valid, "errors: {:?}", ok_res.errors);
        assert_eq!(ok_res.summary.plugins_checked, 1);

        let bad_cfg = dir.path().join("bad.toml");
        std::fs::write(
            &bad_cfg,
            format!(
                r#"
{}
[plugins]
enabled = true
plugin_dir = {:?}
trust_root = {:?}
require_signed_manifest = true
"#,
                minimal_valid_toml(),
                plugin_dir.to_string_lossy(),
                wrong_pub.to_string_lossy(),
            ),
        )
        .unwrap();

        let bad_res = run_check(&CheckOptions {
            config_path: bad_cfg,
            strict: false,
            json: false,
        });
        assert!(!bad_res.valid);
        assert!(bad_res.errors.iter().any(|e| e.subsystem == "plugins"));
    }

    #[test]
    fn lag_routing_or_http_gateway_warns_without_health_user() {
        let dir = crate::test_tmp::tempdir();
        let warn_cfg = dir.path().join("warn.toml");
        std::fs::write(
            &warn_cfg,
            format!("{}\n[http_gateway]\nenabled = true\n", minimal_valid_toml()),
        )
        .unwrap();

        let warn_res = run_check(&CheckOptions {
            config_path: warn_cfg,
            strict: false,
            json: false,
        });
        assert!(warn_res.valid);
        assert!(warn_res
            .warnings
            .iter()
            .any(|w| w.subsystem == "lag_routing" && w.message.contains("health.user")));

        let ok_cfg = dir.path().join("ok.toml");
        std::fs::write(
            &ok_cfg,
            format!(
                "{}\n[health]\nuser = \"postgres\"\n[http_gateway]\nenabled = true\n",
                minimal_valid_toml()
            ),
        )
        .unwrap();

        let ok_res = run_check(&CheckOptions {
            config_path: ok_cfg,
            strict: false,
            json: false,
        });
        assert!(ok_res.valid);
        assert!(!ok_res.warnings.iter().any(|w| w.subsystem == "lag_routing"));
    }
}
