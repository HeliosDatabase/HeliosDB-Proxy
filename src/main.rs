//! HeliosDB Proxy - Main Entry Point
//!
//! Standalone PostgreSQL wire-protocol proxy binary for PostgreSQL and HeliosDB.

#![forbid(unsafe_code)]

use clap::{Args, Parser, Subcommand, ValueEnum};
use heliosdb_proxy::{
    config::ProxyConfig,
    server::ProxyServer,
    skills::{self, InstallMode, InstallTarget},
    Result, VERSION,
};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// HeliosProxy - PostgreSQL wire-protocol connection router and query proxy
#[derive(Parser, Debug)]
#[command(name = "heliosdb-proxy")]
#[command(version = VERSION)]
#[command(
    about = "HeliosProxy - PostgreSQL wire-protocol connection router for PostgreSQL and HeliosDB"
)]
#[command(arg_required_else_help = false)]
struct Cli {
    /// Subcommand. When omitted, runs the proxy daemon with the
    /// flags below.
    #[command(subcommand)]
    command: Option<Command>,

    // ── Daemon-mode flags (used when `command` is None) ──────────
    /// Configuration file path
    #[arg(short, long)]
    config: Option<String>,

    /// Listen address
    #[arg(short, long, default_value = "0.0.0.0:5432")]
    listen: String,

    /// Admin API address. Defaults to loopback: the admin API is privileged, so
    /// the proxy refuses a non-loopback bind without an admin token.
    #[arg(long, default_value = "127.0.0.1:9090")]
    admin: String,

    /// Admin bearer token (CLI mode). Prefer a protected config file for secrets.
    #[arg(long, conflicts_with = "config")]
    admin_token: Option<String>,

    /// Allow an unauthenticated remote admin API (development only, CLI mode).
    #[arg(long, conflicts_with = "config")]
    admin_allow_insecure: bool,

    /// Primary node (host:port)
    #[arg(long)]
    primary: Option<String>,

    /// Standby nodes (can be specified multiple times)
    #[arg(long)]
    standby: Vec<String>,

    /// Enable TR (Transaction Replay). Takes an optional value: `--tr`,
    /// `--tr true`, `--tr false` or `--tr=false` (a bare `bool` field would be
    /// a presence switch that can never turn TR off).
    #[arg(
        long,
        default_value_t = true,
        num_args = 0..=1,
        default_missing_value = "true",
        action = clap::ArgAction::Set
    )]
    tr: bool,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Enable JSON logging
    #[arg(long)]
    json_logs: bool,

    /// Override `[runtime] mode` (`work_stealing` or `thread_per_core`)
    #[arg(long, value_enum)]
    runtime_mode: Option<CliRuntimeMode>,

    /// Override `[runtime] workers` (`0` = auto-detect CPUs)
    #[arg(long)]
    runtime_workers: Option<usize>,

    /// Override `[runtime] driver` (`auto` or `epoll`)
    #[arg(long, value_enum)]
    runtime_driver: Option<CliIoDriver>,

    /// Override `[runtime] pin_cores` (`true` or `false`)
    #[arg(long)]
    runtime_pin_cores: Option<bool>,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum CliRuntimeMode {
    #[value(name = "work_stealing")]
    WorkStealing,
    #[value(name = "thread_per_core")]
    ThreadPerCore,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum CliIoDriver {
    #[value(name = "auto")]
    Auto,
    #[value(name = "epoll")]
    Epoll,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Install bundled resources from this binary into the user's environment.
    Install {
        #[command(subcommand)]
        what: InstallWhat,
    },
    /// Validate a proxy.toml configuration offline (HBA, auth files, TLS PEM + expiry, WASM plugin signatures).
    Check(CheckArgs),
    /// Coordinate a fleet of HeliosProxy instances via admin APIs.
    Cluster(heliosdb_proxy::cluster_cli::ClusterArgs),
    /// Create, inspect, simulate and manage sharding topologies.
    Shard(Box<heliosdb_proxy::shard_cli::ShardArgs>),
    /// Live terminal topology monitor & hot control plane.
    Top(Box<heliosdb_proxy::top::TopArgs>),
    /// Emit deterministic JSON + Markdown release manifests (config reference, compiled features, embedded skills).
    Manifest(ManifestArgs),
}

#[derive(Args, Debug)]
struct ManifestArgs {
    /// Directory where release-manifest.{json,md}, config-reference.{json,md}, and capabilities.json are written.
    #[arg(long)]
    out: Option<std::path::PathBuf>,

    /// Print the release manifest JSON to stdout instead of (or in addition to) writing `--out`.
    #[arg(long)]
    stdout_json: bool,

    /// Print the release manifest Markdown to stdout instead of (or in addition to) writing `--out`.
    #[arg(long)]
    stdout_md: bool,
}

#[derive(Args, Debug)]
struct CheckArgs {
    /// Configuration file path (`-c` / `--config`).
    #[arg(short = 'c', long = "config")]
    config: Option<String>,

    /// Treat unknown config keys and uncompiled enabled features as validation errors.
    #[arg(long)]
    strict: bool,

    /// Emit a structured JSON validation report to stdout.
    #[arg(long)]
    json: bool,
}

#[derive(Subcommand, Debug)]
enum InstallWhat {
    /// Deploy the embedded operator skill bundle (~/.claude/skills, ~/.codex/skills).
    Skills(SkillsArgs),
}

#[derive(Args, Debug)]
struct SkillsArgs {
    /// Where to install. `both` writes to whichever of ~/.claude and ~/.codex exists.
    #[arg(long, value_enum, default_value_t = SkillTargetCli::Both)]
    target: SkillTargetCli,

    /// Symlink the skills into the user's directory instead of copying. The
    /// embedded bundle is extracted to ~/.local/share/heliosdb-proxy/skills/
    /// once; the per-target entries point at it. Re-running this command
    /// after a binary upgrade re-extracts and refreshes the cache, so the
    /// existing symlinks pick up the new content automatically.
    #[arg(long)]
    symlink: bool,

    /// Overwrite pre-existing heliosproxy-* skills at the target. Without this
    /// flag, existing entries are skipped and reported.
    #[arg(long)]
    force: bool,

    /// Print the planned actions without writing anything.
    #[arg(long)]
    dry_run: bool,
}

#[derive(ValueEnum, Clone, Copy, Debug)]
enum SkillTargetCli {
    Claude,
    Codex,
    Both,
}

impl From<SkillTargetCli> for InstallTarget {
    fn from(t: SkillTargetCli) -> Self {
        match t {
            SkillTargetCli::Claude => InstallTarget::Claude,
            SkillTargetCli::Codex => InstallTarget::Codex,
            SkillTargetCli::Both => InstallTarget::Both,
        }
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Some(Command::Install { what }) => {
            // Subcommands set up minimal logging and bypass the daemon path.
            init_logging(&cli.log_level, cli.json_logs);
            return match what {
                InstallWhat::Skills(args) => run_install_skills(args),
            };
        }
        Some(Command::Check(args)) => {
            let exit_code = run_check_command(args, cli.config.as_deref());
            if exit_code != 0 {
                std::process::exit(exit_code);
            }
            return Ok(());
        }
        Some(Command::Cluster(args)) => {
            let rt = build_cli_runtime()?;
            let exit_code = rt.block_on(heliosdb_proxy::cluster_cli::run_cli(args));
            if exit_code != 0 {
                std::process::exit(exit_code);
            }
            return Ok(());
        }
        Some(Command::Shard(args)) => {
            let rt = build_cli_runtime()?;
            let exit_code = rt.block_on(heliosdb_proxy::shard_cli::run_cli(*args));
            if exit_code != 0 {
                std::process::exit(exit_code);
            }
            return Ok(());
        }
        Some(Command::Top(args)) => {
            let rt = build_cli_runtime()?;
            let exit_code = rt.block_on(heliosdb_proxy::top::run_cli(*args));
            if exit_code != 0 {
                std::process::exit(exit_code);
            }
            return Ok(());
        }
        Some(Command::Manifest(args)) => {
            run_manifest_command(args)?;
            return Ok(());
        }
        None => {}
    }

    // Daemon mode (honoring `[runtime] workers` / `--runtime-workers` in both
    // `work_stealing` and `thread_per_core` modes).
    init_logging(&cli.log_level, cli.json_logs);

    tracing::info!("HeliosDB Proxy v{} starting...", VERSION);

    let config = load_config(&cli)?;
    let (rt, plan) =
        heliosdb_proxy::runtime::build_tokio_runtime(&config.runtime).map_err(|e| {
            heliosdb_proxy::ProxyError::Config(format!("failed to build tokio runtime: {e}"))
        })?;
    tracing::info!(
        mode = config.runtime.mode.as_str(),
        configured_workers = plan.configured_workers,
        effective_workers = plan.effective_workers,
        worker_source = plan.source.as_str(),
        pin_cores = plan.pin_cores,
        "Configured daemon runtime"
    );

    rt.block_on(async move {
        #[cfg(feature = "observability")]
        heliosdb_proxy::observability::install_config(&config.observability)?;
        tracing::info!("Starting proxy server on {}", config.listen_address);
        // Retain the config path so SIGHUP can re-read it for a live reload.
        let server = ProxyServer::new(config)?
            .with_config_path(cli.config.clone())
            .with_config_overrides(move |config| apply_runtime_flags(&cli, config));
        serve(server.run()).await?;

        tracing::info!("Proxy server stopped");
        Ok(())
    })
}

fn build_cli_runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| {
            heliosdb_proxy::ProxyError::Config(format!("failed to build CLI runtime: {e}"))
        })
}

/// Run the daemon, then send the trace spans it still holds, also when it
/// failed: its last requests may show why.
async fn serve(run: impl std::future::Future<Output = Result<()>>) -> Result<()> {
    let result = run.await;
    flush_spans().await;
    result
}

/// Send the queued trace spans, for at most `[observability] export_timeout_ms`
/// or until the next stop signal. The signal needs a listener of its own: since
/// the server listened for it, it no longer ends the process by itself.
#[cfg(feature = "observability")]
async fn flush_spans() {
    tokio::select! {
        () = heliosdb_proxy::observability::shutdown() => {}
        () = stop_signal() => {
            tracing::warn!("stop signal during the last trace export: exiting without it");
        }
    }
}

/// This build records no trace spans.
#[cfg(not(feature = "observability"))]
async fn flush_spans() {}

/// Wait for a SIGTERM or SIGINT (Ctrl-C).
#[cfg(feature = "observability")]
async fn stop_signal() {
    let terminate = async {
        #[cfg(unix)]
        if let Ok(mut signals) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signals.recv().await;
            return;
        }
        std::future::pending().await
    };
    tokio::select! {
        () = terminate => {}
        Ok(()) = tokio::signal::ctrl_c() => {}
    }
}

fn run_manifest_command(args: ManifestArgs) -> Result<()> {
    let manifest = heliosdb_proxy::release_manifest::build_manifest();
    if let Some(ref out_dir) = args.out {
        heliosdb_proxy::release_manifest::write_manifest_bundle(out_dir)?;
    }
    if args.stdout_json || (args.out.is_none() && !args.stdout_md) {
        let json = heliosdb_proxy::release_manifest::render_json(&manifest)?;
        print!("{json}");
    }
    if args.stdout_md {
        let md = heliosdb_proxy::release_manifest::render_markdown(&manifest);
        print!("{md}");
    }
    Ok(())
}

fn run_check_command(args: CheckArgs, top_level_config: Option<&str>) -> i32 {
    let Some(path) = args.config.as_deref().or(top_level_config) else {
        if args.json {
            println!(
                r#"{{"valid":false,"errors":[{{"subsystem":"cli","message":"missing -c / --config <path>"}}]}}"#
            );
        } else {
            eprintln!("error: `heliosdb-proxy check` requires `-c <path>` / `--config <path>`");
        }
        return 2;
    };
    let opts = heliosdb_proxy::check_cli::CheckOptions {
        config_path: std::path::PathBuf::from(path),
        strict: args.strict,
        json: args.json,
    };
    let report = heliosdb_proxy::check_cli::run_check(&opts);
    if args.json {
        println!("{}", report.to_json_pretty());
    } else {
        print!("{}", report.to_human());
    }
    if report.valid {
        0
    } else {
        1
    }
}

fn run_install_skills(args: SkillsArgs) -> Result<()> {
    let mode = if args.symlink {
        InstallMode::Symlink
    } else {
        InstallMode::Copy
    };
    let target: InstallTarget = args.target.into();

    let report = skills::install_skills(target, mode, args.force, args.dry_run)
        .map_err(|e| heliosdb_proxy::ProxyError::Internal(format!("install skills: {}", e)))?;

    let prefix = if args.dry_run { "[dry-run] " } else { "" };
    println!(
        "{}heliosproxy skill bundle v{} — {} mode",
        prefix,
        VERSION,
        if args.symlink { "symlink" } else { "copy" }
    );
    if !report.installed.is_empty() {
        println!(
            "{}{} entries {}:",
            prefix,
            report.installed.len(),
            if args.dry_run {
                "would be installed"
            } else {
                "installed"
            }
        );
        for p in &report.installed {
            println!("  + {}", p.display());
        }
    }
    if !report.overwrote.is_empty() {
        println!(
            "{}{} entries {}:",
            prefix,
            report.overwrote.len(),
            if args.dry_run {
                "would be overwritten"
            } else {
                "overwritten"
            }
        );
        for p in &report.overwrote {
            println!("  ~ {}", p.display());
        }
    }
    if !report.skipped.is_empty() {
        println!(
            "{}{} entries skipped (pass --force to overwrite):",
            prefix,
            report.skipped.len()
        );
        for p in &report.skipped {
            println!("  = {}", p.display());
        }
    }
    if !report.errors.is_empty() {
        println!("{}{} errors:", prefix, report.errors.len());
        for (p, e) in &report.errors {
            println!("  ! {}: {}", p.display(), e);
        }
    }
    Ok(())
}

fn init_logging(level: &str, json: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level));
    log_dispatch(filter, json).init();
}

/// The process-wide log subscriber. It has no layer that wants more than
/// `filter` lets through, in any build: `tracing` then switches a refused
/// callsite off once (`Interest::never`) instead of asking about it each time a
/// request passes it. Trace spans are therefore recorded without a layer, see
/// `heliosdb_proxy::observability`.
fn log_dispatch(filter: tracing_subscriber::EnvFilter, json: bool) -> tracing::Dispatch {
    let subscriber = tracing_subscriber::registry().with(filter);
    if json {
        subscriber
            .with(tracing_subscriber::fmt::layer().json())
            .into()
    } else {
        subscriber.with(tracing_subscriber::fmt::layer()).into()
    }
}

fn load_config(cli: &Cli) -> Result<ProxyConfig> {
    if let Some(ref path) = cli.config {
        return ProxyConfig::from_file_with(path, |config| apply_runtime_flags(cli, config));
    }

    let mut config = ProxyConfig {
        listen_address: cli.listen.clone(),
        admin_address: cli.admin.clone(),
        admin_token: cli.admin_token.clone(),
        admin_allow_insecure: cli.admin_allow_insecure,
        tr_enabled: cli.tr,
        ..ProxyConfig::default()
    };

    if let Some(ref primary) = cli.primary {
        config.add_node(primary, "primary")?;
    }
    for standby in &cli.standby {
        config.add_node(standby, "standby")?;
    }
    apply_runtime_flags(cli, &mut config);

    config.validate()?;
    Ok(config)
}

/// Apply the `--runtime-*` flags, which win over `[runtime]`.
fn apply_runtime_flags(cli: &Cli, config: &mut ProxyConfig) {
    if let Some(mode) = cli.runtime_mode {
        config.runtime.mode = match mode {
            CliRuntimeMode::WorkStealing => heliosdb_proxy::config::RuntimeMode::WorkStealing,
            CliRuntimeMode::ThreadPerCore => heliosdb_proxy::config::RuntimeMode::ThreadPerCore,
        };
    }
    if let Some(workers) = cli.runtime_workers {
        config.runtime.workers = workers;
    }
    if let Some(driver) = cli.runtime_driver {
        config.runtime.driver = match driver {
            CliIoDriver::Auto => heliosdb_proxy::config::IoDriver::Auto,
            CliIoDriver::Epoll => heliosdb_proxy::config::IoDriver::Epoll,
        };
    }
    if let Some(pin_cores) = cli.runtime_pin_cores {
        config.runtime.pin_cores = pin_cores;
    }
}

#[cfg(test)]
mod test_tmp;

#[cfg(test)]
mod tests {
    use super::*;

    /// Most log callsites on the relay path are disabled ones, and `tracing`
    /// remembers only `Interest::never`: any other answer has it ask again at
    /// each request.
    #[test]
    fn a_callsite_the_log_filter_refuses_is_off_for_good() {
        let everything = tracing_subscriber::registry();
        let (debug, info) = tracing::subscriber::with_default(everything, || {
            (
                tracing::debug_span!("refused").metadata().unwrap(),
                tracing::info_span!("wanted").metadata().unwrap(),
            )
        });
        for json in [false, true] {
            let log = log_dispatch(tracing_subscriber::EnvFilter::new("info"), json);
            assert!(log.register_callsite(debug).is_never(), "json: {json}");
            assert!(!log.register_callsite(info).is_never(), "json: {json}");
        }
    }

    /// `--config` is validated once and as it will run, so with the
    /// `--runtime-*` flags applied: a warning about it is logged one time.
    #[test]
    fn a_config_file_is_validated_once_with_the_flags_applied() {
        let dir = test_tmp::tempdir();
        let file = dir.path().join("proxy.toml");
        std::fs::write(
            &file,
            r#"
                nodes = [{ host = "127.0.0.1", role = "primary" }]
                health = { check_interval_secs = 2, check_timeout_secs = 2 }
                runtime = { workers = 5000 }
            "#,
        )
        .unwrap();
        let args = ["heliosdb-proxy", "--config", file.to_str().unwrap()];
        let refused = load_config(&Cli::try_parse_from(args).unwrap()).unwrap_err();
        assert!(refused.to_string().contains("runtime.workers"), "{refused}");

        let flags = ["--runtime-workers", "4"];
        let cli = Cli::try_parse_from(args.into_iter().chain(flags)).unwrap();
        let log = dir.path().join("log");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&log).unwrap())
            .finish();
        let config = tracing::subscriber::with_default(subscriber, || load_config(&cli)).unwrap();
        assert_eq!(config.runtime.workers, 4);
        let log = std::fs::read_to_string(&log).unwrap();
        let warned = log.matches("health.check_timeout_secs >=").count();
        assert_eq!(warned, 1, "{log}");
    }

    /// A daemon that ends with an error sends its last spans too.
    #[cfg(feature = "observability")]
    #[tokio::test]
    async fn a_failed_run_still_sends_the_queued_spans() {
        use heliosdb_proxy::{config::ObservabilityConfig, observability, ProxyError};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let collector = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = collector.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = collector.accept().await.unwrap();
            let mut batch = Vec::new();
            // How an OTLP batch ends.
            while !batch.ends_with(b"]}]}]}") {
                assert_ne!(socket.read_buf(&mut batch).await.unwrap(), 0);
            }
            let taken = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
            socket.write_all(taken).await.unwrap();
            // Open until the exporter has read the reply.
            let _ = socket.read_buf(&mut batch).await;
        });
        observability::install_config(&ObservabilityConfig {
            enabled: true,
            otlp_endpoint: Some(format!("http://{address}/v1/traces")),
            // Too long for any export but the last one.
            export_interval_ms: 3_600_000,
            export_timeout_ms: 60_000,
            ..Default::default()
        })
        .unwrap();
        // Let the exporter's first look at its empty queue pass.
        tokio::task::yield_now().await;
        drop(observability::request_span("http_gateway.sql", &[]));
        let failed = async { Err(ProxyError::Internal("no listener".to_string())) };
        assert!(serve(failed).await.is_err());
        let sent = observability::metrics_snapshot();
        assert_eq!((sent.exported_spans, sent.dropped_spans), (1, 0));
    }

    #[test]
    fn deployment_issue9_admin_cli_credentials_are_enforced() {
        let args = [
            "heliosdb-proxy",
            "--primary",
            "127.0.0.1:5432",
            "--admin",
            "0.0.0.0:9090",
        ];
        let cli = Cli::try_parse_from(args).unwrap();
        assert!(load_config(&cli).is_err());
        let mut authenticated = args.to_vec();
        authenticated.extend(["--admin-token", "test-token"]);
        let config = load_config(&Cli::try_parse_from(authenticated).unwrap()).unwrap();
        assert_eq!(config.admin_token.as_deref(), Some("test-token"));
        assert!(!config.admin_allow_insecure);
        for token in ["", "   "] {
            let mut empty = args.to_vec();
            empty.extend(["--admin-token", token]);
            assert!(load_config(&Cli::try_parse_from(empty).unwrap()).is_err());
        }
        let mut insecure = args.to_vec();
        insecure.push("--admin-allow-insecure");
        assert!(
            load_config(&Cli::try_parse_from(insecure).unwrap())
                .unwrap()
                .admin_allow_insecure
        );
        for option in [
            vec!["--admin-token", "test-token"],
            vec!["--admin-allow-insecure"],
        ] {
            let mut args = vec!["heliosdb-proxy", "--config", "proxy.toml"];
            args.extend(option);
            assert!(
                Cli::try_parse_from(args).is_err(),
                "must not silently ignore admin CLI security settings"
            );
        }
    }

    #[test]
    fn daemon_defaults_when_no_args() {
        let cli = Cli::try_parse_from(["heliosdb-proxy"]).unwrap();
        assert!(cli.command.is_none());
        assert_eq!(cli.config, None);
        assert_eq!(cli.listen, "0.0.0.0:5432");
        assert_eq!(cli.admin, "127.0.0.1:9090");
        assert_eq!(cli.primary, None);
        assert!(cli.standby.is_empty());
        assert!(cli.tr);
        assert_eq!(cli.log_level, "info");
        assert!(!cli.json_logs);
    }

    #[test]
    fn parses_config_flag_short_and_long() {
        let short = Cli::try_parse_from(["heliosdb-proxy", "-c", "proxy.toml"]).unwrap();
        assert_eq!(short.config, Some("proxy.toml".to_string()));

        let long = Cli::try_parse_from(["heliosdb-proxy", "--config", "proxy.toml"]).unwrap();
        assert_eq!(long.config, Some("proxy.toml".to_string()));
    }

    #[test]
    fn parses_listen_flag_short_and_long() {
        let short = Cli::try_parse_from(["heliosdb-proxy", "-l", "0.0.0.0:6000"]).unwrap();
        assert_eq!(short.listen, "0.0.0.0:6000");

        let long = Cli::try_parse_from(["heliosdb-proxy", "--listen", "0.0.0.0:6001"]).unwrap();
        assert_eq!(long.listen, "0.0.0.0:6001");
    }

    #[test]
    fn parses_admin_flag() {
        let cli = Cli::try_parse_from(["heliosdb-proxy", "--admin", "10.0.0.5:9999"]).unwrap();
        assert_eq!(cli.admin, "10.0.0.5:9999");
    }

    #[test]
    fn parses_primary_flag() {
        let cli = Cli::try_parse_from(["heliosdb-proxy", "--primary", "10.0.0.1:5432"]).unwrap();
        assert_eq!(cli.primary, Some("10.0.0.1:5432".to_string()));
    }

    #[test]
    fn parses_repeated_standby_flags() {
        let cli = Cli::try_parse_from([
            "heliosdb-proxy",
            "--standby",
            "10.0.0.2:5432",
            "--standby",
            "10.0.0.3:5432",
        ])
        .unwrap();
        assert_eq!(
            cli.standby,
            vec!["10.0.0.2:5432".to_string(), "10.0.0.3:5432".to_string()]
        );
    }

    #[test]
    fn tr_flag_accepts_an_optional_explicit_value() {
        // Default and bare flag keep TR on; an explicit value can turn it off,
        // as docs/configuration.md and docs/transaction-replay.md document.
        assert!(Cli::try_parse_from(["heliosdb-proxy"]).unwrap().tr);
        assert!(Cli::try_parse_from(["heliosdb-proxy", "--tr"]).unwrap().tr);
        assert!(
            Cli::try_parse_from(["heliosdb-proxy", "--tr", "true"])
                .unwrap()
                .tr
        );
        assert!(
            !Cli::try_parse_from(["heliosdb-proxy", "--tr", "false"])
                .unwrap()
                .tr
        );
        assert!(
            !Cli::try_parse_from(["heliosdb-proxy", "--tr=false"])
                .unwrap()
                .tr
        );
        // A bare `--tr` before other flags still parses as true.
        let cli = Cli::try_parse_from(["heliosdb-proxy", "--tr", "--json-logs"]).unwrap();
        assert!(cli.tr && cli.json_logs);
        // Anything that is not a boolean is rejected, not silently ignored.
        assert!(Cli::try_parse_from(["heliosdb-proxy", "--tr", "maybe"]).is_err());
    }

    #[test]
    fn parses_log_level_and_json_logs() {
        let cli =
            Cli::try_parse_from(["heliosdb-proxy", "--log-level", "debug", "--json-logs"]).unwrap();
        assert_eq!(cli.log_level, "debug");
        assert!(cli.json_logs);
    }

    #[test]
    fn parses_install_skills_target_both_dry_run() {
        let cli = Cli::try_parse_from([
            "heliosdb-proxy",
            "install",
            "skills",
            "--target",
            "both",
            "--dry-run",
        ])
        .unwrap();
        match cli.command {
            Some(Command::Install {
                what: InstallWhat::Skills(args),
            }) => {
                assert!(matches!(args.target, SkillTargetCli::Both));
                assert!(args.dry_run);
                assert!(!args.symlink);
                assert!(!args.force);
            }
            other => panic!("expected Install{{Skills}} subcommand, got {:?}", other),
        }
    }

    #[test]
    fn parses_check_subcommand_flags() {
        let cli = Cli::try_parse_from([
            "heliosdb-proxy",
            "check",
            "-c",
            "config/proxy.minimal.toml",
            "--strict",
            "--json",
        ])
        .unwrap();
        match cli.command {
            Some(Command::Check(args)) => {
                assert_eq!(args.config.as_deref(), Some("config/proxy.minimal.toml"));
                assert!(args.strict);
                assert!(args.json);
            }
            other => panic!("expected Check subcommand, got {other:?}"),
        }
    }

    #[test]
    fn check_command_validates_shipped_minimal_config() {
        let path = format!("{}/config/proxy.minimal.toml", env!("CARGO_MANIFEST_DIR"));
        let code = run_check_command(
            CheckArgs {
                config: Some(path),
                strict: false,
                json: true,
            },
            None,
        );
        assert_eq!(code, 0);
    }

    #[test]
    fn rejects_unknown_flag() {
        assert!(Cli::try_parse_from(["heliosdb-proxy", "--not-a-real-flag"]).is_err());
    }

    #[test]
    fn parses_top_subcommand_and_rejects_spotlight() {
        let cli = Cli::try_parse_from([
            "heliosdb-proxy",
            "top",
            "--endpoints",
            "http://127.0.0.1:9090,http://127.0.0.1:9091",
            "--once",
            "--ascii",
            "--json",
            "--view",
            "2",
        ])
        .unwrap();
        match cli.command {
            Some(Command::Top(args)) => {
                assert_eq!(
                    args.endpoints.as_deref(),
                    Some("http://127.0.0.1:9090,http://127.0.0.1:9091")
                );
                assert!(args.once);
                assert!(args.ascii);
                assert!(args.json);
                assert_eq!(args.view, 2);
            }
            other => panic!("expected Top subcommand, got {other:?}"),
        }
        assert!(Cli::try_parse_from(["heliosdb-proxy", "spotlight"]).is_err());
    }

    #[test]
    fn parses_manifest_subcommand() {
        let cli = Cli::try_parse_from([
            "heliosdb-proxy",
            "manifest",
            "--out",
            "dist/manifests",
            "--stdout-json",
        ])
        .unwrap();
        match cli.command {
            Some(Command::Manifest(args)) => {
                assert_eq!(
                    args.out.as_deref(),
                    Some(std::path::Path::new("dist/manifests"))
                );
                assert!(args.stdout_json);
                assert!(!args.stdout_md);
            }
            other => panic!("expected Manifest subcommand, got {other:?}"),
        }
    }
}
