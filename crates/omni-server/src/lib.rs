pub mod accounts;
pub mod admin;
pub mod agent_loop;
pub mod auth;
pub mod connect;
pub mod gateway;
pub mod mcp;
pub mod muse_bridge;
pub mod state;
#[cfg(feature = "telegram")]
pub mod telegram;
#[cfg(feature = "tray")]
pub mod tray;
pub mod tunnel;

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use clap::{Args, Parser, Subcommand};
use omni_core::config::{OmniConfig, PolicyAction};
use omni_core::{OmniDb, ToolRegistry, VERSION};
use omni_skills::{SkillIndex, discover_skill_roots};
use omni_tools::McpHub;
use omni_tools::plugins::{
    disable_plugin, discover_plugins, enable_plugin, ensure_enabled_servers_allowed,
    redact_plugin_for_display,
};
use serde::Serialize;

use crate::admin::admin_router;
use crate::gateway::gateway_router;
use crate::mcp::mcp_router;
use crate::state::AppState;

#[derive(Parser)]
#[command(
    name = "gemini-omni",
    version = VERSION,
    about = "Unified low-RAM Gemini Web Gateway, Hardened PC MCP Server, and Skills Runtime"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Check core runtime readiness, SQLite FTS5, and local AGY skill roots
    Doctor {
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Run a live end-to-end model catalog sync + chat probe
        #[arg(long)]
        live_probe: bool,
    },
    /// Print daemon readiness and version
    Status {
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Manage and query indexed AGY / Open Agent Skills
    Skills(SkillsArgs),
    /// Discover, enable, disable, and sync external plugins (REA, rust-anything, AGY, Claude)
    Plugins(PluginsArgs),
    /// Inspect or sync dynamic per-account Gemini Web models
    Models(ModelsArgs),
    /// Inspect or stop MCP Tunnel (Tailscale / Cloudflare)
    Tunnel(TunnelArgs),
    /// Mint a short-lived stateless HMAC TTL token (omni1.*) for Zero-Trust MCP access
    McpToken(McpTokenArgs),
    /// Open a one-time Chromium login window and persist Gemini cookies via CDP
    CdpLogin(CdpLoginArgs),
    /// Generate, write, or remove client connector configs (claude, opencode, codex, cursor)
    Connect(ConnectArgs),
    /// Launch Claude Code or Antigravity in an isolated Gemini Omni env without modifying global settings
    Launch(LaunchArgs),
    /// Install dynamic tier-aware subagent relay skills/agents (antigravity, claude)
    Relay(RelayArgs),
    /// Start unified Gateway (:8081), MCP (:8767), and Admin (:8768) daemon
    Serve(ServeArgs),
}

#[derive(Args)]
struct McpTokenArgs {
    /// Base data directory containing secret-token.txt
    #[arg(long, default_value = ".")]
    data_dir: PathBuf,
    /// Token time-to-live (examples: 30m, 2h, 90s, 1d)
    #[arg(long, default_value = "30m")]
    ttl: String,
    /// Permission scope: full or readonly
    #[arg(long, default_value = "full")]
    scope: String,
    /// Optional client IP binding (exact IPv4/IPv6)
    #[arg(long)]
    ip: Option<String>,
    /// Output machine-readable JSON
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct CdpLoginArgs {
    /// Account ID to bind and renew via isolated CDP profile
    #[arg(long)]
    account: String,
    /// Base data directory containing omni.db and cdp-profiles/
    #[arg(long, default_value = ".")]
    data_dir: PathBuf,
    /// Optional label when creating a new account record
    #[arg(long)]
    label: Option<String>,
    /// Interactive login timeout in seconds
    #[arg(long, default_value_t = 300)]
    timeout_secs: u64,
    /// Output machine-readable JSON
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct ConnectArgs {
    /// Target client: claude, opencode, codex, cursor, or all
    #[arg(default_value = "all")]
    target: String,
    /// Base data directory containing config.json, omni.db, and secret-token.txt
    #[arg(long, default_value = ".")]
    data_dir: PathBuf,
    /// Atomically merge connector config into the target client's config file
    #[arg(long)]
    write: bool,
    /// Cleanly remove Gemini Omni entries from the target client's config file
    #[arg(long)]
    remove: bool,
    /// Override destination config file path (requires single target with --write/--remove)
    #[arg(long)]
    path: Option<PathBuf>,
    /// Reveal real gateway API keys and MCP token in stdout output (redacted by default)
    #[arg(long)]
    show_secrets: bool,
    /// Output machine-readable JSON
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct LaunchArgs {
    /// Target CLI to launch in isolated Gemini Omni env: claude or agy
    target: String,
    /// Base data directory containing config.json, omni.db, and secret-token.txt
    #[arg(long, default_value = ".")]
    data_dir: PathBuf,
    /// Print the resolved isolated launch specification without spawning the process
    #[arg(long)]
    dry_run: bool,
    /// Reveal real secrets when combined with --dry-run
    #[arg(long)]
    show_secrets: bool,
    /// Output machine-readable JSON (applies to --dry-run)
    #[arg(long)]
    json: bool,
    /// Extra arguments forwarded verbatim to the launched client (pass after `--`)
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    extra_args: Vec<String>,
}

#[derive(Args)]
struct RelayArgs {
    #[command(subcommand)]
    action: RelayCommand,
}

#[derive(Subcommand)]
enum RelayCommand {
    /// Install dynamic tier-aware subagent relay markdown/SKILL files
    Install {
        /// Target runtime: antigravity or claude
        #[arg(long, default_value = "antigravity")]
        target: String,
        /// Base data directory containing config.json and omni.db
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
        /// Optional output directory override (defaults to ~/.gemini/antigravity/skills or ~/.claude/agents)
        #[arg(long)]
        out: Option<PathBuf>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args)]
struct ServeArgs {
    /// Base data directory for config.json, omni.db, tokens, logs, shots, undo
    #[arg(long, default_value = ".")]
    data_dir: PathBuf,
    /// Override LLM Gateway port
    #[arg(long)]
    gateway_port: Option<u16>,
    /// Override MCP Server port
    #[arg(long)]
    mcp_port: Option<u16>,
    /// Override Admin Dashboard port (always bound to 127.0.0.1)
    #[arg(long)]
    admin_port: Option<u16>,
    /// Override OmniSwarm Board UI port (always bound to 127.0.0.1, default 8765)
    #[arg(long, default_value_t = 8765)]
    swarm_port: u16,
    /// Disable the built-in OmniSwarm Board UI server
    #[arg(long)]
    no_swarm: bool,
    /// Tunnel mode for MCP endpoint: tailscale, cloudflare, or none
    #[arg(long)]
    tunnel: Option<String>,
    /// Tunnel exposure mode for Tailscale: private (Serve) or public (Funnel)
    #[arg(long)]
    tunnel_expose: Option<String>,
    /// Tailscale HTTPS port: 443, 8443, or 10000
    #[arg(long)]
    tunnel_https_port: Option<u16>,
    /// Force overwrite existing Tailscale mapping on conflict
    #[arg(long)]
    tunnel_force_overwrite: bool,
}

#[derive(Args)]
struct PluginsArgs {
    #[command(subcommand)]
    action: PluginsCommand,
}

#[derive(Subcommand)]
enum PluginsCommand {
    /// List discovered plugins and their MCP/skill/rule status
    List {
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Enable a discovered plugin and sync its MCP tools / skills / rules
    Enable {
        id: String,
        #[arg(long, default_value = "allow")]
        policy: String,
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Disable a plugin and revoke its external tool policy
    Disable {
        id: String,
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
    },
    /// Sync all enabled external MCP servers and verify tool registration
    Sync {
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args)]
struct ModelsArgs {
    #[command(subcommand)]
    action: ModelsCommand,
}

#[derive(Subcommand)]
enum ModelsCommand {
    /// Sync dynamic models from the configured Gemini account and persist to omni.db
    Sync {
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Show the cached dynamic model catalog from omni.db
    List {
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args)]
struct TunnelArgs {
    #[command(subcommand)]
    action: TunnelCommand,
}

#[derive(Subcommand)]
enum TunnelCommand {
    /// Show tunnel readiness, config, and public-url.txt if present
    Status {
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Tear down active Tailscale Serve/Funnel mapping owned by gemini-omni
    Stop {
        #[arg(long, default_value = ".")]
        data_dir: PathBuf,
    },
}

#[derive(Args)]
struct SkillsArgs {
    #[command(subcommand)]
    action: SkillsCommand,
}

#[derive(Subcommand)]
enum SkillsCommand {
    /// Sync discovered AGY / Open Agent Skills into SQLite FTS5
    Sync {
        /// Path to SQLite database
        #[arg(long, default_value = "omni.db")]
        db: PathBuf,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Search indexed skills using BM25 + Trigram RRF
    Search {
        /// Search query
        query: String,
        /// Path to SQLite database
        #[arg(long, default_value = "omni.db")]
        db: PathBuf,
        /// Maximum number of results
        #[arg(long, default_value_t = 5)]
        limit: usize,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Serialize)]
struct SkillRootCount {
    root: String,
    exists: bool,
    skill_count: usize,
}

#[derive(Serialize)]
struct DoctorReport {
    version: &'static str,
    os: &'static str,
    arch: &'static str,
    sqlite_version: &'static str,
    sqlite_fts5: bool,
    features: Vec<&'static str>,
    crates_ready: bool,
    skill_roots: Vec<SkillRootCount>,
    model_catalog_tier: Option<String>,
    model_catalog_unlocked_count: usize,
    model_catalog_source: Option<String>,
    model_catalog_warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    live_probe: Option<omni_gemini::ResolvedTelemetry>,
}

#[derive(Serialize)]
struct StatusReport {
    name: &'static str,
    version: &'static str,
    phase: &'static str,
    crates_ready: bool,
}

fn compiled_features() -> Vec<&'static str> {
    let mut out = Vec::new();
    if cfg!(feature = "cdp-browser") {
        out.push("cdp-browser");
    }
    if cfg!(feature = "tray") {
        out.push("tray");
    }
    if cfg!(feature = "telegram") {
        out.push("telegram");
    }
    out
}

fn all_crates_ready() -> bool {
    omni_egress::ready()
        && omni_skills::ready()
        && omni_gemini::ready()
        && omni_proc::ready()
        && omni_tools::ready()
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
}

fn count_skills_in_root(root: &Path) -> SkillRootCount {
    let exists = root.is_dir();
    let mut skill_count = 0usize;
    if exists && let Ok(entries) = fs::read_dir(root) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() && p.join("SKILL.md").is_file() {
                skill_count += 1;
            }
        }
    }
    SkillRootCount {
        root: root.display().to_string(),
        exists,
        skill_count,
    }
}

fn scan_default_skill_roots() -> Vec<SkillRootCount> {
    let mut roots = Vec::new();
    if let Some(home) = home_dir() {
        roots.push(home.join(".agents").join("skills"));
        roots.push(home.join(".gemini").join("config").join("skills"));
    }
    if let Ok(cwd) = std::env::current_dir() {
        roots.push(cwd.join(".agents").join("skills"));
    }
    roots.iter().map(|r| count_skills_in_root(r)).collect()
}

pub fn run() -> i32 {
    let cli = Cli::parse();
    match cli.command {
        Commands::Doctor { json, live_probe } => {
            let db = match OmniDb::open_in_memory() {
                Ok(db) => db,
                Err(e) => {
                    eprintln!("doctor failed to open in-memory db: {e}");
                    return 1;
                }
            };
            let sqlite_fts5 = match db.verify_fts5() {
                Ok(ok) => ok,
                Err(e) => {
                    eprintln!("doctor failed fts5 check: {e}");
                    return 1;
                }
            };
            let (cat_tier, cat_count, cat_source, cat_warnings) = if Path::new("omni.db").is_file() {
                if let Ok(disk_db) = OmniDb::open(Path::new("omni.db"))
                    && let Ok(raw) = disk_db.conn().query_row::<String, _, _>(
                        "SELECT value FROM meta WHERE key = 'model_catalog_json'",
                        [],
                        |r| r.get(0),
                    )
                    && let Ok(cat) = serde_json::from_str::<omni_gemini::AccountCatalog>(&raw)
                {
                    (
                        Some(cat.tier),
                        cat.available_models.len(),
                        Some(cat.source),
                        cat.schema_warnings,
                    )
                } else {
                    (None, 0, None, Vec::new())
                }
            } else {
                (None, 0, None, Vec::new())
            };
            let (cat_tier_mut, cat_count_mut, cat_source_mut, cat_warnings_mut, live_probe_res) =
                if live_probe {
                    let base_dir = fs::canonicalize(".").unwrap_or_else(|_| PathBuf::from("."));
                    let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
                    if let Ok(rt) = build_cli_runtime()
                        && let Ok(state) = AppState::build(base_dir, cfg)
                    {
                        rt.block_on(async move {
                            let cat = state.sync_models_now().await;
                            let probe_model = if cat
                                .available_models
                                .iter()
                                .any(|m| m.id == "gemini-4-hydrogen")
                            {
                                "gemini-4-hydrogen@think=medium"
                            } else {
                                "gemini-auto"
                            };
                            let router = state.router.read().expect("router").clone();
                            let tel = match router
                                .generate_with_telemetry(
                                    probe_model,
                                    "What is 17 * 23? Reply with only the number.",
                                )
                                .await
                            {
                                Ok((_, Some(t))) => Some(t),
                                Ok((_, None)) => Some(omni_gemini::ResolvedTelemetry {
                                    requested_model: probe_model.to_owned(),
                                    resolved_mode_category: None,
                                    resolved_thinking_level: None,
                                    transport: "unknown".to_owned(),
                                    downgraded: false,
                                    fallback_note: None,
                                }),
                                Err(e) => Some(omni_gemini::ResolvedTelemetry {
                                    requested_model: probe_model.to_owned(),
                                    resolved_mode_category: None,
                                    resolved_thinking_level: None,
                                    transport: "error".to_owned(),
                                    downgraded: false,
                                    fallback_note: Some(e.to_string()),
                                }),
                            };
                            (
                                Some(cat.tier),
                                cat.available_models.len(),
                                Some(cat.source),
                                cat.schema_warnings,
                                tel,
                            )
                        })
                    } else {
                        (cat_tier, cat_count, cat_source, cat_warnings, None)
                    }
                } else {
                    (cat_tier, cat_count, cat_source, cat_warnings, None)
                };

            let report = DoctorReport {
                version: VERSION,
                os: std::env::consts::OS,
                arch: std::env::consts::ARCH,
                sqlite_version: OmniDb::sqlite_version(),
                sqlite_fts5,
                features: compiled_features(),
                crates_ready: all_crates_ready(),
                skill_roots: scan_default_skill_roots(),
                model_catalog_tier: cat_tier_mut,
                model_catalog_unlocked_count: cat_count_mut,
                model_catalog_source: cat_source_mut,
                model_catalog_warnings: cat_warnings_mut,
                live_probe: live_probe_res,
            };
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).expect("serialize doctor report")
                );
            } else {
                println!(
                    "gemini-omni v{} ({}/{})",
                    report.version, report.os, report.arch
                );
                println!(
                    "sqlite={} fts5={} crates_ready={}",
                    report.sqlite_version, report.sqlite_fts5, report.crates_ready
                );
                for r in &report.skill_roots {
                    println!(
                        "skill_root={} exists={} count={}",
                        r.root, r.exists, r.skill_count
                    );
                }
            }
            0
        }
        Commands::Status { json } => {
            let report = StatusReport {
                name: "gemini-omni",
                version: VERSION,
                phase: "phase-0-core",
                crates_ready: all_crates_ready(),
            };
            if json {
                println!(
                    "{}",
                    serde_json::to_string(&report).expect("serialize status report")
                );
            } else {
                println!(
                    "{} v{} [{}] ready={}",
                    report.name, report.version, report.phase, report.crates_ready
                );
            }
            0
        }
        Commands::Skills(args) => match args.action {
            SkillsCommand::Sync { db: db_path, json } => {
                let db = match OmniDb::open(&db_path) {
                    Ok(d) => d,
                    Err(e) => {
                        eprintln!("failed to open db: {e}");
                        return 1;
                    }
                };
                let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
                let home = home_dir();
                let (cfg, _) = OmniConfig::load_or_safe_recovery(&cwd.join("config.json"));
                let extra_roots: Vec<PathBuf> = cfg.skills.extra_roots.iter().map(PathBuf::from).collect();
                let roots = discover_skill_roots(&cwd, home.as_deref(), &extra_roots);
                let t0 = Instant::now();
                let stats = match SkillIndex::sync(&db, &roots) {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("skills sync failed: {e}");
                        return 1;
                    }
                };
                let elapsed_ms = t0.elapsed().as_millis();
                if json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "indexed": stats.indexed,
                            "skipped": stats.skipped,
                            "removed": stats.removed,
                            "failed": stats.failed,
                            "total": stats.total,
                            "elapsed_ms": elapsed_ms,
                        })
                    );
                } else {
                    println!(
                        "synced {} skills (indexed={}, skipped={}, removed={}, failed={}) in {}ms",
                        stats.total,
                        stats.indexed,
                        stats.skipped,
                        stats.removed,
                        stats.failed,
                        elapsed_ms
                    );
                }
                0
            }
            SkillsCommand::Search {
                query,
                db: db_path,
                limit,
                json,
            } => {
                let db = match OmniDb::open(&db_path) {
                    Ok(d) => d,
                    Err(e) => {
                        eprintln!("failed to open db: {e}");
                        return 1;
                    }
                };
                let t0 = Instant::now();
                let hits = match SkillIndex::search(&db, &query, limit) {
                    Ok(h) => h,
                    Err(e) => {
                        eprintln!("skills search failed: {e}");
                        return 1;
                    }
                };
                let elapsed_ms = t0.elapsed().as_millis();
                if json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "query": query,
                            "elapsed_ms": elapsed_ms,
                            "hits": hits,
                        })
                    );
                } else {
                    println!("{} hit(s) in {}ms:", hits.len(), elapsed_ms);
                    for h in hits {
                        println!(
                            "  - {} [{}] ({:.4}): {}",
                            h.name, h.trust_tier, h.score, h.description
                        );
                    }
                }
                0
            }
        },
        Commands::Plugins(args) => run_plugins(args),
        Commands::Models(args) => run_models(args),
        Commands::Tunnel(args) => run_tunnel(args),
        Commands::McpToken(args) => run_mcp_token(args),
        Commands::CdpLogin(args) => run_cdp_login(args),
        Commands::Connect(args) => run_connect(args),
        Commands::Launch(args) => run_launch(args),
        Commands::Relay(args) => run_relay(args),
        Commands::Serve(args) => run_serve(args),
    }
}

fn build_cli_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

fn build_daemon_runtime(worker_threads: usize) -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads.clamp(1, 8))
        .max_blocking_threads(16)
        .thread_keep_alive(std::time::Duration::from_secs(15))
        .thread_stack_size(1024 * 1024)
        .enable_all()
        .build()
}

fn run_plugins(args: PluginsArgs) -> i32 {
    let rt = match build_cli_runtime() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("tokio runtime error: {e}");
            return 1;
        }
    };
    let home = home_dir();
    match args.action {
        PluginsCommand::List { data_dir, json } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let hub = McpHub::new(&base_dir);
            let servers = hub.load_servers();
            let reg = ToolRegistry::new();
            let list: Vec<_> = discover_plugins(home.as_deref(), &servers, &reg, &cfg)
                .into_iter()
                .map(|p| redact_plugin_for_display(&p))
                .collect();
            if json {
                println!("{}", serde_json::to_string_pretty(&list).unwrap());
            } else {
                println!("Discovered {} plugin(s):", list.len());
                for p in &list {
                    let state_str = if p.enabled { "ENABLED" } else { "disabled" };
                    let kind_str = if p.has_mcp { "mcp" } else { "skills/rules" };
                    println!(
                        "  - {:24} [{}] ({}, {}, policy={}) - {}",
                        p.id, state_str, p.source, kind_str, p.policy, p.description
                    );
                }
            }
            0
        }
        PluginsCommand::Enable {
            id,
            policy,
            data_dir,
            json,
        } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let _ = fs::create_dir_all(&base_dir);
            let (mut cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let hub = McpHub::new(&base_dir);
            let reg = ToolRegistry::new();
            let pol = match policy.trim().to_ascii_lowercase().as_str() {
                "ask" => PolicyAction::Ask,
                "deny" => PolicyAction::Deny,
                _ => PolicyAction::Allow,
            };
            let res = rt.block_on(enable_plugin(
                &id,
                pol,
                home.as_deref(),
                &base_dir,
                &mut cfg,
                &hub,
                &reg,
            ));
            match res {
                Ok(r) => {
                    if r.skills_added
                        && let Ok(db) = OmniDb::open(&base_dir.join("omni.db"))
                    {
                        let extra: Vec<PathBuf> =
                            cfg.skills.extra_roots.iter().map(PathBuf::from).collect();
                        let roots = discover_skill_roots(&base_dir, home.as_deref(), &extra);
                        let _ = SkillIndex::sync(&db, &roots);
                    }
                    if json {
                        println!("{}", serde_json::to_string_pretty(&r).unwrap());
                    } else {
                        println!(
                            "Plugin '{}' enabled (tools_synced={}, skills_added={}, rules_added={})",
                            r.id, r.tools_synced, r.skills_added, r.rules_added
                        );
                        if !r.tool_names.is_empty() {
                            println!("  Tools: {}", r.tool_names.join(", "));
                        }
                        if let Some(err) = r.error {
                            eprintln!("  [sync warning] {err}");
                        }
                    }
                    0
                }
                Err(e) => {
                    eprintln!("enable failed: {e}");
                    1
                }
            }
        }
        PluginsCommand::Disable { id, data_dir } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let (mut cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let hub = McpHub::new(&base_dir);
            let reg = ToolRegistry::new();
            match rt.block_on(disable_plugin(
                &id,
                home.as_deref(),
                &base_dir,
                &mut cfg,
                &hub,
                &reg,
            )) {
                Ok(()) => {
                    println!("Plugin '{id}' disabled.");
                    0
                }
                Err(e) => {
                    eprintln!("disable failed: {e}");
                    1
                }
            }
        }
        PluginsCommand::Sync { data_dir, json } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let (mut cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let hub = McpHub::new(&base_dir);
            let reg = ToolRegistry::new();
            rt.block_on(hub.sync_registry(&reg));
            let servers = hub.load_servers();
            ensure_enabled_servers_allowed(&base_dir, &mut cfg, &servers);
            let ext_tools: Vec<String> = reg
                .list_all()
                .into_iter()
                .filter(|t| t.external_server_id.is_some() && t.enabled)
                .map(|t| t.name)
                .collect();
            if json {
                println!(
                    "{}",
                    serde_json::json!({"synced_tools": ext_tools.len(), "tools": ext_tools})
                );
            } else {
                println!("Synced {} external MCP tool(s).", ext_tools.len());
            }
            0
        }
    }
}

fn run_models(args: ModelsArgs) -> i32 {
    let rt = match build_cli_runtime() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("tokio runtime error: {e}");
            return 1;
        }
    };
    match args.action {
        ModelsCommand::Sync { data_dir, json } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let state = match AppState::build(base_dir, cfg) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("failed to initialize state: {e}");
                    return 1;
                }
            };
            let cat = rt.block_on(state.sync_models_now());
            let warn = state.account_pool.auth_warning();
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "tier": cat.tier,
                        "authenticated": cat.authenticated,
                        "source": cat.source,
                        "synced_at": cat.synced_at,
                        "query_signature": cat.query_signature,
                        "gemini_bl": cat.gemini_bl,
                        "available_models": cat.available_models,
                        "locked_models": cat.locked_models,
                        "schema_warnings": cat.schema_warnings,
                        "auth_warning": warn,
                    }))
                    .unwrap()
                );
            } else {
                println!(
                    "tier={} authenticated={} source={} unlocked={} locked={}",
                    cat.tier,
                    cat.authenticated,
                    cat.source,
                    cat.available_models.len(),
                    cat.locked_models.len()
                );
                for m in &cat.available_models {
                    println!("  [unlocked] {} ({})", m.id, m.display_name);
                }
                for m in &cat.locked_models {
                    println!("  [locked]   {} ({})", m.id, m.display_name);
                }
                if let Some(w) = warn {
                    eprintln!("auth_warning: {w}");
                }
            }
            0
        }
        ModelsCommand::List { data_dir, json } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let state = match AppState::build(base_dir, cfg) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("failed to initialize state: {e}");
                    return 1;
                }
            };
            let cat = state.model_catalog.snapshot();
            if json {
                println!("{}", serde_json::to_string_pretty(&cat).unwrap());
            } else {
                println!(
                    "tier={} source={} unlocked={} locked={}",
                    cat.tier,
                    cat.source,
                    cat.available_models.len(),
                    cat.locked_models.len()
                );
                for m in &cat.available_models {
                    println!("  - {} ({})", m.id, m.display_name);
                }
            }
            0
        }
    }
}

fn run_tunnel(args: TunnelArgs) -> i32 {
    let rt = match build_cli_runtime() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("tokio runtime error: {e}");
            return 1;
        }
    };
    match args.action {
        TunnelCommand::Status { data_dir, json } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let mgr = crate::tunnel::TunnelManager::new(&cfg.tunnel, cfg.server.port);
            let mut st = mgr.status();
            if let Ok(pub_u) = fs::read_to_string(base_dir.join("public-url.txt")) {
                let u = pub_u.trim().to_owned();
                if !u.is_empty() {
                    st.mcp_url = Some(u);
                }
            }
            if json {
                println!("{}", serde_json::to_string_pretty(&st).unwrap());
            } else {
                println!(
                    "Tunnel config: mode={} expose={} https_port={} target_port={}",
                    st.mode, st.expose, st.https_port, st.target_port
                );
                println!(
                    "Binaries: tailscale={} cloudflared={}",
                    st.tailscale_available, st.cloudflared_available
                );
                if let Some(u) = st.mcp_url {
                    println!("Last MCP URL: {u}");
                }
            }
            0
        }
        TunnelCommand::Stop { data_dir } => {
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let mgr = crate::tunnel::TunnelManager::new(&cfg.tunnel, cfg.server.port);
            let st = rt.block_on(mgr.stop(true));
            println!("Tunnel stopped (mode={}).", st.mode);
            0
        }
    }
}

fn run_mcp_token(args: McpTokenArgs) -> i32 {
    let base_dir = fs::canonicalize(&args.data_dir).unwrap_or(args.data_dir);
    let _ = fs::create_dir_all(&base_dir);

    let ttl_secs = match omni_core::security::parse_ttl_spec(&args.ttl) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("error: {e}");
            return 1;
        }
    };
    let scope = match omni_core::security::McpTokenScope::parse_str(&args.scope) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: {e}");
            return 1;
        }
    };
    let master_secret = crate::auth::load_or_create_token(&base_dir.join("secret-token.txt"));
    let token = match omni_core::security::issue_mcp_ttl_token(
        &master_secret,
        ttl_secs,
        scope,
        args.ip.clone(),
    ) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("failed to issue MCP TTL token: {e}");
            return 1;
        }
    };
    let expires_at = crate::auth::unix_now().saturating_add(ttl_secs);
    let clean_ip = args
        .ip
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if args.json {
        println!(
            "{}",
            serde_json::json!({
                "token": token,
                "scope": scope.as_str(),
                "ttl_secs": ttl_secs,
                "expires_at": expires_at,
                "ip": clean_ip,
            })
        );
    } else {
        println!("token      : {token}");
        println!("scope      : {}", scope.as_str());
        println!("ttl_secs   : {ttl_secs}");
        println!("expires_at : {expires_at}");
        println!("ip_binding : {}", clean_ip.unwrap_or("any"));
    }
    0
}

fn run_cdp_login(args: CdpLoginArgs) -> i32 {
    let base_dir = fs::canonicalize(&args.data_dir).unwrap_or(args.data_dir);
    if let Err(e) = fs::create_dir_all(&base_dir) {
        eprintln!("failed to create data_dir: {e}");
        return 1;
    }

    let mgr = omni_gemini::CdpRenewalManager::new(base_dir.join("cdp-profiles"));
    let profile_dir = match mgr.profile_dir(&args.account) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("invalid account id: {e}");
            return 1;
        }
    };

    let rt = match build_cli_runtime() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("tokio runtime error: {e}");
            return 1;
        }
    };

    let timeout = std::time::Duration::from_secs(args.timeout_secs.max(15));
    eprintln!(
        "Opening Chromium for CDP login (account={}, timeout={}s, profile={})...",
        args.account,
        timeout.as_secs(),
        profile_dir.display()
    );
    eprintln!("Please sign in to https://gemini.google.com/app in the opened browser window.");

    let renewed = match rt.block_on(mgr.interactive_login(&args.account, timeout)) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("CDP login failed: {e}");
            return 1;
        }
    };

    let db = match OmniDb::open(&base_dir.join("omni.db")) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("failed to open omni.db: {e}");
            return 1;
        }
    };

    let updated = match crate::accounts::update_account_cookies_in_db(
        &db,
        &args.account,
        &renewed.cookie_str,
    ) {
        Ok(changed) => changed,
        Err(e) => {
            eprintln!("failed to persist cookies: {e}");
            return 1;
        }
    };

    let (saved_id, created) = if updated {
        (args.account.clone(), false)
    } else {
        let mut session = omni_gemini::AccountSession::from_cookie_str(&renewed.cookie_str, None);
        session.id = args.account.clone();
        session.label = args
            .label
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("CDP {}", args.account));
        match crate::accounts::insert_or_update_account(&db, &session, None) {
            Ok(saved) => (saved.id, true),
            Err(e) => {
                eprintln!("failed to insert account into omni.db: {e}");
                return 1;
            }
        }
    };

    if args.json {
        println!(
            "{}",
            serde_json::json!({
                "ok": true,
                "account_id": saved_id,
                "created": created,
                "cookie_count": renewed.cookie_count,
                "profile_dir": profile_dir.display().to_string(),
            })
        );
    } else {
        println!(
            "CDP login succeeded for account '{}' ({} Google cookies saved, {}).",
            saved_id,
            renewed.cookie_count,
            if created { "new account created" } else { "existing account updated" }
        );
    }
    0
}

fn load_cached_catalog(base_dir: &Path) -> Option<omni_gemini::AccountCatalog> {
    let db_path = base_dir.join("omni.db");
    if !db_path.is_file() {
        return None;
    }
    let db = OmniDb::open(&db_path).ok()?;
    let raw: String = db
        .conn()
        .query_row(
            "SELECT value FROM meta WHERE key = 'model_catalog_json'",
            [],
            |r| r.get(0),
        )
        .ok()?;
    serde_json::from_str(&raw).ok()
}

fn run_connect(args: ConnectArgs) -> i32 {
    use crate::connect::{
        ConnectTarget, build_connect_context, remove_connector_config, render_snippet,
        write_connector_config,
    };

    if args.write && args.remove {
        eprintln!("error: --write and --remove cannot be used together");
        return 1;
    }

    let targets: Vec<ConnectTarget> = if args.target.trim().eq_ignore_ascii_case("all") {
        ConnectTarget::all().to_vec()
    } else {
        match ConnectTarget::parse_str(&args.target) {
            Ok(t) => vec![t],
            Err(e) => {
                eprintln!("error: {e}");
                return 1;
            }
        }
    };

    if args.path.is_some() && targets.len() != 1 {
        eprintln!("error: --path requires a single target (claude, opencode, codex, or cursor)");
        return 1;
    }

    let base_dir = fs::canonicalize(&args.data_dir).unwrap_or(args.data_dir);
    let _ = fs::create_dir_all(&base_dir);
    let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
    let catalog = load_cached_catalog(&base_dir);
    let mcp_tok = crate::auth::load_or_create_token(&base_dir.join("secret-token.txt"));
    let home = home_dir();

    if args.write || args.remove {
        let write_ctx = build_connect_context(&cfg, catalog.as_ref(), &mcp_tok, None, true);
        let mut results = Vec::with_capacity(targets.len());
        for t in targets {
            let dest = if let Some(ref p) = args.path {
                p.clone()
            } else if let Some(ref h) = home {
                t.default_config_path(h)
            } else {
                eprintln!("error: unable to resolve home directory; pass --path <file>");
                return 1;
            };
            let res = if args.write {
                write_connector_config(t, &write_ctx, &dest)
            } else {
                remove_connector_config(t, &dest)
            };
            match res {
                Ok(r) => results.push(r),
                Err(e) => {
                    eprintln!("error ({}): {e}", t.as_str());
                    return 1;
                }
            }
        }
        if args.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({ "results": results })).unwrap()
            );
        } else {
            for r in &results {
                println!(
                    "[{}] {} -> {} ({} bytes){}",
                    r.target,
                    r.action,
                    r.path,
                    r.bytes_written,
                    r.backup_path
                        .as_deref()
                        .map(|b| format!(" [backup: {b}]"))
                        .unwrap_or_default()
                );
            }
        }
        return 0;
    }

    let display_ctx =
        build_connect_context(&cfg, catalog.as_ref(), &mcp_tok, None, args.show_secrets);
    let snippets: Vec<_> = targets
        .into_iter()
        .map(|t| render_snippet(t, &display_ctx, home.as_deref()))
        .collect();

    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "context": display_ctx,
                "snippets": snippets,
            }))
            .unwrap()
        );
    } else {
        for s in &snippets {
            println!("=== {} ({}) ===", s.display_name, s.config_path);
            println!("{}", s.snippet);
            if !s.env_commands.is_empty() {
                println!("-- Quick env:");
                for cmd in &s.env_commands {
                    println!("  {cmd}");
                }
            }
            println!();
        }
        if display_ctx.secrets_redacted {
            eprintln!("Note: secrets are redacted by default. Pass --show-secrets to reveal.");
        }
    }
    0
}

fn run_launch(args: LaunchArgs) -> i32 {
    use crate::connect::{LaunchTarget, build_launch_spec, execute_launch, redact_launch_spec};

    let target = match LaunchTarget::parse_str(&args.target) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("error: {e}");
            return 1;
        }
    };

    let base_dir = fs::canonicalize(&args.data_dir).unwrap_or(args.data_dir);
    let _ = fs::create_dir_all(&base_dir);
    let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
    let catalog = load_cached_catalog(&base_dir);
    let mcp_tok = crate::auth::load_or_create_token(&base_dir.join("secret-token.txt"));

    let spec = build_launch_spec(
        target,
        &cfg,
        catalog.as_ref(),
        &mcp_tok,
        None,
        &args.extra_args,
    );

    if args.dry_run {
        let shown = if args.show_secrets {
            spec
        } else {
            redact_launch_spec(&spec)
        };
        if args.json {
            println!("{}", serde_json::to_string_pretty(&shown).unwrap());
        } else {
            println!("target={} binary={}", shown.target, shown.binary);
            if !shown.args.is_empty() {
                println!("args={:?}", shown.args);
            }
            for (k, v) in &shown.env {
                println!("  {k}={v}");
            }
        }
        return 0;
    }

    match execute_launch(&spec) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {e}");
            1
        }
    }
}

fn run_relay(args: RelayArgs) -> i32 {
    use crate::connect::{RelayTarget, build_relay_preset, install_relay_assets};

    match args.action {
        RelayCommand::Install {
            target,
            data_dir,
            out,
            json,
        } => {
            let parsed_target = match RelayTarget::parse_str(&target) {
                Ok(t) => t,
                Err(e) => {
                    eprintln!("error: {e}");
                    return 1;
                }
            };
            let base_dir = fs::canonicalize(&data_dir).unwrap_or(data_dir);
            let _ = fs::create_dir_all(&base_dir);
            let (cfg, _) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
            let catalog = load_cached_catalog(&base_dir);
            let preset = build_relay_preset(&cfg, catalog.as_ref());

            let out_dir = if let Some(custom) = out {
                custom
            } else if let Some(h) = home_dir() {
                parsed_target.default_out_dir(&h)
            } else {
                eprintln!("error: unable to resolve home directory; pass --out <dir>");
                return 1;
            };

            match install_relay_assets(parsed_target, &preset, &out_dir) {
                Ok(res) => {
                    if json {
                        println!("{}", serde_json::to_string_pretty(&res).unwrap());
                    } else {
                        println!(
                            "Installed {} relay (tier={}, fast={}, reasoning={}):",
                            res.target,
                            res.preset.tier,
                            res.preset.fast_model,
                            res.preset.reasoning_model
                        );
                        for f in &res.written_files {
                            println!("  - {f}");
                        }
                    }
                    0
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    1
                }
            }
        }
    }
}

fn run_serve(args: ServeArgs) -> i32 {
    let base_dir = fs::canonicalize(&args.data_dir).unwrap_or(args.data_dir);
    let _ = fs::create_dir_all(&base_dir);

    let (mut cfg, warn) = OmniConfig::load_or_safe_recovery(&base_dir.join("config.json"));
    if let Some(w) = warn {
        eprintln!("[config warning] {w}");
    }
    if let Some(gp) = args.gateway_port {
        cfg.gateway.port = gp;
    }
    if let Some(mp) = args.mcp_port {
        cfg.server.port = mp;
    }
    if let Some(ap) = args.admin_port {
        cfg.admin.port = ap;
    }
    if let Some(ref tm) = args.tunnel {
        cfg.tunnel.mode = tm.clone();
    }
    if let Some(ref te) = args.tunnel_expose {
        cfg.tunnel.expose = te.clone();
    }
    if let Some(tp) = args.tunnel_https_port {
        cfg.tunnel.https_port = tp;
    }
    if args.tunnel_force_overwrite {
        cfg.tunnel.force_overwrite = true;
    }
    cfg.tunnel.target_port = cfg.server.port;
    if let Err(e) = cfg.validate() {
        eprintln!("invalid config: {e}");
        return 1;
    }

    let rt = match build_daemon_runtime(cfg.server.worker_threads) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("tokio runtime error: {e}");
            return 1;
        }
    };

    rt.block_on(async move {
        let state = match AppState::build(base_dir.clone(), cfg.clone()) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("failed to initialize AppState: {e}");
                return 1;
            }
        };

        // Sync external MCP hub & AGY skills in background on startup
        let st_bg = Arc::clone(&state);
        let extra_roots: Vec<PathBuf> = cfg.skills.extra_roots.iter().map(PathBuf::from).collect();
        tokio::spawn(async move {
            st_bg.executor.mcp_hub.sync_registry(&st_bg.registry).await;
            let servers = st_bg.executor.mcp_hub.load_servers();
            {
                let mut live = st_bg.config.write().expect("cfg");
                ensure_enabled_servers_allowed(&st_bg.base_dir, &mut live, &servers);
            }
            let home = home_dir();
            let roots = discover_skill_roots(&st_bg.base_dir, home.as_deref(), &extra_roots);
            if let Ok(g) = st_bg.db.lock() {
                let _ = SkillIndex::sync(&g, &roots);
            }
            // Dedicated periodic SQLite + ReadCache maintenance compaction task
            let st_maint = Arc::clone(&st_bg);
            let maint_secs = std::env::var("GEMINI_OMNI_MAINTENANCE_INTERVAL_SECS")
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|&s| (2..=86_400).contains(&s))
                .unwrap_or(900);
            tokio::spawn(async move {
                let mut miv = tokio::time::interval(std::time::Duration::from_secs(maint_secs));
                miv.tick().await;
                loop {
                    miv.tick().await;
                    let _ = st_maint.run_maintenance_compact();
                }
            });

            // Proactive Google RotateCookies keep-alive every 5 minutes so __Secure-1PSIDTS
            // and __Secure-1PSIDCC stay fresh while the daemon is running.
            let st_rot = Arc::clone(&st_bg);
            tokio::spawn(async move {
                let mut riv = tokio::time::interval(std::time::Duration::from_secs(300));
                riv.tick().await;
                let rot_client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(15))
                    .build()
                    .unwrap_or_default();
                loop {
                    riv.tick().await;
                    let accounts = st_rot.web_client.pool.list_sessions();
                    for acc in accounts {
                        if !acc.enabled || acc.status == "disabled" || acc.status == "auth_error" {
                            continue;
                        }
                        if let Some(rotated) =
                            omni_gemini::rotate_google_cookies(&rot_client, &acc.cookie_str).await
                        {
                            st_rot
                                .web_client
                                .pool
                                .update_cookies_by_id(&acc.id, &rotated);
                            if let Ok(g) = st_rot.db.lock() {
                                let _ = crate::accounts::update_account_cookies_in_db(
                                    &g, &acc.id, &rotated,
                                );
                            }
                        }
                    }
                }
            });

            // Note: Background direct HTTP quota sync to Google's /executeQuery is disabled
            // because Google returns HTTP 401 to non-browser requests and causes false-positive
            // auth_error status on healthy accounts. Real-time quota is synced cleanly via the
            // Edge extension (same-origin fetch -> /api/accounts/extension-sync).

            // Initial live model catalog sync + proactive pre-warm of NativeBrowserEngine
            // for ALL active accounts (up to 4 unique profiles) so switching between Pro/Plus
            // or parallel swarm workers has zero cold-start latency!
            let _ = st_bg.run_maintenance_compact();
            if st_bg.native_engine.is_available() {
                let st_warm = Arc::clone(&st_bg);
                tokio::spawn(async move {
                    let sessions = st_warm.account_pool.list_sessions();
                    let mut warmed_keys = std::collections::HashSet::<(String, String)>::new();
                    let mut targets: Vec<(String, Option<String>)> = Vec::new();
                    for acc in sessions
                        .iter()
                        .filter(|a| a.provider == "gemini" && a.enabled && a.status != "disabled")
                    {
                        if let Some(pid) = st_warm
                            .native_engine
                            .resolve_profile_for_account(Some(&acc.id))
                        {
                            let au_key = acc.auth_user.clone().unwrap_or_else(|| "0".to_owned());
                            if warmed_keys.insert((pid.clone(), au_key)) {
                                targets.push((pid, acc.auth_user.clone()));
                            }
                        }
                        if targets.len() >= 4 {
                            break;
                        }
                    }
                    if targets.is_empty()
                        && let Some(pid) = st_warm.native_engine.resolve_profile_for_account(None)
                    {
                        targets.push((pid, None));
                    }
                    let mut handles = Vec::with_capacity(targets.len());
                    for (pid, au) in targets {
                        let eng = Arc::clone(&st_warm.native_engine);
                        handles.push(tokio::spawn(async move {
                            let _ = eng.warm_profile(&pid, au.as_deref()).await;
                        }));
                    }
                    for h in handles {
                        let _ = h.await;
                    }
                    // Immediately populate live quotas across Gemini, OpenAI, and Muse,
                    // then refresh periodically every 60s without ever crossing profile engines.
                    let sync_all_native_quotas = |st: Arc<AppState>| async move {
                        let now_s = crate::auth::unix_now();
                        let targets: Vec<(String, String)> = st
                            .account_pool
                            .list_sessions()
                            .into_iter()
                            .filter(|a| {
                                if !a.enabled || a.status == "disabled" {
                                    return false;
                                }
                                if a.provider == "gemini"
                                    && st
                                        .native_engine
                                        .resolve_profile_for_account(Some(&a.id))
                                        .is_none()
                                {
                                    return false;
                                }
                                st.account_pool
                                    .get_realtime_quota(&a.id)
                                    .is_none_or(|rq| rq.is_stale(now_s))
                            })
                            .map(|a| (a.id, a.provider))
                            .collect();
                        let mut qh = Vec::with_capacity(targets.len());
                        for (aid, prov) in targets {
                            let st_one = Arc::clone(&st);
                            qh.push(tokio::spawn(async move {
                                if prov == "openai" || prov == "muse" || prov == "claude" {
                                    let kind = omni_gemini::WebProviderKind::from_str_lossy(&prov);
                                    if let Ok(Ok(sync_res)) = tokio::time::timeout(
                                        std::time::Duration::from_secs(20),
                                        st_one.web_provider_engine.sync_profile(&aid, kind),
                                    )
                                    .await
                                    {
                                        if let Some(q) = sync_res.quota {
                                            st_one.account_pool.set_realtime_quota(&aid, q);
                                        }
                                        if sync_res.catalog.authenticated {
                                            st_one
                                                .model_catalog
                                                .update_for_account(&aid, sync_res.catalog.clone());
                                            let agg = st_one.model_catalog.snapshot();
                                            st_one.persist_catalog(&agg);
                                        }
                                    }
                                } else {
                                    let _ = tokio::time::timeout(
                                        std::time::Duration::from_secs(12),
                                        st_one.web_client.sync_account_usage_quota_native_only(&aid),
                                    )
                                    .await;
                                }
                            }));
                        }
                        for h in qh {
                            let _ = h.await;
                        }
                    };
                    sync_all_native_quotas(Arc::clone(&st_warm)).await;
                    loop {
                        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                        sync_all_native_quotas(Arc::clone(&st_warm)).await;
                    }
                });
            }
            let _ = st_bg.sync_models_now().await;
        });

        #[cfg(feature = "tray")]
        crate::tray::start_tray_if_enabled(Arc::clone(&state));

        #[cfg(feature = "telegram")]
        if cfg.features.telegram_enabled
            && let (Ok(bot_tok), Ok(chats_raw)) = (
                std::env::var("GEMINI_OMNI_TELEGRAM_TOKEN"),
                std::env::var("GEMINI_OMNI_TELEGRAM_CHATS"),
            )
        {
            let ids: Vec<i64> = chats_raw
                .split(',')
                .filter_map(|s| s.trim().parse::<i64>().ok())
                .collect();
            crate::telegram::spawn_telegram_bridge(Arc::clone(&state), bot_tok, ids);
        }

        let gw_addr: SocketAddr = format!("{}:{}", cfg.gateway.host, cfg.gateway.port)
            .parse()
            .expect("valid gateway addr");
        let mcp_addr: SocketAddr = format!("{}:{}", cfg.server.host, cfg.server.port)
            .parse()
            .expect("valid mcp addr");
        let adm_addr: SocketAddr = format!("127.0.0.1:{}", cfg.admin.port)
            .parse()
            .expect("valid admin addr");

        let gw_listener = match tokio::net::TcpListener::bind(gw_addr).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!("failed to bind gateway {gw_addr}: {e}");
                return 1;
            }
        };
        let mcp_listener = match tokio::net::TcpListener::bind(mcp_addr).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!("failed to bind mcp {mcp_addr}: {e}");
                return 1;
            }
        };
        let adm_listener = match tokio::net::TcpListener::bind(adm_addr).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!("failed to bind admin {adm_addr}: {e}");
                return 1;
            }
        };

        let swarm_addr: SocketAddr = format!("127.0.0.1:{}", args.swarm_port)
            .parse()
            .expect("valid swarm addr");
        let swarm_listener = if args.no_swarm {
            None
        } else {
            match tokio::net::TcpListener::bind(swarm_addr).await {
                Ok(l) => Some(l),
                Err(e) => {
                    eprintln!("[swarm warning] failed to bind {swarm_addr}: {e} (continuing without swarm UI)");
                    None
                }
            }
        };

        println!("OmniSwarm v{} running:", VERSION);
        println!("  Swarm UI: http://{swarm_addr}/");
        println!("  Gateway : http://{gw_addr}/v1");
        println!("  MCP     : http://{mcp_addr}/mcp");
        println!("  Admin   : http://{adm_addr}/");

        if cfg.tunnel.mode != "none" {
            let mcp_tok = state.mcp_token_value();
            let tun = state
                .tunnel
                .start(&cfg.tunnel, cfg.server.port, &mcp_tok, &base_dir)
                .await;
            if tun.active {
                if let Some(ref mu) = tun.mcp_url {
                    println!("  Tunnel  : {mu}");
                }
                if let Some(ref hu) = tun.health_url {
                    println!("  Health  : {hu}");
                }
            } else if let Some(ref err) = tun.error {
                eprintln!("[tunnel warning] {err} (local endpoints still running)");
            }
        }

        let gw_app = gateway_router(Arc::clone(&state));
        let mcp_app = mcp_router(Arc::clone(&state));
        let adm_app = admin_router(Arc::clone(&state));

        let swarm_app_opt = if swarm_listener.is_some() {
            let st_gw_key = Arc::clone(&state);
            let gw_key_fn: Arc<dyn Fn() -> String + Send + Sync> = Arc::new(move || {
                let live_cfg = st_gw_key.config_snapshot();
                if let Some(first) = live_cfg.gateway.api_keys.first()
                    && !first.trim().is_empty()
                {
                    return first.trim().to_owned();
                }
                let mcp_tok = st_gw_key.mcp_token_value();
                if !mcp_tok.trim().is_empty() {
                    return mcp_tok;
                }
                std::env::var("GEMINI_OMNI_API_KEY").unwrap_or_default()
            });
            let st_adm_tok = Arc::clone(&state);
            let adm_tok_fn: Arc<dyn Fn() -> String + Send + Sync> =
                Arc::new(move || st_adm_tok.admin_token_value());

            let swarm_state = omni_swarm::SwarmState::new(omni_swarm::SwarmConfig {
                swarm_root: omni_swarm::default_swarm_root(),
                settings_path: omni_swarm::default_settings_path(),
                swarm_port: args.swarm_port,
                gateway_url: format!("http://127.0.0.1:{}", cfg.gateway.port),
                gateway_api_key: String::new(),
                gateway_api_key_fn: Some(gw_key_fn),
                admin_url: format!("http://127.0.0.1:{}", cfg.admin.port),
                admin_token: state.admin_token_value(),
                admin_token_fn: Some(adm_tok_fn),
                mcp_port: cfg.server.port,
                mcp_hub: Some(Arc::clone(&state.executor.mcp_hub)),
            });
            omni_swarm::start_automation_scheduler(Arc::clone(&swarm_state));
            Some(omni_swarm::swarm_router(swarm_state))
        } else {
            None
        };

        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(true);
        });

        // FR-4.5: Idle Tunnel Watchdog — stop active tunnel after configured idle minutes
        let st_watchdog = Arc::clone(&state);
        let mut rx_watchdog = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(15));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = rx_watchdog.changed() => break,
                    _ = ticker.tick() => {
                        let idle_mins = st_watchdog
                            .config
                            .read()
                            .map(|c| c.tunnel.tunnel_idle_timeout_minutes)
                            .unwrap_or(0);
                        if idle_mins == 0 || !st_watchdog.tunnel.is_active() {
                            continue;
                        }
                        let idle_secs = st_watchdog.tunnel.idle_seconds();
                        if idle_secs >= idle_mins.saturating_mul(60) {
                            let _ = st_watchdog.tunnel.stop(true).await;
                            let _ = st_watchdog.sse_tx.send(serde_json::json!({
                                "type": "tunnel_idle_stopped",
                                "idle_seconds": idle_secs,
                                "timeout_minutes": idle_mins,
                            }));
                        }
                    }
                }
            }
        });

        let mut rx1 = shutdown_rx.clone();
        let mut rx2 = shutdown_rx.clone();
        let mut rx3 = shutdown_rx.clone();

        tokio::join!(
            async {
                let _ = axum::serve(gw_listener, gw_app)
                    .with_graceful_shutdown(async move {
                        let _ = rx1.changed().await;
                    })
                    .await;
            },
            async {
                let _ = axum::serve(
                    mcp_listener,
                    mcp_app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                    .with_graceful_shutdown(async move {
                        let _ = rx2.changed().await;
                    })
                    .await;
            },
            async {
                let _ = axum::serve(adm_listener, adm_app)
                    .with_graceful_shutdown(async move {
                        let _ = rx3.changed().await;
                    })
                    .await;
            },
            async {
                if let (Some(listener), Some(app)) = (swarm_listener, swarm_app_opt) {
                    let _ = axum::serve(listener, app)
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.changed().await;
                        })
                        .await;
                } else {
                    let _ = shutdown_rx.changed().await;
                }
            }
        );

        let _ = state.tunnel.stop(true).await;
        state.native_engine.shutdown_all().await;
        if let Ok(g) = state.db.lock() {
            let _ = g.conn().execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        }
        0
    })
}
