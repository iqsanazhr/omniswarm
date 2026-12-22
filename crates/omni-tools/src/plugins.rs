use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use omni_core::ToolRegistry;
use omni_core::config::{OmniConfig, PolicyAction};
use omni_core::file_io::{NewlineMode, atomic_write_text};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::mcp_hub::{ExternalMcpServerCfg, McpHub};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredPlugin {
    pub id: String,
    pub name: String,
    pub source: String,
    pub description: String,
    pub has_mcp: bool,
    pub mcp_config: Option<ExternalMcpServerCfg>,
    pub skills_dir: Option<String>,
    pub rules_dir: Option<String>,
    pub enabled: bool,
    pub tool_count: usize,
    pub policy: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PluginEnableResult {
    pub id: String,
    pub enabled: bool,
    pub tools_synced: usize,
    pub tool_names: Vec<String>,
    pub skills_added: bool,
    pub rules_added: bool,
    pub error: Option<String>,
}

fn find_in_path(names: &[&str]) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        for name in names {
            let cand = dir.join(name);
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

fn expand_plugin_root(raw: &str, plugin_root: &str) -> String {
    raw.replace("${PLUGIN_ROOT}", plugin_root)
        .replace("$PLUGIN_ROOT", plugin_root)
}

fn expand_server_entry(
    id: &str,
    name: &str,
    srv_val: &Value,
    plugin_root: Option<&Path>,
) -> Option<ExternalMcpServerCfg> {
    let root_str = plugin_root.map(|p| p.display().to_string());
    let expand = |s: &str| -> String {
        match root_str {
            Some(ref r) => expand_plugin_root(s, r),
            None => s.to_owned(),
        }
    };

    let url = srv_val
        .get("url")
        .and_then(Value::as_str)
        .map(expand)
        .unwrap_or_default();
    let command = srv_val
        .get("command")
        .and_then(Value::as_str)
        .map(expand)
        .unwrap_or_default();

    let transport = srv_val
        .get("type")
        .or_else(|| srv_val.get("transport"))
        .and_then(Value::as_str)
        .map(|s| {
            let low = s.to_ascii_lowercase();
            if low == "sse" || low == "streamable-http" {
                "http".to_owned()
            } else {
                low
            }
        })
        .unwrap_or_else(|| {
            if !url.is_empty() {
                "http".to_owned()
            } else {
                "stdio".to_owned()
            }
        });

    if transport == "stdio" && command.is_empty() {
        return None;
    }
    if transport != "stdio" && url.is_empty() {
        return None;
    }

    let args: Vec<String> = srv_val
        .get("args")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(expand)
                .collect()
        })
        .unwrap_or_default();

    let mut env = BTreeMap::new();
    if let Some(obj) = srv_val.get("env").and_then(Value::as_object) {
        for (k, v) in obj {
            if let Some(vs) = v.as_str() {
                env.insert(k.clone(), expand(vs));
            }
        }
    }

    let mut headers = BTreeMap::new();
    if let Some(obj) = srv_val.get("headers").and_then(Value::as_object) {
        for (k, v) in obj {
            if let Some(vs) = v.as_str() {
                headers.insert(k.clone(), expand(vs));
            }
        }
    }

    let cwd = srv_val
        .get("cwd")
        .and_then(Value::as_str)
        .map(expand)
        .or_else(|| root_str.clone());

    Some(ExternalMcpServerCfg {
        id: id.to_owned(),
        name: name.to_owned(),
        transport,
        command,
        args,
        url,
        headers,
        env,
        cwd,
        enabled: false,
    })
}

fn find_rea_package_dir() -> Option<(PathBuf, PathBuf)> {
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(nvm_sym) = std::env::var("NVM_SYMLINK") {
        candidates.push(PathBuf::from(nvm_sym).join("node_modules").join("rea-agents"));
    }
    candidates.push(PathBuf::from(r"C:\nvm4w\nodejs\node_modules\rea-agents"));
    if let Ok(appdata) = std::env::var("APPDATA") {
        candidates.push(PathBuf::from(appdata).join("npm").join("node_modules").join("rea-agents"));
    }
    if let Some(rea_cmd) = find_in_path(&["rea.cmd", "rea.CMD", "rea"])
        && let Some(parent) = rea_cmd.parent()
    {
        candidates.push(parent.join("node_modules").join("rea-agents"));
        candidates.push(parent.join("..").join("lib").join("node_modules").join("rea-agents"));
    }

    for pkg in candidates {
        let script = pkg.join("scripts").join("rea.mjs");
        if script.is_file() {
            return Some((pkg, script));
        }
    }
    None
}

fn find_node_bin() -> String {
    if let Ok(nvm_sym) = std::env::var("NVM_SYMLINK") {
        let p = PathBuf::from(nvm_sym).join("node.exe");
        if p.is_file() {
            return p.display().to_string();
        }
    }
    let nvm_default = PathBuf::from(r"C:\nvm4w\nodejs\node.exe");
    if nvm_default.is_file() {
        return nvm_default.display().to_string();
    }
    if let Some(p) = find_in_path(&["node.exe", "node"]) {
        return p.display().to_string();
    }
    "node".to_owned()
}

fn find_rust_anything_bin(home: Option<&Path>) -> Option<PathBuf> {
    if let Some(h) = home {
        for name in &["rust-anything.exe", "rust-anything"] {
            let p = h.join(".cargo").join("bin").join(name);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    find_in_path(&["rust-anything.exe", "rust-anything"])
}

fn push_unique(
    out: &mut Vec<DiscoveredPlugin>,
    seen: &mut HashSet<String>,
    plugin: DiscoveredPlugin,
) {
    let key = plugin.id.to_ascii_lowercase();
    if seen.insert(key) {
        out.push(plugin);
    }
}

pub fn discover_plugins(
    home: Option<&Path>,
    configured_servers: &[ExternalMcpServerCfg],
    registry: &ToolRegistry,
    cfg: &OmniConfig,
) -> Vec<DiscoveredPlugin> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    // 1. Builtin flagship CLI plugins (REA, rust-anything, codegraph, projectmem)
    if let Some((pkg_dir, script_path)) = find_rea_package_dir() {
        let node = find_node_bin();
        push_unique(
            &mut out,
            &mut seen,
            DiscoveredPlugin {
                id: "rea".to_owned(),
                name: "REA (Reverse Engineer Anything)".to_owned(),
                source: "builtin_cli".to_owned(),
                description: "Reverse engineering MCP for native binaries, JS/Electron, .NET, and runtime inspection.".to_owned(),
                has_mcp: true,
                mcp_config: Some(ExternalMcpServerCfg {
                    id: "rea".to_owned(),
                    name: "REA".to_owned(),
                    transport: "stdio".to_owned(),
                    command: node,
                    args: vec![script_path.display().to_string(), "mcp".to_owned()],
                    url: String::new(),
                    headers: BTreeMap::new(),
                    env: BTreeMap::new(),
                    cwd: Some(pkg_dir.display().to_string()),
                    enabled: false,
                }),
                skills_dir: None,
                rules_dir: None,
                enabled: false,
                tool_count: 0,
                policy: "deny".to_owned(),
            },
        );
    }

    if let Some(ra_bin) = find_rust_anything_bin(home) {
        let skills_dir = home
            .map(|h| h.join(".claude").join("skills").join("rust-anything"))
            .filter(|p| p.is_dir())
            .map(|p| p.display().to_string());
        push_unique(
            &mut out,
            &mut seen,
            DiscoveredPlugin {
                id: "rust-anything".to_owned(),
                name: "rust-anything".to_owned(),
                source: "builtin_cli".to_owned(),
                description: "Port/migrate TS, Python, C, Go, etc. to Rust with diff, bench, shadow, and gate tools.".to_owned(),
                has_mcp: true,
                mcp_config: Some(ExternalMcpServerCfg {
                    id: "rust-anything".to_owned(),
                    name: "rust-anything".to_owned(),
                    transport: "stdio".to_owned(),
                    command: ra_bin.display().to_string(),
                    args: vec!["mcp".to_owned()],
                    url: String::new(),
                    headers: BTreeMap::new(),
                    env: BTreeMap::new(),
                    cwd: None,
                    enabled: false,
                }),
                skills_dir,
                rules_dir: None,
                enabled: false,
                tool_count: 0,
                policy: "deny".to_owned(),
            },
        );
    }

    if let Some(cg_bin) = find_in_path(&["codegraph.exe", "codegraph"]) {
        push_unique(
            &mut out,
            &mut seen,
            DiscoveredPlugin {
                id: "codegraph".to_owned(),
                name: "CodeGraph".to_owned(),
                source: "builtin_cli".to_owned(),
                description: "Codebase call-graph, structure, and blast-radius MCP server.".to_owned(),
                has_mcp: true,
                mcp_config: Some(ExternalMcpServerCfg {
                    id: "codegraph".to_owned(),
                    name: "CodeGraph".to_owned(),
                    transport: "stdio".to_owned(),
                    command: cg_bin.display().to_string(),
                    args: vec!["serve".to_owned(), "--mcp".to_owned()],
                    url: String::new(),
                    headers: BTreeMap::new(),
                    env: BTreeMap::new(),
                    cwd: None,
                    enabled: false,
                }),
                skills_dir: None,
                rules_dir: None,
                enabled: false,
                tool_count: 0,
                policy: "deny".to_owned(),
            },
        );
    }

    let pjm_bin = home
        .map(|h| h.join(".local").join("bin").join("pjm-mcp.EXE"))
        .filter(|p| p.is_file())
        .or_else(|| find_in_path(&["pjm-mcp.exe", "pjm-mcp"]));
    if let Some(pjm) = pjm_bin {
        push_unique(
            &mut out,
            &mut seen,
            DiscoveredPlugin {
                id: "projectmem".to_owned(),
                name: "ProjectMem".to_owned(),
                source: "builtin_cli".to_owned(),
                description: "Persistent project issue, attempt, fix, and decision memory MCP.".to_owned(),
                has_mcp: true,
                mcp_config: Some(ExternalMcpServerCfg {
                    id: "projectmem".to_owned(),
                    name: "ProjectMem".to_owned(),
                    transport: "stdio".to_owned(),
                    command: pjm.display().to_string(),
                    args: Vec::new(),
                    url: String::new(),
                    headers: BTreeMap::new(),
                    env: BTreeMap::new(),
                    cwd: None,
                    enabled: false,
                }),
                skills_dir: None,
                rules_dir: None,
                enabled: false,
                tool_count: 0,
                policy: "deny".to_owned(),
            },
        );
    }

    if let Some(h) = home {
        // 2. ~/.gemini/config/plugins/*
        let gem_plugins = h.join(".gemini").join("config").join("plugins");
        if let Ok(entries) = fs::read_dir(&gem_plugins) {
            let mut dirs: Vec<PathBuf> = entries
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.is_dir())
                .collect();
            dirs.sort();
            for pdir in dirs {
                let dir_name = pdir
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("plugin")
                    .to_owned();
                let pj_val: Option<Value> = fs::read_to_string(pdir.join("plugin.json"))
                    .ok()
                    .and_then(|s| serde_json::from_str(&s).ok());
                let display_name = pj_val
                    .as_ref()
                    .and_then(|v| v.get("displayName").or_else(|| v.get("name")).and_then(Value::as_str))
                    .unwrap_or(&dir_name)
                    .to_owned();
                let desc = pj_val
                    .as_ref()
                    .and_then(|v| v.get("description").and_then(Value::as_str))
                    .unwrap_or("")
                    .to_owned();
                let skills_dir = Some(pdir.join("skills"))
                    .filter(|p| p.is_dir())
                    .map(|p| p.display().to_string());
                let rules_dir = Some(pdir.join("rules"))
                    .filter(|p| p.is_dir())
                    .map(|p| p.display().to_string());

                let mcp_val: Option<Value> = fs::read_to_string(pdir.join("mcp_config.json"))
                    .ok()
                    .and_then(|s| serde_json::from_str(&s).ok());
                let servers_obj = mcp_val
                    .as_ref()
                    .and_then(|v| v.get("mcpServers").or(Some(v)))
                    .and_then(Value::as_object);

                if let Some(map) = servers_obj
                    && !map.is_empty()
                {
                    let multi = map.len() > 1;
                    for (srv_key, srv_val) in map {
                        let pid = if multi {
                            format!("{dir_name}-{srv_key}")
                        } else {
                            dir_name.clone()
                        };
                        if let Some(mcp_cfg) =
                            expand_server_entry(&pid, &display_name, srv_val, Some(&pdir))
                        {
                            push_unique(
                                &mut out,
                                &mut seen,
                                DiscoveredPlugin {
                                    id: pid,
                                    name: if multi {
                                        format!("{display_name} ({srv_key})")
                                    } else {
                                        display_name.clone()
                                    },
                                    source: "gemini_plugin".to_owned(),
                                    description: desc.clone(),
                                    has_mcp: true,
                                    mcp_config: Some(mcp_cfg),
                                    skills_dir: skills_dir.clone(),
                                    rules_dir: rules_dir.clone(),
                                    enabled: false,
                                    tool_count: 0,
                                    policy: "deny".to_owned(),
                                },
                            );
                        }
                    }
                } else {
                    push_unique(
                        &mut out,
                        &mut seen,
                        DiscoveredPlugin {
                            id: dir_name,
                            name: display_name,
                            source: "gemini_plugin".to_owned(),
                            description: desc,
                            has_mcp: false,
                            mcp_config: None,
                            skills_dir,
                            rules_dir,
                            enabled: false,
                            tool_count: 0,
                            policy: "deny".to_owned(),
                        },
                    );
                }
            }
        }

        // 3. ~/.gemini/antigravity/mcp_config.json
        let agy_mcp = h.join(".gemini").join("antigravity").join("mcp_config.json");
        if let Ok(raw) = fs::read_to_string(agy_mcp)
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
            && let Some(map) = val.get("mcpServers").and_then(Value::as_object)
        {
            for (srv_key, srv_val) in map {
                if let Some(mcp_cfg) = expand_server_entry(srv_key, srv_key, srv_val, None) {
                    push_unique(
                        &mut out,
                        &mut seen,
                        DiscoveredPlugin {
                            id: srv_key.clone(),
                            name: srv_key.clone(),
                            source: "antigravity_mcp".to_owned(),
                            description: format!("Antigravity MCP server ({})", mcp_cfg.transport),
                            has_mcp: true,
                            mcp_config: Some(mcp_cfg),
                            skills_dir: None,
                            rules_dir: None,
                            enabled: false,
                            tool_count: 0,
                            policy: "deny".to_owned(),
                        },
                    );
                }
            }
        }

        // 4. ~/.claude.json (mcpServers)
        let claude_json = h.join(".claude.json");
        if let Ok(raw) = fs::read_to_string(claude_json)
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
            && let Some(map) = val.get("mcpServers").and_then(Value::as_object)
        {
            for (srv_key, srv_val) in map {
                if let Some(mcp_cfg) = expand_server_entry(srv_key, srv_key, srv_val, None) {
                    push_unique(
                        &mut out,
                        &mut seen,
                        DiscoveredPlugin {
                            id: srv_key.clone(),
                            name: srv_key.clone(),
                            source: "claude_mcp".to_owned(),
                            description: format!("Claude MCP server ({})", mcp_cfg.transport),
                            has_mcp: true,
                            mcp_config: Some(mcp_cfg),
                            skills_dir: None,
                            rules_dir: None,
                            enabled: false,
                            tool_count: 0,
                            policy: "deny".to_owned(),
                        },
                    );
                }
            }
        }

        // 5. ~/.claude/plugins/installed_plugins.json
        let claude_installed = h
            .join(".claude")
            .join("plugins")
            .join("installed_plugins.json");
        if let Ok(raw) = fs::read_to_string(claude_installed)
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
            && let Some(map) = val.get("plugins").and_then(Value::as_object)
        {
            for (full_key, entries) in map {
                let short_id = full_key.split('@').next().unwrap_or(full_key).to_owned();
                let Some(first) = entries.as_array().and_then(|a| a.first()) else {
                    continue;
                };
                let Some(ip) = first.get("installPath").and_then(Value::as_str) else {
                    continue;
                };
                let pdir = PathBuf::from(ip);
                if !pdir.is_dir() {
                    continue;
                }
                let skills_dir = Some(pdir.join("skills"))
                    .filter(|p| p.is_dir())
                    .map(|p| p.display().to_string());
                let rules_dir = if pdir.join("rules").is_dir() {
                    Some(pdir.join("rules").display().to_string())
                } else if pdir.join("AGENTS.md").is_file() {
                    Some(pdir.display().to_string())
                } else {
                    None
                };

                let mcp_val: Option<Value> = fs::read_to_string(pdir.join(".mcp.json"))
                    .ok()
                    .and_then(|s| serde_json::from_str(&s).ok());
                let first_mcp = mcp_val
                    .as_ref()
                    .and_then(|v| v.get("mcpServers").or(Some(v)))
                    .and_then(Value::as_object)
                    .and_then(|m| m.values().next())
                    .and_then(|sv| expand_server_entry(&short_id, &short_id, sv, Some(&pdir)));

                push_unique(
                    &mut out,
                    &mut seen,
                    DiscoveredPlugin {
                        id: short_id.clone(),
                        name: short_id,
                        source: "claude_plugin".to_owned(),
                        description: format!("Claude plugin ({})", pdir.display()),
                        has_mcp: first_mcp.is_some(),
                        mcp_config: first_mcp,
                        skills_dir,
                        rules_dir,
                        enabled: false,
                        tool_count: 0,
                        policy: "deny".to_owned(),
                    },
                );
            }
        }
    }

    // Populate live state from configured MCP servers, registry, and config
    let all_tools = registry.list_all();
    for p in &mut out {
        let srv_enabled = configured_servers
            .iter()
            .any(|s| s.id == p.id && s.enabled);
        let rules_enabled = p
            .rules_dir
            .as_ref()
            .is_some_and(|rd| cfg.skills.enabled_plugin_rules.contains(rd));
        let skills_enabled = p
            .skills_dir
            .as_ref()
            .is_some_and(|sd| cfg.skills.extra_roots.contains(sd));

        p.enabled = if p.has_mcp {
            srv_enabled
        } else {
            rules_enabled || skills_enabled
        };

        p.tool_count = all_tools
            .iter()
            .filter(|t| t.external_server_id.as_deref() == Some(p.id.as_str()) && t.enabled)
            .count();

        let pol_key = format!("{}__*", p.id);
        p.policy = match cfg.security.tool_policy.get(&pol_key) {
            Some(PolicyAction::Allow) => "allow".to_owned(),
            Some(PolicyAction::Ask) => "ask".to_owned(),
            Some(PolicyAction::Deny) => "deny".to_owned(),
            None => if p.has_mcp { "deny" } else { "allow" }.to_owned(),
        };
    }

    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}

pub fn redact_plugin_for_display(plugin: &DiscoveredPlugin) -> DiscoveredPlugin {
    let mut cloned = plugin.clone();
    if let Some(ref mut mcp) = cloned.mcp_config {
        for v in mcp.env.values_mut() {
            *v = "[REDACTED]".to_owned();
        }
        for (k, v) in mcp.headers.iter_mut() {
            let kl = k.to_ascii_lowercase();
            if kl.contains("auth") || kl.contains("key") || kl.contains("token") {
                *v = "[REDACTED]".to_owned();
            }
        }
    }
    cloned
}

fn save_config_atomic(base_dir: &Path, cfg: &OmniConfig) -> Result<(), String> {
    let payload = serde_json::to_string_pretty(cfg).map_err(|e| e.to_string())?;
    atomic_write_text(
        &base_dir.join("config.json"),
        &payload,
        false,
        true,
        NewlineMode::Lf,
        cfg.server.max_write_bytes,
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn enable_plugin(
    id: &str,
    policy: PolicyAction,
    home: Option<&Path>,
    base_dir: &Path,
    cfg: &mut OmniConfig,
    mcp_hub: &McpHub,
    registry: &ToolRegistry,
) -> Result<PluginEnableResult, String> {
    let servers_now = mcp_hub.load_servers();
    let discovered = discover_plugins(home, &servers_now, registry, cfg);
    let plugin = discovered
        .into_iter()
        .find(|p| p.id.eq_ignore_ascii_case(id))
        .ok_or_else(|| format!("Plugin '{id}' not found."))?;

    let mut skills_added = false;
    if let Some(ref sd) = plugin.skills_dir
        && !cfg.skills.extra_roots.contains(sd)
    {
        cfg.skills.extra_roots.push(sd.clone());
        skills_added = true;
    }

    let mut rules_added = false;
    if let Some(ref rd) = plugin.rules_dir
        && !cfg.skills.enabled_plugin_rules.contains(rd)
    {
        cfg.skills.enabled_plugin_rules.push(rd.clone());
        rules_added = true;
    }

    let mut tools_synced = 0usize;
    let mut sync_err = None;
    if let Some(mut mcp_cfg) = plugin.mcp_config {
        mcp_cfg.enabled = true;
        let mut servers = servers_now;
        servers.retain(|s| s.id != mcp_cfg.id);
        servers.push(mcp_cfg.clone());
        mcp_hub.save_servers(&servers, cfg)?;
        cfg.security
            .tool_policy
            .insert(format!("{}__*", mcp_cfg.id), policy);
        save_config_atomic(base_dir, cfg)?;

        match mcp_hub.sync_server(&mcp_cfg, registry).await {
            Ok(cnt) => tools_synced = cnt,
            Err(e) => sync_err = Some(e),
        }
    } else {
        save_config_atomic(base_dir, cfg)?;
    }

    let tool_names: Vec<String> = registry
        .list_all()
        .into_iter()
        .filter(|t| t.external_server_id.as_deref() == Some(plugin.id.as_str()) && t.enabled)
        .map(|t| t.name)
        .collect();

    Ok(PluginEnableResult {
        id: plugin.id,
        enabled: true,
        tools_synced,
        tool_names,
        skills_added,
        rules_added,
        error: sync_err,
    })
}

pub async fn disable_plugin(
    id: &str,
    home: Option<&Path>,
    base_dir: &Path,
    cfg: &mut OmniConfig,
    mcp_hub: &McpHub,
    registry: &ToolRegistry,
) -> Result<(), String> {
    let mut servers = mcp_hub.load_servers();
    let discovered = discover_plugins(home, &servers, registry, cfg);
    let plugin = discovered
        .into_iter()
        .find(|p| p.id.eq_ignore_ascii_case(id));
    let target_id = plugin.as_ref().map(|p| p.id.as_str()).unwrap_or(id);

    let mut changed_servers = false;
    for s in &mut servers {
        if s.id == target_id && s.enabled {
            s.enabled = false;
            changed_servers = true;
        }
    }
    if changed_servers {
        mcp_hub.save_servers(&servers, cfg)?;
    }
    mcp_hub.close_server(target_id).await;
    registry.set_external_enabled(target_id, false);
    cfg.security.tool_policy.remove(&format!("{target_id}__*"));

    if let Some(ref p) = plugin
        && let Some(ref rd) = p.rules_dir
    {
        cfg.skills.enabled_plugin_rules.retain(|r| r != rd);
    }
    save_config_atomic(base_dir, cfg)?;
    Ok(())
}

pub fn ensure_enabled_servers_allowed(
    base_dir: &Path,
    cfg: &mut OmniConfig,
    servers: &[ExternalMcpServerCfg],
) -> bool {
    let mut changed = false;
    for s in servers.iter().filter(|s| s.enabled) {
        let key = format!("{}__*", s.id);
        if let std::collections::btree_map::Entry::Vacant(e) =
            cfg.security.tool_policy.entry(key)
        {
            e.insert(PolicyAction::Allow);
            changed = true;
        }
    }
    if changed {
        let _ = save_config_atomic(base_dir, cfg);
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_plugin_root_expansion_and_redaction() {
        let fake_home = std::env::temp_dir().join(format!("omni_plug_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&fake_home);
        let pdir = fake_home
            .join(".gemini")
            .join("config")
            .join("plugins")
            .join("demo-plug");
        fs::create_dir_all(pdir.join("rules")).unwrap();
        fs::create_dir_all(pdir.join("skills")).unwrap();
        fs::write(
            pdir.join("plugin.json"),
            r#"{"name":"demo-plug","displayName":"Demo Plugin","description":"Test"}"#,
        )
        .unwrap();
        fs::write(
            pdir.join("mcp_config.json"),
            r#"{"mcpServers":{"srv":{"command":"node","args":["${PLUGIN_ROOT}/dist/mcp.js"],"env":{"API_KEY":"secret123"}}}}"#,
        )
        .unwrap();

        let rules_only = fake_home
            .join(".gemini")
            .join("config")
            .join("plugins")
            .join("rules-only");
        fs::create_dir_all(rules_only.join("rules")).unwrap();
        fs::write(
            rules_only.join("plugin.json"),
            r#"{"name":"rules-only","description":"Rules only"}"#,
        )
        .unwrap();

        let reg = ToolRegistry::new();
        let cfg = OmniConfig::default();
        let found = discover_plugins(Some(&fake_home), &[], &reg, &cfg);

        let demo = found.iter().find(|p| p.id == "demo-plug").expect("demo-plug");
        assert!(demo.has_mcp);
        let mcp = demo.mcp_config.as_ref().unwrap();
        assert_eq!(mcp.cwd.as_deref(), Some(pdir.to_string_lossy().as_ref()));
        assert!(mcp.args[0].contains("demo-plug"));
        assert!(!mcp.args[0].contains("${PLUGIN_ROOT}"));

        let redacted = redact_plugin_for_display(demo);
        assert_eq!(
            redacted.mcp_config.unwrap().env.get("API_KEY").map(String::as_str),
            Some("[REDACTED]")
        );

        let ro = found.iter().find(|p| p.id == "rules-only").expect("rules-only");
        assert!(!ro.has_mcp);
        assert!(ro.rules_dir.is_some());

        let _ = fs::remove_dir_all(&fake_home);
    }

    #[test]
    fn test_ensure_enabled_servers_allowed_respects_existing_and_disabled() {
        let tmp = std::env::temp_dir().join(format!("omni_allow_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp);
        let mut cfg = OmniConfig::default();
        cfg.security
            .tool_policy
            .insert("other__*".to_owned(), PolicyAction::Ask);

        let servers = vec![
            ExternalMcpServerCfg {
                id: "rea".to_owned(),
                name: "REA".to_owned(),
                transport: "stdio".to_owned(),
                command: "node".to_owned(),
                args: vec![],
                url: String::new(),
                headers: BTreeMap::new(),
                env: BTreeMap::new(),
                cwd: None,
                enabled: true,
            },
            ExternalMcpServerCfg {
                id: "other".to_owned(),
                name: "Other".to_owned(),
                transport: "stdio".to_owned(),
                command: "node".to_owned(),
                args: vec![],
                url: String::new(),
                headers: BTreeMap::new(),
                env: BTreeMap::new(),
                cwd: None,
                enabled: true,
            },
            ExternalMcpServerCfg {
                id: "disabled_srv".to_owned(),
                name: "Disabled".to_owned(),
                transport: "stdio".to_owned(),
                command: "node".to_owned(),
                args: vec![],
                url: String::new(),
                headers: BTreeMap::new(),
                env: BTreeMap::new(),
                cwd: None,
                enabled: false,
            },
        ];

        assert!(ensure_enabled_servers_allowed(&tmp, &mut cfg, &servers));
        assert_eq!(
            cfg.security.tool_policy.get("rea__*"),
            Some(&PolicyAction::Allow)
        );
        assert_eq!(
            cfg.security.tool_policy.get("other__*"),
            Some(&PolicyAction::Ask)
        );
        assert!(!cfg.security.tool_policy.contains_key("disabled_srv__*"));
        assert!(!ensure_enabled_servers_allowed(&tmp, &mut cfg, &servers));

        let _ = fs::remove_dir_all(&tmp);
    }
}
