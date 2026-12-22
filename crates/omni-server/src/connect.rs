use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use omni_core::config::OmniConfig;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_gemini::AccountCatalog;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

pub const REDACTED_SECRET: &str = "***REDACTED***";
pub const OMNI_TOML_BEGIN: &str = "# >>> gemini-omni begin >>>";
pub const OMNI_TOML_END: &str = "# <<< gemini-omni end <<<";

const MAX_CONFIG_WRITE_BYTES: usize = 2 * 1024 * 1024;

const CLAUDE_MANAGED_ENV_KEYS: [&str; 6] = [
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ConnectTarget {
    Hermes,
    Codex,
    Claude,
    Opencode,
    Cursor,
}

impl ConnectTarget {
    pub fn parse_str(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "hermes" | "hermes-agent" => Ok(Self::Hermes),
            "claude" | "claude-code" | "claudecode" => Ok(Self::Claude),
            "opencode" | "open-code" => Ok(Self::Opencode),
            "codex" | "openai-codex" => Ok(Self::Codex),
            "cursor" | "cline" | "roo" | "roo-code" => Ok(Self::Cursor),
            other => Err(format!(
                "unsupported connect target '{other}' (expected: hermes, codex, claude, opencode, cursor, or all)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hermes => "hermes",
            Self::Claude => "claude",
            Self::Opencode => "opencode",
            Self::Codex => "codex",
            Self::Cursor => "cursor",
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Self::Hermes => "Hermes Agent",
            Self::Claude => "Claude Code",
            Self::Opencode => "OpenCode",
            Self::Codex => "OpenAI Codex CLI",
            Self::Cursor => "Cursor / Cline / Roo Code",
        }
    }

    pub fn all() -> [Self; 5] {
        [
            Self::Hermes,
            Self::Codex,
            Self::Claude,
            Self::Opencode,
            Self::Cursor,
        ]
    }

    pub fn default_config_path(self, home: &Path) -> PathBuf {
        match self {
            Self::Hermes => home.join(".hermes").join("config.yaml"),
            Self::Claude => home.join(".claude").join("settings.json"),
            Self::Opencode => home.join(".config").join("opencode").join("opencode.json"),
            Self::Codex => home.join(".codex").join("config.toml"),
            Self::Cursor => home.join(".cursor").join("mcp.json"),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectContext {
    pub gateway_url: String,
    pub gateway_v1_url: String,
    pub mcp_url: String,
    pub gateway_api_key: String,
    pub mcp_token: String,
    pub default_model: String,
    pub fast_model: String,
    pub secrets_redacted: bool,
    pub available_models: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectorSnippet {
    pub target: String,
    pub display_name: String,
    pub format: String,
    pub config_path: String,
    pub snippet: String,
    pub env_commands: Vec<String>,
    pub supports_write: bool,
    pub secrets_redacted: bool,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WriteResult {
    pub target: String,
    pub path: String,
    pub action: String,
    pub bytes_written: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backup_path: Option<String>,
}

fn normalize_client_host(host: &str) -> String {
    let trimmed = host.trim();
    if trimmed.is_empty() || trimmed == "0.0.0.0" || trimmed == "::" || trimmed == "[::]" {
        "127.0.0.1".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub fn select_fast_model(catalog: Option<&AccountCatalog>, fallback: &str) -> String {
    if let Some(cat) = catalog {
        let unlocked: Vec<&str> = cat
            .available_models
            .iter()
            .filter(|m| !m.locked)
            .map(|m| m.id.as_str())
            .collect();
        for preferred in [
            "gemini-3.6-flash",
            "gemini-3.5-flash",
            "gemini-2.5-flash",
            "gemini-4-neon",
            "gemini-auto",
        ] {
            if let Some(hit) = unlocked
                .iter()
                .find(|id| id.eq_ignore_ascii_case(preferred))
            {
                return (*hit).to_owned();
            }
        }
        if let Some(hit) = unlocked.iter().find(|id| {
            let lower = id.to_ascii_lowercase();
            lower.contains("flash") || lower.contains("lite") || lower.contains("neon")
        }) {
            return (*hit).to_owned();
        }
        if let Some(first) = unlocked.first() {
            return (*first).to_owned();
        }
    }
    fallback.to_owned()
}

pub fn select_reasoning_model(catalog: Option<&AccountCatalog>, fallback: &str) -> String {
    if let Some(cat) = catalog {
        let unlocked: Vec<&str> = cat
            .available_models
            .iter()
            .filter(|m| !m.locked)
            .map(|m| m.id.as_str())
            .collect();
        for preferred in [
            "gemini-4-carbon",
            "gemini-4-hydrogen",
            "gemini-4-argon",
            "gemini-3.1-pro",
            "gemini-3-pro",
            "gemini-2.5-pro",
            "gemini-4-neon",
            "gemini-auto",
        ] {
            if let Some(hit) = unlocked
                .iter()
                .find(|id| id.eq_ignore_ascii_case(preferred))
            {
                return (*hit).to_owned();
            }
        }
        if let Some(hit) = unlocked.iter().find(|id| {
            let lower = id.to_ascii_lowercase();
            lower.contains("pro") || lower.contains("think") || lower.contains("hydrogen")
        }) {
            return (*hit).to_owned();
        }
        if let Some(first) = unlocked.first() {
            return (*first).to_owned();
        }
    }
    fallback.to_owned()
}

pub fn build_connect_context(
    cfg: &OmniConfig,
    catalog: Option<&AccountCatalog>,
    mcp_token: &str,
    tunnel_url: Option<&str>,
    show_secrets: bool,
) -> ConnectContext {
    let gw_host = normalize_client_host(&cfg.gateway.host);
    let gateway_url = format!("http://{gw_host}:{}", cfg.gateway.port);
    let gateway_v1_url = format!("{gateway_url}/v1");

    let mcp_host = normalize_client_host(&cfg.server.host);
    let mcp_url = match tunnel_url.map(str::trim).filter(|u| !u.is_empty()) {
        Some(pub_url) => format!("{}/mcp", pub_url.trim_end_matches('/')),
        None => format!("http://{mcp_host}:{}/mcp", cfg.server.port),
    };

    let configured_key = cfg
        .gateway
        .api_keys
        .iter()
        .find(|k| !k.trim().is_empty())
        .map(|k| k.trim().to_owned());

    let display_mcp_token = if show_secrets {
        mcp_token.trim().to_owned()
    } else {
        REDACTED_SECRET.to_owned()
    };

    let gateway_api_key = match configured_key {
        Some(real_key) => {
            if show_secrets {
                real_key
            } else {
                REDACTED_SECRET.to_owned()
            }
        }
        None => {
            if cfg.gateway.allow_unauthenticated_localhost {
                "omni-local".to_owned()
            } else {
                display_mcp_token.clone()
            }
        }
    };

    let default_model = catalog
        .filter(|c| !c.available_models.is_empty())
        .map(|c| c.best_default_model(&cfg.gateway.default_model))
        .unwrap_or_else(|| cfg.gateway.default_model.clone());

    let fast_model = select_fast_model(catalog, &default_model);

    let mut available_models: Vec<String> = catalog
        .map(|c| {
            c.available_models
                .iter()
                .filter(|m| !m.locked)
                .map(|m| m.id.clone())
                .collect()
        })
        .unwrap_or_default();
    if available_models.is_empty() {
        available_models.push(default_model.clone());
    }

    ConnectContext {
        gateway_url,
        gateway_v1_url,
        mcp_url,
        gateway_api_key,
        mcp_token: display_mcp_token,
        default_model,
        fast_model,
        secrets_redacted: !show_secrets,
        available_models,
    }
}

fn claude_env_object(ctx: &ConnectContext) -> Map<String, Value> {
    let mut env = Map::new();
    env.insert("ANTHROPIC_BASE_URL".to_owned(), json!(ctx.gateway_url));
    env.insert(
        "ANTHROPIC_AUTH_TOKEN".to_owned(),
        json!(ctx.gateway_api_key),
    );
    env.insert("ANTHROPIC_API_KEY".to_owned(), json!(ctx.gateway_api_key));
    env.insert("ANTHROPIC_MODEL".to_owned(), json!(ctx.default_model));
    env.insert(
        "ANTHROPIC_SMALL_FAST_MODEL".to_owned(),
        json!(ctx.fast_model),
    );
    env.insert(
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".to_owned(),
        json!("1"),
    );
    env
}

fn opencode_provider_value(ctx: &ConnectContext) -> Value {
    let mut models = Map::new();
    for model_id in &ctx.available_models {
        models.insert(model_id.clone(), json!({ "name": model_id }));
    }
    json!({
        "npm": "@ai-sdk/openai-compatible",
        "name": "Gemini Omni",
        "options": {
            "baseURL": ctx.gateway_v1_url,
            "apiKey": ctx.gateway_api_key,
        },
        "models": models,
    })
}

fn opencode_mcp_value(ctx: &ConnectContext) -> Value {
    json!({
        "type": "remote",
        "url": ctx.mcp_url,
        "headers": {
            "Authorization": format!("Bearer {}", ctx.mcp_token),
        },
        "enabled": true,
    })
}

fn cursor_mcp_value(ctx: &ConnectContext) -> Value {
    json!({
        "url": ctx.mcp_url,
        "headers": {
            "Authorization": format!("Bearer {}", ctx.mcp_token),
        },
    })
}

fn render_codex_toml_block(ctx: &ConnectContext) -> String {
    format!(
        "{OMNI_TOML_BEGIN}\n\
model = \"{model}\"\n\
model_provider = \"gemini_omni\"\n\
\n\
[model_providers.gemini_omni]\n\
name = \"Gemini Omni\"\n\
base_url = \"{v1_url}\"\n\
env_key = \"GEMINI_OMNI_API_KEY\"\n\
wire_api = \"responses\"\n\
\n\
[mcp_servers.gemini_omni]\n\
url = \"{mcp_url}\"\n\
bearer_token_env_var = \"GEMINI_OMNI_MCP_TOKEN\"\n\
{OMNI_TOML_END}",
        model = ctx.default_model,
        v1_url = ctx.gateway_v1_url,
        mcp_url = ctx.mcp_url,
    )
}

pub fn render_snippet(
    target: ConnectTarget,
    ctx: &ConnectContext,
    home: Option<&Path>,
) -> ConnectorSnippet {
    let config_path = home
        .map(|h| target.default_config_path(h).display().to_string())
        .unwrap_or_else(|| match target {
            ConnectTarget::Hermes => "~/.hermes/config.yaml".to_owned(),
            ConnectTarget::Claude => "~/.claude/settings.json".to_owned(),
            ConnectTarget::Opencode => "~/.config/opencode/opencode.json".to_owned(),
            ConnectTarget::Codex => "~/.codex/config.toml".to_owned(),
            ConnectTarget::Cursor => "~/.cursor/mcp.json".to_owned(),
        });

    match target {
        ConnectTarget::Hermes => {
            let snippet = format!(
                "# Hermes Agent -> Gemini Omni Local Gateway\n\
model:\n\
  default: \"{model}\"\n\
  provider: \"custom\"\n\
  base_url: \"{v1_url}\"\n\
  api_key: \"{api_key}\"\n\
  reasoning_effort: \"high\"\n\
\n\
mcp_servers:\n\
  gemini-omni:\n\
    url: \"{mcp_url}\"\n\
    headers:\n\
      Authorization: \"Bearer {mcp_tok}\"\n",
                model = ctx.default_model,
                v1_url = ctx.gateway_v1_url,
                api_key = ctx.gateway_api_key,
                mcp_url = ctx.mcp_url,
                mcp_tok = ctx.mcp_token,
            );
            ConnectorSnippet {
                target: target.as_str().to_owned(),
                display_name: target.display_name().to_owned(),
                format: "yaml".to_owned(),
                config_path,
                snippet,
                env_commands: vec![format!(
                    "$env:OPENAI_BASE_URL=\"{}\"; $env:OPENAI_API_KEY=\"{}\"; hermes --model {}",
                    ctx.gateway_v1_url, ctx.gateway_api_key, ctx.default_model
                )],
                supports_write: false,
                secrets_redacted: ctx.secrets_redacted,
                notes: vec![
                    "Supports full Hermes toolsets (30-50+ tools) via lossless compact signatures, parallel tool_calls, developer role, reasoning_effort, and stream_options.include_usage.".to_owned(),
                ],
            }
        }
        ConnectTarget::Claude => {
            let payload = json!({ "env": Value::Object(claude_env_object(ctx)) });
            let snippet = serde_json::to_string_pretty(&payload).unwrap_or_default();
            ConnectorSnippet {
                target: target.as_str().to_owned(),
                display_name: target.display_name().to_owned(),
                format: "json".to_owned(),
                config_path,
                snippet,
                env_commands: vec![
                    format!(
                        "$env:ANTHROPIC_BASE_URL=\"{}\"; $env:ANTHROPIC_API_KEY=\"{}\"; $env:ANTHROPIC_MODEL=\"{}\"; claude",
                        ctx.gateway_url, ctx.gateway_api_key, ctx.default_model
                    ),
                    format!(
                        "ANTHROPIC_BASE_URL=\"{}\" ANTHROPIC_API_KEY=\"{}\" ANTHROPIC_MODEL=\"{}\" claude",
                        ctx.gateway_url, ctx.gateway_api_key, ctx.default_model
                    ),
                ],
                supports_write: true,
                secrets_redacted: ctx.secrets_redacted,
                notes: vec![
                    "Use `gemini-omni launch claude` for an isolated session without touching ~/.claude/settings.json.".to_owned(),
                    "Use `--write` to merge into ~/.claude/settings.json or `--remove` to cleanly revert.".to_owned(),
                ],
            }
        }
        ConnectTarget::Opencode => {
            let payload = json!({
                "provider": {
                    "gemini-omni": opencode_provider_value(ctx),
                },
                "mcp": {
                    "gemini-omni": opencode_mcp_value(ctx),
                },
            });
            let snippet = serde_json::to_string_pretty(&payload).unwrap_or_default();
            ConnectorSnippet {
                target: target.as_str().to_owned(),
                display_name: target.display_name().to_owned(),
                format: "json".to_owned(),
                config_path,
                snippet,
                env_commands: vec![format!(
                    "$env:OPENAI_BASE_URL=\"{}\"; $env:OPENAI_API_KEY=\"{}\"",
                    ctx.gateway_v1_url, ctx.gateway_api_key
                )],
                supports_write: true,
                secrets_redacted: ctx.secrets_redacted,
                notes: vec![
                    "Registers both the OpenAI-compatible Gemini Omni provider and remote MCP endpoint.".to_owned(),
                    "Prefer a short-lived TTL MCP token (`gemini-omni mcp-token --ttl 2h`) for remote sessions.".to_owned(),
                ],
            }
        }
        ConnectTarget::Codex => {
            let snippet = render_codex_toml_block(ctx);
            ConnectorSnippet {
                target: target.as_str().to_owned(),
                display_name: target.display_name().to_owned(),
                format: "toml".to_owned(),
                config_path,
                snippet,
                env_commands: vec![
                    format!(
                        "$env:GEMINI_OMNI_API_KEY=\"{}\"; $env:GEMINI_OMNI_MCP_TOKEN=\"{}\"; codex",
                        ctx.gateway_api_key, ctx.mcp_token
                    ),
                    format!(
                        "GEMINI_OMNI_API_KEY=\"{}\" GEMINI_OMNI_MCP_TOKEN=\"{}\" codex",
                        ctx.gateway_api_key, ctx.mcp_token
                    ),
                ],
                supports_write: true,
                secrets_redacted: ctx.secrets_redacted,
                notes: vec![
                    "Codex TOML stores env var names only (`GEMINI_OMNI_API_KEY`, `GEMINI_OMNI_MCP_TOKEN`) — no secrets written to config.toml.".to_owned(),
                    "Managed block markers allow safe `--write` updates and `--remove` cleanup without affecting user settings.".to_owned(),
                ],
            }
        }
        ConnectTarget::Cursor => {
            let payload = json!({
                "mcpServers": {
                    "gemini-omni": cursor_mcp_value(ctx),
                }
            });
            let snippet = serde_json::to_string_pretty(&payload).unwrap_or_default();
            ConnectorSnippet {
                target: target.as_str().to_owned(),
                display_name: target.display_name().to_owned(),
                format: "json".to_owned(),
                config_path,
                snippet,
                env_commands: vec![format!(
                    "OpenAI Base URL: {} | API Key: {} | Model: {}",
                    ctx.gateway_v1_url, ctx.gateway_api_key, ctx.default_model
                )],
                supports_write: true,
                secrets_redacted: ctx.secrets_redacted,
                notes: vec![
                    "Writes remote MCP server entry to ~/.cursor/mcp.json.".to_owned(),
                    format!(
                        "For Cursor / Cline / Roo LLM provider settings, set OpenAI Base URL to {}.",
                        ctx.gateway_v1_url
                    ),
                ],
            }
        }
    }
}

fn read_json_object_or_empty(path: &Path) -> Result<Map<String, Value>, String> {
    if !path.exists() {
        return Ok(Map::new());
    }
    let raw = fs::read_to_string(path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let trimmed = raw.trim().trim_start_matches('\u{feff}');
    if trimmed.is_empty() {
        return Ok(Map::new());
    }
    let parsed: Value = serde_json::from_str(trimmed)
        .map_err(|e| format!("refusing to overwrite invalid JSON in {}: {e}", path.display()))?;
    match parsed {
        Value::Object(map) => Ok(map),
        _ => Err(format!(
            "refusing to overwrite non-object JSON root in {}",
            path.display()
        )),
    }
}

fn create_backup_if_exists(path: &Path) -> Result<Option<String>, String> {
    if !path.exists() {
        return Ok(None);
    }
    let existing = fs::read_to_string(path)
        .map_err(|e| format!("failed to read existing file for backup: {e}"))?;
    let bak_name = format!(
        "{}.omni.bak",
        path.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("config")
    );
    let bak_path = path.with_file_name(bak_name);
    atomic_write_text(
        &bak_path,
        &existing,
        false,
        true,
        NewlineMode::Preserve,
        MAX_CONFIG_WRITE_BYTES,
    )
    .map_err(|e| format!("failed to write backup {}: {e}", bak_path.display()))?;
    Ok(Some(bak_path.display().to_string()))
}

fn strip_managed_toml_block(raw: &str) -> (String, bool) {
    let mut out_lines: Vec<&str> = Vec::new();
    let mut in_block = false;
    let mut removed = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed == OMNI_TOML_BEGIN {
            in_block = true;
            removed = true;
            continue;
        }
        if in_block {
            if trimmed == OMNI_TOML_END {
                in_block = false;
            }
            continue;
        }
        out_lines.push(line);
    }
    let joined = out_lines.join("\n").trim_end().to_owned();
    (joined, removed)
}

pub fn write_connector_config(
    target: ConnectTarget,
    ctx: &ConnectContext,
    target_path: &Path,
) -> Result<WriteResult, String> {
    let backup_path = create_backup_if_exists(target_path)?;

    let content = match target {
        ConnectTarget::Claude => {
            let mut root = read_json_object_or_empty(target_path)?;
            let env_val = root
                .entry("env".to_owned())
                .or_insert_with(|| Value::Object(Map::new()));
            let env_map = env_val.as_object_mut().ok_or_else(|| {
                format!(
                    "refusing to overwrite non-object 'env' field in {}",
                    target_path.display()
                )
            })?;
            for (k, v) in claude_env_object(ctx) {
                env_map.insert(k, v);
            }
            format!(
                "{}\n",
                serde_json::to_string_pretty(&Value::Object(root))
                    .map_err(|e| format!("json serialize error: {e}"))?
            )
        }
        ConnectTarget::Opencode => {
            let mut root = read_json_object_or_empty(target_path)?;
            let prov_val = root
                .entry("provider".to_owned())
                .or_insert_with(|| Value::Object(Map::new()));
            let prov_map = prov_val.as_object_mut().ok_or_else(|| {
                format!(
                    "refusing to overwrite non-object 'provider' field in {}",
                    target_path.display()
                )
            })?;
            prov_map.insert("gemini-omni".to_owned(), opencode_provider_value(ctx));

            let mcp_val = root
                .entry("mcp".to_owned())
                .or_insert_with(|| Value::Object(Map::new()));
            let mcp_map = mcp_val.as_object_mut().ok_or_else(|| {
                format!(
                    "refusing to overwrite non-object 'mcp' field in {}",
                    target_path.display()
                )
            })?;
            mcp_map.insert("gemini-omni".to_owned(), opencode_mcp_value(ctx));

            format!(
                "{}\n",
                serde_json::to_string_pretty(&Value::Object(root))
                    .map_err(|e| format!("json serialize error: {e}"))?
            )
        }
        ConnectTarget::Cursor => {
            let mut root = read_json_object_or_empty(target_path)?;
            let mcp_val = root
                .entry("mcpServers".to_owned())
                .or_insert_with(|| Value::Object(Map::new()));
            let mcp_map = mcp_val.as_object_mut().ok_or_else(|| {
                format!(
                    "refusing to overwrite non-object 'mcpServers' field in {}",
                    target_path.display()
                )
            })?;
            mcp_map.insert("gemini-omni".to_owned(), cursor_mcp_value(ctx));
            format!(
                "{}\n",
                serde_json::to_string_pretty(&Value::Object(root))
                    .map_err(|e| format!("json serialize error: {e}"))?
            )
        }
        ConnectTarget::Hermes => {
            return Err("Hermes config.yaml uses snippet copy (manual merge recommended)".to_owned());
        }
        ConnectTarget::Codex => {
            let existing = if target_path.exists() {
                fs::read_to_string(target_path)
                    .map_err(|e| format!("failed to read {}: {e}", target_path.display()))?
            } else {
                String::new()
            };
            let (cleaned, _) = strip_managed_toml_block(&existing);
            let block = render_codex_toml_block(ctx);
            if cleaned.is_empty() {
                format!("{block}\n")
            } else {
                format!("{cleaned}\n\n{block}\n")
            }
        }
    };

    let bytes_written = atomic_write_text(
        target_path,
        &content,
        false,
        true,
        NewlineMode::Preserve,
        MAX_CONFIG_WRITE_BYTES,
    )
    .map_err(|e| format!("atomic write failed for {}: {e}", target_path.display()))?;

    Ok(WriteResult {
        target: target.as_str().to_owned(),
        path: target_path.display().to_string(),
        action: "written".to_owned(),
        bytes_written,
        backup_path,
    })
}

pub fn remove_connector_config(
    target: ConnectTarget,
    target_path: &Path,
) -> Result<WriteResult, String> {
    if !target_path.exists() {
        return Ok(WriteResult {
            target: target.as_str().to_owned(),
            path: target_path.display().to_string(),
            action: "noop".to_owned(),
            bytes_written: 0,
            backup_path: None,
        });
    }

    let backup_path = create_backup_if_exists(target_path)?;
    let (content, changed) = match target {
        ConnectTarget::Claude => {
            let mut root = read_json_object_or_empty(target_path)?;
            let mut removed_any = false;
            if let Some(env_map) = root.get_mut("env").and_then(Value::as_object_mut) {
                for key in CLAUDE_MANAGED_ENV_KEYS {
                    if env_map.remove(key).is_some() {
                        removed_any = true;
                    }
                }
            }
            let text = format!(
                "{}\n",
                serde_json::to_string_pretty(&Value::Object(root))
                    .map_err(|e| format!("json serialize error: {e}"))?
            );
            (text, removed_any)
        }
        ConnectTarget::Opencode => {
            let mut root = read_json_object_or_empty(target_path)?;
            let mut removed_any = false;
            if let Some(prov_map) = root.get_mut("provider").and_then(Value::as_object_mut)
                && prov_map.remove("gemini-omni").is_some()
            {
                removed_any = true;
            }
            if let Some(mcp_map) = root.get_mut("mcp").and_then(Value::as_object_mut)
                && mcp_map.remove("gemini-omni").is_some()
            {
                removed_any = true;
            }
            let text = format!(
                "{}\n",
                serde_json::to_string_pretty(&Value::Object(root))
                    .map_err(|e| format!("json serialize error: {e}"))?
            );
            (text, removed_any)
        }
        ConnectTarget::Cursor => {
            let mut root = read_json_object_or_empty(target_path)?;
            let mut removed_any = false;
            if let Some(mcp_map) = root.get_mut("mcpServers").and_then(Value::as_object_mut)
                && mcp_map.remove("gemini-omni").is_some()
            {
                removed_any = true;
            }
            let text = format!(
                "{}\n",
                serde_json::to_string_pretty(&Value::Object(root))
                    .map_err(|e| format!("json serialize error: {e}"))?
            );
            (text, removed_any)
        }
        ConnectTarget::Hermes => {
            return Err("Hermes config.yaml removal is manual".to_owned());
        }
        ConnectTarget::Codex => {
            let existing = fs::read_to_string(target_path)
                .map_err(|e| format!("failed to read {}: {e}", target_path.display()))?;
            let (cleaned, removed_any) = strip_managed_toml_block(&existing);
            let text = if cleaned.is_empty() {
                String::new()
            } else {
                format!("{cleaned}\n")
            };
            (text, removed_any)
        }
    };

    if !changed {
        return Ok(WriteResult {
            target: target.as_str().to_owned(),
            path: target_path.display().to_string(),
            action: "noop".to_owned(),
            bytes_written: 0,
            backup_path,
        });
    }

    let bytes_written = atomic_write_text(
        target_path,
        &content,
        false,
        true,
        NewlineMode::Preserve,
        MAX_CONFIG_WRITE_BYTES,
    )
    .map_err(|e| format!("atomic write failed for {}: {e}", target_path.display()))?;

    Ok(WriteResult {
        target: target.as_str().to_owned(),
        path: target_path.display().to_string(),
        action: "removed".to_owned(),
        bytes_written,
        backup_path,
    })
}

// ---------------------------------------------------------------------------
// FR-6.2: Isolated Subagent Launcher (`gemini-omni launch <claude|agy>`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LaunchTarget {
    Claude,
    Agy,
}

impl LaunchTarget {
    pub fn parse_str(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "claude" | "claude-code" => Ok(Self::Claude),
            "agy" | "antigravity" => Ok(Self::Agy),
            other => Err(format!(
                "unsupported launch target '{other}' (expected: claude or agy)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Agy => "agy",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LaunchSpec {
    pub target: String,
    pub binary: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
}

pub fn build_launch_spec(
    target: LaunchTarget,
    cfg: &OmniConfig,
    catalog: Option<&AccountCatalog>,
    mcp_token: &str,
    tunnel_url: Option<&str>,
    extra_args: &[String],
) -> LaunchSpec {
    let ctx = build_connect_context(cfg, catalog, mcp_token, tunnel_url, true);
    let mut env = BTreeMap::new();
    env.insert(
        "GEMINI_OMNI_GATEWAY_URL".to_owned(),
        ctx.gateway_url.clone(),
    );
    env.insert("GEMINI_OMNI_MCP_URL".to_owned(), ctx.mcp_url.clone());

    let binary = match target {
        LaunchTarget::Claude => {
            env.insert("ANTHROPIC_BASE_URL".to_owned(), ctx.gateway_url);
            env.insert("ANTHROPIC_AUTH_TOKEN".to_owned(), ctx.gateway_api_key.clone());
            env.insert("ANTHROPIC_API_KEY".to_owned(), ctx.gateway_api_key);
            env.insert("ANTHROPIC_MODEL".to_owned(), ctx.default_model);
            env.insert("ANTHROPIC_SMALL_FAST_MODEL".to_owned(), ctx.fast_model);
            env.insert(
                "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".to_owned(),
                "1".to_owned(),
            );
            "claude".to_owned()
        }
        LaunchTarget::Agy => {
            env.insert("OPENAI_BASE_URL".to_owned(), ctx.gateway_v1_url);
            env.insert("OPENAI_API_KEY".to_owned(), ctx.gateway_api_key.clone());
            env.insert("ANTHROPIC_BASE_URL".to_owned(), ctx.gateway_url);
            env.insert("ANTHROPIC_API_KEY".to_owned(), ctx.gateway_api_key);
            env.insert("GEMINI_OMNI_MCP_TOKEN".to_owned(), ctx.mcp_token);
            env.insert("GEMINI_OMNI_DEFAULT_MODEL".to_owned(), ctx.default_model);
            env.insert("GEMINI_OMNI_FAST_MODEL".to_owned(), ctx.fast_model);
            "agy".to_owned()
        }
    };

    LaunchSpec {
        target: target.as_str().to_owned(),
        binary,
        args: extra_args.to_vec(),
        env,
    }
}

pub fn redact_launch_spec(spec: &LaunchSpec) -> LaunchSpec {
    let mut redacted_env = BTreeMap::new();
    for (k, v) in &spec.env {
        let is_secret = matches!(
            k.as_str(),
            "ANTHROPIC_AUTH_TOKEN"
                | "ANTHROPIC_API_KEY"
                | "OPENAI_API_KEY"
                | "GEMINI_OMNI_MCP_TOKEN"
        ) && v != "omni-local";
        redacted_env.insert(
            k.clone(),
            if is_secret {
                REDACTED_SECRET.to_owned()
            } else {
                v.clone()
            },
        );
    }
    LaunchSpec {
        target: spec.target.clone(),
        binary: spec.binary.clone(),
        args: spec.args.clone(),
        env: redacted_env,
    }
}

pub fn execute_launch(spec: &LaunchSpec) -> Result<i32, String> {
    let mut cmd = Command::new(&spec.binary);
    cmd.args(&spec.args)
        .envs(&spec.env)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    let status_res = cmd.status();
    let status = match status_res {
        Ok(s) => s,
        Err(err) if cfg!(windows) && err.kind() == std::io::ErrorKind::NotFound => {
            let mut win_cmd = Command::new("cmd.exe");
            win_cmd
                .arg("/C")
                .arg(&spec.binary)
                .args(&spec.args)
                .envs(&spec.env)
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
            win_cmd.status().map_err(|e| {
                format!(
                    "failed to launch '{}' (also tried cmd.exe /C): {e}",
                    spec.binary
                )
            })?
        }
        Err(err) => {
            return Err(format!("failed to launch '{}': {err}", spec.binary));
        }
    };

    Ok(status.code().unwrap_or(1))
}

// ---------------------------------------------------------------------------
// FR-6.3: Subagent Relay Generator (`gemini-omni relay install`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RelayTarget {
    Antigravity,
    Claude,
}

impl RelayTarget {
    pub fn parse_str(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "antigravity" | "agy" => Ok(Self::Antigravity),
            "claude" | "claude-code" => Ok(Self::Claude),
            other => Err(format!(
                "unsupported relay target '{other}' (expected: antigravity or claude)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Antigravity => "antigravity",
            Self::Claude => "claude",
        }
    }

    pub fn default_out_dir(self, home: &Path) -> PathBuf {
        match self {
            Self::Antigravity => home.join(".gemini").join("antigravity").join("skills"),
            Self::Claude => home.join(".claude").join("agents"),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RelayPreset {
    pub tier: String,
    pub primary_model: String,
    pub fast_model: String,
    pub reasoning_model: String,
    pub gateway_url: String,
    pub unlocked_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct RelayInstallResult {
    pub target: String,
    pub preset: RelayPreset,
    pub written_files: Vec<String>,
}

pub fn build_relay_preset(cfg: &OmniConfig, catalog: Option<&AccountCatalog>) -> RelayPreset {
    let gw_host = normalize_client_host(&cfg.gateway.host);
    let gateway_url = format!("http://{gw_host}:{}", cfg.gateway.port);

    let tier = catalog
        .map(|c| c.tier.clone())
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| "fallback".to_owned());

    let primary_model = catalog
        .filter(|c| !c.available_models.is_empty())
        .map(|c| c.best_default_model(&cfg.gateway.default_model))
        .unwrap_or_else(|| cfg.gateway.default_model.clone());

    let fast_model = select_fast_model(catalog, &primary_model);
    let reasoning_model = select_reasoning_model(catalog, &primary_model);
    let unlocked_count = catalog
        .map(|c| c.available_models.iter().filter(|m| !m.locked).count())
        .unwrap_or(0);

    RelayPreset {
        tier,
        primary_model,
        fast_model,
        reasoning_model,
        gateway_url,
        unlocked_count,
    }
}

pub fn render_relay_document(target: RelayTarget, preset: &RelayPreset) -> (PathBuf, String) {
    match target {
        RelayTarget::Antigravity => {
            let rel_path = PathBuf::from("omni-relay").join("SKILL.md");
            let doc = format!(
                "---\n\
name: omni-relay\n\
description: Delegate fast summaries, bulk file scans, or secondary reasoning tasks to the local Gemini Omni gateway without burning primary IDE quota.\n\
tier: {tier}\n\
primary_model: {primary}\n\
fast_model: {fast}\n\
reasoning_model: {reasoning}\n\
---\n\
\n\
# Gemini Omni Subagent Relay\n\
\n\
Generated dynamically for detected account tier **`{tier}`** ({unlocked} unlocked model(s)).\n\
\n\
## Gateway Endpoints\n\
- OpenAI-compatible: `{gw}/v1/chat/completions`\n\
- Anthropic-compatible: `{gw}/v1/messages`\n\
- Local Agent Loop: `{gw}/v1/agent/run`\n\
\n\
## Model Routing Policy\n\
- **Fast / Bulk tasks** (boilerplate, log summarization, grep triage): `{fast}`\n\
- **Default tasks** (general edits, tests): `{primary}`\n\
- **Deep reasoning** (architecture, subtle bugs): `{reasoning}`\n\
\n\
## Usage Example\n\
```bash\n\
curl -sS -X POST \"{gw}/v1/chat/completions\" \\\n\
  -H \"Content-Type: application/json\" \\\n\
  -d '{{\"model\":\"{fast}\",\"messages\":[{{\"role\":\"user\",\"content\":\"Summarize the diff.\"}}]}}'\n\
```\n",
                tier = preset.tier,
                primary = preset.primary_model,
                fast = preset.fast_model,
                reasoning = preset.reasoning_model,
                unlocked = preset.unlocked_count,
                gw = preset.gateway_url,
            );
            (rel_path, doc)
        }
        RelayTarget::Claude => {
            let rel_path = PathBuf::from("omni-relay-fast.md");
            let doc = format!(
                "---\n\
name: omni-relay-fast\n\
description: Offload high-volume reading, summarization, and parallel analysis to Gemini Omni local gateway ({tier} tier).\n\
model: haiku\n\
---\n\
\n\
You are a lightweight relay subagent backed by the local **Gemini Omni** gateway at `{gw}`.\n\
\n\
## Dynamic Tier Preset (`{tier}`)\n\
- **Fast model**: `{fast}`\n\
- **Primary model**: `{primary}`\n\
- **Reasoning model**: `{reasoning}`\n\
\n\
## Rules\n\
1. Keep responses concise, factual, and directly actionable.\n\
2. Route large context summarization or repetitive transforms to `{gw}/v1/chat/completions` using `{fast}`.\n\
3. Escalate deep architectural verification to `{reasoning}`.\n",
                tier = preset.tier,
                gw = preset.gateway_url,
                fast = preset.fast_model,
                primary = preset.primary_model,
                reasoning = preset.reasoning_model,
            );
            (rel_path, doc)
        }
    }
}

pub fn install_relay_assets(
    target: RelayTarget,
    preset: &RelayPreset,
    out_dir: &Path,
) -> Result<RelayInstallResult, String> {
    let (rel_path, content) = render_relay_document(target, preset);
    let full_path = out_dir.join(rel_path);
    atomic_write_text(
        &full_path,
        &content,
        false,
        true,
        NewlineMode::Lf,
        MAX_CONFIG_WRITE_BYTES,
    )
    .map_err(|e| format!("failed to install relay asset {}: {e}", full_path.display()))?;

    Ok(RelayInstallResult {
        target: target.as_str().to_owned(),
        preset: preset.clone(),
        written_files: vec![full_path.display().to_string()],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use omni_gemini::AccountModel;

    fn sample_model(id: &str, locked: bool) -> AccountModel {
        AccountModel {
            id: id.to_owned(),
            display_name: id.to_owned(),
            mode_label: "Test".to_owned(),
            description: "Test model".to_owned(),
            mode_id: 1,
            mode_category: "test".to_owned(),
            default_think: 0,
            supports_thinking_level: false,
            thinking_options: Vec::new(),
            bard_mode_id: None,
            mode_variant_id: None,
            locked,
            upsell: false,
            primary_web: true,
        }
    }

    fn sample_catalog(tier: &str, models: Vec<AccountModel>) -> AccountCatalog {
        AccountCatalog {
            tier: tier.to_owned(),
            authenticated: true,
            source: "live_test".to_owned(),
            synced_at: 1_797_000_000,
            query_signature: "sig".to_owned(),
            gemini_bl: None,
            available_models: models,
            locked_models: Vec::new(),
            schema_warnings: Vec::new(),
        }
    }

    #[test]
    fn test_connect_snippet_redaction_vs_show_secrets() {
        let mut cfg = OmniConfig::default();
        cfg.gateway.port = 9091;
        cfg.server.port = 9767;
        cfg.gateway.api_keys = vec!["sk-super-secret-key".to_owned()];

        let redacted_ctx = build_connect_context(
            &cfg,
            None,
            "mcp-master-secret-xyz",
            Some("https://omni.tailnet.ts.net"),
            false,
        );
        assert!(redacted_ctx.secrets_redacted);
        assert_eq!(redacted_ctx.gateway_api_key, REDACTED_SECRET);
        assert_eq!(redacted_ctx.mcp_token, REDACTED_SECRET);
        assert_eq!(redacted_ctx.mcp_url, "https://omni.tailnet.ts.net/mcp");

        let claude_redacted = render_snippet(ConnectTarget::Claude, &redacted_ctx, None);
        assert!(!claude_redacted.snippet.contains("sk-super-secret-key"));
        assert!(claude_redacted.snippet.contains(REDACTED_SECRET));

        let visible_ctx = build_connect_context(
            &cfg,
            None,
            "mcp-master-secret-xyz",
            Some("https://omni.tailnet.ts.net"),
            true,
        );
        assert!(!visible_ctx.secrets_redacted);
        let opencode_visible = render_snippet(ConnectTarget::Opencode, &visible_ctx, None);
        assert!(opencode_visible.snippet.contains("sk-super-secret-key"));
        assert!(opencode_visible.snippet.contains("mcp-master-secret-xyz"));
        assert!(opencode_visible.snippet.contains("http://127.0.0.1:9091/v1"));

        // Empty api_keys falls back to mcp_token when fail-closed, or "omni-local" when opt-in
        let mut empty_cfg = OmniConfig::default();
        empty_cfg.gateway.api_keys.clear();
        let fc_redacted = build_connect_context(&empty_cfg, None, "mcp-master-secret-xyz", None, false);
        assert_eq!(fc_redacted.gateway_api_key, REDACTED_SECRET);
        let fc_visible = build_connect_context(&empty_cfg, None, "mcp-master-secret-xyz", None, true);
        assert_eq!(fc_visible.gateway_api_key, "mcp-master-secret-xyz");
        empty_cfg.gateway.allow_unauthenticated_localhost = true;
        let optin = build_connect_context(&empty_cfg, None, "mcp-master-secret-xyz", None, true);
        assert_eq!(optin.gateway_api_key, "omni-local");
    }

    #[test]
    fn test_connect_write_and_remove_preserves_existing_user_config() {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_connect_test_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut cfg = OmniConfig::default();
        cfg.gateway.api_keys = vec!["sk-omni-write-test".to_owned()];
        let ctx = build_connect_context(&cfg, None, "mcp-tok-write-test", None, true);

        // 1. Claude JSON merge + remove preserves existing user keys
        let claude_path = dir.join("settings.json");
        fs::write(
            &claude_path,
            r#"{"theme":"dark","env":{"CUSTOM_USER_VAR":"keep-me"}}"#,
        )
        .unwrap();
        let wr = write_connector_config(ConnectTarget::Claude, &ctx, &claude_path).unwrap();
        assert_eq!(wr.action, "written");
        assert!(wr.backup_path.is_some());

        let after_write: Value =
            serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
        assert_eq!(after_write["theme"], "dark");
        assert_eq!(after_write["env"]["CUSTOM_USER_VAR"], "keep-me");
        assert_eq!(after_write["env"]["ANTHROPIC_BASE_URL"], "http://127.0.0.1:8081");

        let rm = remove_connector_config(ConnectTarget::Claude, &claude_path).unwrap();
        assert_eq!(rm.action, "removed");
        let after_remove: Value =
            serde_json::from_str(&fs::read_to_string(&claude_path).unwrap()).unwrap();
        assert_eq!(after_remove["theme"], "dark");
        assert_eq!(after_remove["env"]["CUSTOM_USER_VAR"], "keep-me");
        assert!(after_remove["env"].get("ANTHROPIC_BASE_URL").is_none());

        // 2. Codex TOML managed block write + remove preserves user TOML
        let codex_path = dir.join("config.toml");
        fs::write(&codex_path, "approval_policy = \"on-request\"\n").unwrap();
        write_connector_config(ConnectTarget::Codex, &ctx, &codex_path).unwrap();
        let codex_written = fs::read_to_string(&codex_path).unwrap();
        assert!(codex_written.contains("approval_policy = \"on-request\""));
        assert!(codex_written.contains(OMNI_TOML_BEGIN));
        assert!(codex_written.contains("[model_providers.gemini_omni]"));
        assert!(!codex_written.contains("sk-omni-write-test"));

        remove_connector_config(ConnectTarget::Codex, &codex_path).unwrap();
        let codex_removed = fs::read_to_string(&codex_path).unwrap();
        assert!(codex_removed.contains("approval_policy = \"on-request\""));
        assert!(!codex_removed.contains(OMNI_TOML_BEGIN));

        // 3. OpenCode JSON merge + remove preserves other providers & MCPs
        let oc_path = dir.join("opencode.json");
        fs::write(
            &oc_path,
            r#"{"provider":{"anthropic":{"name":"Anthropic"}},"mcp":{"other":{"url":"http://localhost:9999"}}}"#,
        )
        .unwrap();
        write_connector_config(ConnectTarget::Opencode, &ctx, &oc_path).unwrap();
        let oc_w: Value = serde_json::from_str(&fs::read_to_string(&oc_path).unwrap()).unwrap();
        assert!(oc_w["provider"].get("anthropic").is_some());
        assert!(oc_w["provider"].get("gemini-omni").is_some());
        assert!(oc_w["mcp"].get("other").is_some());
        assert!(oc_w["mcp"].get("gemini-omni").is_some());

        remove_connector_config(ConnectTarget::Opencode, &oc_path).unwrap();
        let oc_r: Value = serde_json::from_str(&fs::read_to_string(&oc_path).unwrap()).unwrap();
        assert!(oc_r["provider"].get("anthropic").is_some());
        assert!(oc_r["provider"].get("gemini-omni").is_none());
        assert!(oc_r["mcp"].get("other").is_some());
        assert!(oc_r["mcp"].get("gemini-omni").is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_launch_spec_isolation_and_redaction() {
        let mut cfg = OmniConfig::default();
        cfg.gateway.port = 8181;
        cfg.gateway.api_keys = vec!["sk-launch-secret".to_owned()];

        let claude_spec = build_launch_spec(
            LaunchTarget::Claude,
            &cfg,
            None,
            "mcp-secret-999",
            None,
            &["--print".to_owned(), "hello".to_owned()],
        );
        assert_eq!(claude_spec.binary, "claude");
        assert_eq!(
            claude_spec.env.get("ANTHROPIC_BASE_URL").map(String::as_str),
            Some("http://127.0.0.1:8181")
        );
        assert_eq!(
            claude_spec.env.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some("sk-launch-secret")
        );
        assert_eq!(claude_spec.args, vec!["--print", "hello"]);

        let redacted = redact_launch_spec(&claude_spec);
        assert_eq!(
            redacted.env.get("ANTHROPIC_API_KEY").map(String::as_str),
            Some(REDACTED_SECRET)
        );

        let agy_spec = build_launch_spec(LaunchTarget::Agy, &cfg, None, "mcp-secret-999", None, &[]);
        assert_eq!(agy_spec.binary, "agy");
        assert_eq!(
            agy_spec.env.get("OPENAI_BASE_URL").map(String::as_str),
            Some("http://127.0.0.1:8181/v1")
        );
        assert_eq!(
            agy_spec.env.get("GEMINI_OMNI_MCP_TOKEN").map(String::as_str),
            Some("mcp-secret-999")
        );
    }

    #[test]
    fn test_relay_preset_adapts_to_tier_and_installs_atomically() {
        let cfg = OmniConfig::default();

        // Free tier: only flash / auto unlocked -> reasoning stays within unlocked models
        let free_cat = sample_catalog(
            "free",
            vec![
                sample_model("gemini-3.6-flash", false),
                sample_model("gemini-auto", false),
                sample_model("gemini-4-hydrogen", true),
            ],
        );
        let free_preset = build_relay_preset(&cfg, Some(&free_cat));
        assert_eq!(free_preset.tier, "free");
        assert_eq!(free_preset.fast_model, "gemini-3.6-flash");
        assert_ne!(free_preset.reasoning_model, "gemini-4-hydrogen");
        assert_eq!(free_preset.unlocked_count, 2);

        // Pro tier: hydrogen unlocked -> selected for reasoning
        let pro_cat = sample_catalog(
            "pro",
            vec![
                sample_model("gemini-3.6-flash", false),
                sample_model("gemini-4-neon", false),
                sample_model("gemini-4-hydrogen", false),
            ],
        );
        let pro_preset = build_relay_preset(&cfg, Some(&pro_cat));
        assert_eq!(pro_preset.tier, "pro");
        assert_eq!(pro_preset.fast_model, "gemini-3.6-flash");
        assert_eq!(pro_preset.reasoning_model, "gemini-4-hydrogen");

        let mut out_dir = std::env::temp_dir();
        out_dir.push(format!(
            "omni_relay_test_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = fs::remove_dir_all(&out_dir);

        let agy_res = install_relay_assets(RelayTarget::Antigravity, &pro_preset, &out_dir).unwrap();
        assert_eq!(agy_res.written_files.len(), 1);
        let agy_md = fs::read_to_string(&agy_res.written_files[0]).unwrap();
        assert!(agy_md.contains("name: omni-relay"));
        assert!(agy_md.contains("reasoning_model: gemini-4-hydrogen"));

        let claude_res = install_relay_assets(RelayTarget::Claude, &free_preset, &out_dir).unwrap();
        assert_eq!(claude_res.written_files.len(), 1);
        let claude_md = fs::read_to_string(&claude_res.written_files[0]).unwrap();
        assert!(claude_md.contains("name: omni-relay-fast"));
        assert!(claude_md.contains("tier`)\n- **Fast model**: `gemini-3.6-flash`") || claude_md.contains("gemini-3.6-flash"));

        let _ = fs::remove_dir_all(&out_dir);
    }
}
