use std::collections::BTreeMap;
use std::sync::RwLock;

use serde::{Deserialize, Serialize};

use crate::config::{OmniConfig, PolicyAction};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskTier {
    ReadOnly,
    Mutating,
    Destructive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeKind {
    None,
    File,
    Shell,
    App,
    Gui,
    Network,
    External,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSource {
    Builtin,
    ExternalMcp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub category: String,
    pub description: String,
    pub risk_tier: RiskTier,
    pub scope_kind: ScopeKind,
    pub path_args: Vec<String>,
    pub mutates_state: bool,
    pub source: ToolSource,
    pub external_server_id: Option<String>,
    pub read_only_hint: bool,
    #[serde(default)]
    pub destructive_hint: bool,
    #[serde(default)]
    pub idempotent_hint: bool,
    #[serde(default)]
    pub open_world_hint: bool,
    pub enabled: bool,
    #[serde(default)]
    pub input_schema: Option<serde_json::Value>,
}

impl ToolSpec {
    fn builtin(
        name: &str,
        category: &str,
        risk_tier: RiskTier,
        scope_kind: ScopeKind,
        path_args: &[&str],
        mutates_state: bool,
        description: &str,
    ) -> Self {
        Self {
            name: name.to_owned(),
            category: category.to_owned(),
            description: description.to_owned(),
            risk_tier,
            scope_kind,
            path_args: path_args.iter().map(|s| (*s).to_owned()).collect(),
            mutates_state,
            source: ToolSource::Builtin,
            external_server_id: None,
            read_only_hint: matches!(risk_tier, RiskTier::ReadOnly),
            destructive_hint: matches!(risk_tier, RiskTier::Destructive),
            idempotent_hint: matches!(risk_tier, RiskTier::ReadOnly),
            open_world_hint: matches!(scope_kind, ScopeKind::Network),
            enabled: true,
            input_schema: None,
        }
    }

    fn with_schema(mut self, schema: serde_json::Value) -> Self {
        self.input_schema = Some(schema);
        self
    }
}

#[derive(Debug, Clone, Default)]
pub struct ExternalToolInput {
    pub name: String,
    pub description: String,
    pub read_only_hint: bool,
    pub destructive_hint: Option<bool>,
    pub idempotent_hint: Option<bool>,
    pub open_world_hint: Option<bool>,
    pub input_schema: Option<serde_json::Value>,
}

pub struct ToolRegistry {
    tools: RwLock<BTreeMap<String, ToolSpec>>,
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolRegistry {
    pub fn new() -> Self {
        let mut map = BTreeMap::new();
        for spec in builtin_specs() {
            map.insert(spec.name.clone(), spec);
        }
        Self {
            tools: RwLock::new(map),
        }
    }

    pub fn get(&self, name: &str) -> Option<ToolSpec> {
        self.tools.read().ok()?.get(name).cloned()
    }

    pub fn list_all(&self) -> Vec<ToolSpec> {
        self.tools
            .read()
            .map(|g| g.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn register_external_tools(&self, server_id: &str, defs: &[ExternalToolInput]) {
        let Ok(mut guard) = self.tools.write() else {
            return;
        };
        let prefix = format!("{server_id}__");
        guard.retain(|k, _| !k.starts_with(&prefix));
        for d in defs {
            let full_name = format!("{server_id}__{}", d.name);
            let destructive = if d.read_only_hint {
                false
            } else {
                d.destructive_hint.unwrap_or(false)
            };
            let risk_tier = if d.read_only_hint {
                RiskTier::ReadOnly
            } else if destructive {
                RiskTier::Destructive
            } else {
                RiskTier::Mutating
            };
            guard.insert(
                full_name.clone(),
                ToolSpec {
                    name: full_name,
                    category: format!("External:{server_id}"),
                    description: d.description.clone(),
                    risk_tier,
                    scope_kind: ScopeKind::External,
                    path_args: Vec::new(),
                    mutates_state: !d.read_only_hint,
                    source: ToolSource::ExternalMcp,
                    external_server_id: Some(server_id.to_owned()),
                    read_only_hint: d.read_only_hint,
                    destructive_hint: destructive,
                    idempotent_hint: d.idempotent_hint.unwrap_or(d.read_only_hint),
                    open_world_hint: d.open_world_hint.unwrap_or(false),
                    enabled: true,
                    input_schema: d.input_schema.clone(),
                },
            );
        }
    }

    pub fn set_external_enabled(&self, server_id: &str, enabled: bool) {
        let Ok(mut guard) = self.tools.write() else {
            return;
        };
        for spec in guard.values_mut() {
            if spec.external_server_id.as_deref() == Some(server_id) {
                spec.enabled = enabled;
                // Preserve original read_only_hint! (Fixes REA bug in tool_registry.py:281)
            }
        }
    }

    pub fn effective_policy(&self, name: &str, cfg: &OmniConfig) -> PolicyAction {
        let Some(spec) = self.get(name) else {
            return PolicyAction::Deny; // Fail-closed for unknown tools
        };
        if !spec.enabled {
            return PolicyAction::Deny;
        }
        if let Some(explicit) = cfg.security.tool_policy.get(name) {
            return *explicit;
        }
        if spec.source == ToolSource::ExternalMcp {
            if let Some(ref sid) = spec.external_server_id
                && let Some(wp) = cfg.security.tool_policy.get(&format!("{sid}__*"))
            {
                return *wp;
            }
            return PolicyAction::Deny; // External MCP tools require explicit allow/ask override
        }
        match spec.risk_tier {
            RiskTier::ReadOnly => PolicyAction::Allow,
            RiskTier::Mutating => {
                if cfg.security.require_approval {
                    PolicyAction::Ask
                } else {
                    match cfg.security.default_policy {
                        PolicyAction::Deny => PolicyAction::Allow,
                        other => other,
                    }
                }
            }
            RiskTier::Destructive => PolicyAction::Ask,
        }
    }
}

fn builtin_specs() -> Vec<ToolSpec> {
    use RiskTier::{Destructive, Mutating, ReadOnly};
    use ScopeKind::{App, File, Gui, Network, None, Shell};

    vec![
        // System (8)
        ToolSpec::builtin(
            "get_system_info",
            "System",
            ReadOnly,
            None,
            &[],
            false,
            "Get OS, CPU, RAM, and disk metrics",
        ),
        ToolSpec::builtin(
            "list_processes",
            "System",
            ReadOnly,
            None,
            &[],
            false,
            "List running OS processes",
        ),
        ToolSpec::builtin(
            "get_battery_info",
            "System",
            ReadOnly,
            None,
            &[],
            false,
            "Get battery charge and AC status",
        ),
        ToolSpec::builtin(
            "kill_process",
            "System",
            Destructive,
            None,
            &[],
            true,
            "Terminate a running process tree",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "pid": {"type": "integer", "description": "Process ID to terminate"},
                "name": {"type": "string", "description": "Process name to terminate"}
            }
        })),
        ToolSpec::builtin(
            "open_application",
            "System",
            Mutating,
            App,
            &["target"],
            false,
            "Launch an application or file",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "target": {"type": "string", "description": "Application path, command, or file to open"}
            },
            "required": ["target"]
        })),
        ToolSpec::builtin(
            "set_volume",
            "System",
            Mutating,
            None,
            &[],
            true,
            "Adjust system audio volume",
        ),
        ToolSpec::builtin(
            "lock_screen",
            "System",
            Destructive,
            None,
            &[],
            true,
            "Lock the OS desktop session",
        ),
        ToolSpec::builtin(
            "prevent_sleep",
            "System",
            Mutating,
            None,
            &[],
            true,
            "Prevent or allow system idle sleep",
        ),
        // File (9)
        ToolSpec::builtin(
            "read_file",
            "File",
            ReadOnly,
            File,
            &["path"],
            false,
            "Read text file lines safely",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Absolute or relative file path"},
                "start_line": {"type": "integer", "description": "1-based start line"},
                "end_line": {"type": "integer", "description": "1-based inclusive end line"}
            },
            "required": ["path"]
        })),
        ToolSpec::builtin(
            "write_file",
            "File",
            Mutating,
            File,
            &["path"],
            true,
            "Atomically write file contents",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Target file path"},
                "content": {"type": "string", "description": "Text content to write"},
                "append": {"type": "boolean", "description": "Append instead of overwrite"},
                "make_parents": {"type": "boolean", "description": "Create missing parent directories"}
            },
            "required": ["path", "content"]
        })),
        ToolSpec::builtin(
            "write_template_file",
            "File",
            Mutating,
            File,
            &["path"],
            true,
            "Render strict template placeholders to file",
        ),
        ToolSpec::builtin(
            "edit_file",
            "File",
            Mutating,
            File,
            &["path"],
            true,
            "Patch file preserving line endings",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Target file path"},
                "old_text": {"type": "string", "description": "Exact existing text to replace"},
                "new_text": {"type": "string", "description": "Replacement text"}
            },
            "required": ["path", "old_text", "new_text"]
        })),
        ToolSpec::builtin(
            "list_directory",
            "File",
            ReadOnly,
            File,
            &["path"],
            false,
            "List directory entries",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Directory path (default '.')", "default": "."},
                "recursive": {"type": "boolean", "description": "Recurse up to 6 levels"},
                "limit": {"type": "integer", "description": "Max entries to return"}
            }
        })),
        ToolSpec::builtin(
            "search_files",
            "File",
            ReadOnly,
            File,
            &["root"],
            false,
            "Search files by pattern or content",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "root": {"type": "string", "description": "Root directory to search (default '.')", "default": "."},
                "query": {"type": "string", "description": "Filename or text substring to match"},
                "limit": {"type": "integer", "description": "Max hits to return"}
            },
            "required": ["query"]
        })),
        ToolSpec::builtin(
            "delete_path",
            "File",
            Destructive,
            File,
            &["path"],
            true,
            "Delete file or directory with undo snapshot",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "File or directory path to delete"}
            },
            "required": ["path"]
        })),
        ToolSpec::builtin(
            "move_path",
            "File",
            Destructive,
            File,
            &["source", "destination"],
            true,
            "Move or rename path with undo snapshot",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "source": {"type": "string", "description": "Existing source path"},
                "destination": {"type": "string", "description": "Destination path"}
            },
            "required": ["source", "destination"]
        })),
        ToolSpec::builtin(
            "read_image",
            "File",
            ReadOnly,
            File,
            &["path"],
            false,
            "Read image file for vision",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Image file path"}
            },
            "required": ["path"]
        })),
        // Shell / Jobs (5)
        ToolSpec::builtin(
            "run_command",
            "Shell",
            Mutating,
            Shell,
            &["cwd"],
            true,
            "Execute shell command with soft-timeout job handoff",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "Shell command to run"},
                "cwd": {"type": "string", "description": "Working directory path"},
                "timeout": {"type": "integer", "description": "Timeout in seconds"}
            },
            "required": ["command"]
        })),
        ToolSpec::builtin(
            "start_job",
            "Shell",
            Mutating,
            Shell,
            &["cwd"],
            true,
            "Start a background command job",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "Shell command to run in background"},
                "cwd": {"type": "string", "description": "Working directory path"}
            },
            "required": ["command"]
        })),
        ToolSpec::builtin(
            "get_job_output",
            "Shell",
            ReadOnly,
            None,
            &[],
            false,
            "Read bounded tail of a job log",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "job_id": {"type": "string", "description": "Background job ID"}
            },
            "required": ["job_id"]
        })),
        ToolSpec::builtin(
            "list_jobs",
            "Shell",
            ReadOnly,
            None,
            &[],
            false,
            "List managed background jobs",
        ),
        ToolSpec::builtin(
            "stop_job",
            "Shell",
            Mutating,
            None,
            &[],
            true,
            "Cancel a running background job tree",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "job_id": {"type": "string", "description": "Background job ID"}
            },
            "required": ["job_id"]
        })),
        // Screen / Window (8)
        ToolSpec::builtin(
            "take_screenshot",
            "Screen",
            ReadOnly,
            Gui,
            &["window_title"],
            false,
            "Capture screen, region, or window",
        ),
        ToolSpec::builtin(
            "get_screen_info",
            "Screen",
            ReadOnly,
            None,
            &[],
            false,
            "Get display geometry and DPI",
        ),
        ToolSpec::builtin(
            "list_windows",
            "Window",
            ReadOnly,
            None,
            &[],
            false,
            "List visible desktop windows",
        ),
        ToolSpec::builtin(
            "focus_window",
            "Window",
            Mutating,
            App,
            &["title_filter"],
            false,
            "Bring a window to foreground",
        ),
        ToolSpec::builtin(
            "close_window",
            "Window",
            Mutating,
            App,
            &["title_filter"],
            false,
            "Close matching window",
        ),
        ToolSpec::builtin(
            "wait_for_window",
            "Window",
            ReadOnly,
            App,
            &["title_filter"],
            false,
            "Wait for window to appear",
        ),
        ToolSpec::builtin(
            "resize_move_window",
            "Window",
            Mutating,
            App,
            &["title_filter"],
            false,
            "Move or resize matching window",
        ),
        ToolSpec::builtin(
            "set_window_state",
            "Window",
            Mutating,
            App,
            &["title_filter"],
            false,
            "Minimize, maximize, or restore window",
        ),
        ToolSpec::builtin(
            "sleep_seconds",
            "Window",
            ReadOnly,
            None,
            &[],
            false,
            "Pause execution briefly",
        ),
        // Mouse / Keyboard / Clipboard (10 — clipboard split into read vs write)
        ToolSpec::builtin(
            "mouse_move",
            "Mouse",
            Mutating,
            Gui,
            &[],
            false,
            "Move mouse cursor",
        ),
        ToolSpec::builtin(
            "mouse_click",
            "Mouse",
            Mutating,
            Gui,
            &[],
            false,
            "Click mouse button",
        ),
        ToolSpec::builtin(
            "mouse_drag",
            "Mouse",
            Mutating,
            Gui,
            &[],
            false,
            "Drag mouse between coordinates",
        ),
        ToolSpec::builtin(
            "mouse_scroll",
            "Mouse",
            Mutating,
            Gui,
            &[],
            false,
            "Scroll mouse wheel",
        ),
        ToolSpec::builtin(
            "type_text",
            "Keyboard",
            Mutating,
            Gui,
            &[],
            false,
            "Type text string",
        ),
        ToolSpec::builtin(
            "press_key",
            "Keyboard",
            Mutating,
            Gui,
            &[],
            false,
            "Press key or shortcut chord",
        ),
        ToolSpec::builtin(
            "clipboard_read",
            "Keyboard",
            ReadOnly,
            None,
            &[],
            false,
            "Read current clipboard text",
        ),
        ToolSpec::builtin(
            "clipboard_write",
            "Keyboard",
            Mutating,
            Gui,
            &[],
            true,
            "Write text to system clipboard",
        ),
        ToolSpec::builtin(
            "clipboard_history",
            "Keyboard",
            ReadOnly,
            None,
            &[],
            false,
            "Read sanitized clipboard history",
        ),
        ToolSpec::builtin(
            "clipboard_image",
            "Keyboard",
            ReadOnly,
            None,
            &[],
            false,
            "Read image from clipboard",
        ),
        // UIA (2)
        ToolSpec::builtin(
            "inspect_ui",
            "GUI / UIA",
            ReadOnly,
            Gui,
            &["window_title"],
            false,
            "Inspect native Windows UI Automation tree",
        ),
        ToolSpec::builtin(
            "click_element",
            "GUI / UIA",
            Mutating,
            Gui,
            &["window_title"],
            true,
            "Click Windows UI element by name or AutomationId",
        ),
        // Productivity (3)
        ToolSpec::builtin(
            "notify_user",
            "Productivity",
            Mutating,
            None,
            &[],
            true,
            "Send desktop or ntfy notification",
        ),
        ToolSpec::builtin(
            "memory_read",
            "Productivity",
            ReadOnly,
            File,
            &[],
            false,
            "Read persistent memory.md",
        ),
        ToolSpec::builtin(
            "memory_write",
            "Productivity",
            Mutating,
            File,
            &[],
            true,
            "Append or update persistent memory.md",
        ),
        // Browser (6)
        ToolSpec::builtin(
            "browser_open",
            "Browser",
            Mutating,
            Network,
            &[],
            false,
            "Open URL via SSRF-protected CDP browser and return active cdp_endpoint (e.g. http://127.0.0.1:9222) usable by REA web tools",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "url": {"type": "string", "description": "HTTP or HTTPS URL to open in CDP browser"}
            },
            "required": ["url"]
        })),
        ToolSpec::builtin(
            "browser_click",
            "Browser",
            Mutating,
            Network,
            &[],
            false,
            "Click selector in CDP browser",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "selector": {"type": "string", "description": "CSS selector to click"}
            },
            "required": ["selector"]
        })),
        ToolSpec::builtin(
            "browser_type",
            "Browser",
            Mutating,
            Network,
            &[],
            false,
            "Type into selector in CDP browser",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "selector": {"type": "string", "description": "CSS selector of input element"},
                "text": {"type": "string", "description": "Text to type"}
            },
            "required": ["selector", "text"]
        })),
        ToolSpec::builtin(
            "browser_read",
            "Browser",
            ReadOnly,
            Network,
            &[],
            false,
            "Read page text or DOM in CDP browser",
        ),
        ToolSpec::builtin(
            "browser_screenshot",
            "Browser",
            ReadOnly,
            Network,
            &[],
            false,
            "Capture CDP browser screenshot",
        ),
        ToolSpec::builtin(
            "browser_close",
            "Browser",
            Mutating,
            Network,
            &[],
            false,
            "Close CDP browser session",
        ),
        // Git (4)
        ToolSpec::builtin(
            "git_status",
            "Git",
            ReadOnly,
            File,
            &["repo_path"],
            false,
            "Show git repository status",
        ),
        ToolSpec::builtin(
            "git_diff",
            "Git",
            ReadOnly,
            File,
            &["repo_path", "path"],
            false,
            "Show git diff",
        ),
        ToolSpec::builtin(
            "git_branch",
            "Git",
            Mutating,
            File,
            &["repo_path"],
            true,
            "List or switch git branch",
        ),
        ToolSpec::builtin(
            "git_commit",
            "Git",
            Mutating,
            File,
            &["repo_path"],
            true,
            "Create git commit",
        ),
        // Obsidian (4 — fixed obsidian_search path_args!)
        ToolSpec::builtin(
            "obsidian_list",
            "Obsidian",
            ReadOnly,
            File,
            &["path"],
            false,
            "List notes in Obsidian vault",
        ),
        ToolSpec::builtin(
            "obsidian_search",
            "Obsidian",
            ReadOnly,
            File,
            &[],
            false,
            "Search notes in Obsidian vault",
        ),
        ToolSpec::builtin(
            "obsidian_read",
            "Obsidian",
            ReadOnly,
            File,
            &["path"],
            false,
            "Read note from Obsidian vault",
        ),
        ToolSpec::builtin(
            "obsidian_write",
            "Obsidian",
            Mutating,
            File,
            &["path"],
            true,
            "Write note to Obsidian vault",
        ),
        // Context / Skills / Dynamic Discovery (8)
        ToolSpec::builtin(
            "agent_bootstrap",
            "Context",
            ReadOnly,
            None,
            &[],
            false,
            "Load agent rules, memory summary, runtime env, and prompt catalog",
        ),
        ToolSpec::builtin(
            "prompt_list",
            "Context",
            ReadOnly,
            None,
            &[],
            false,
            "List saved reusable prompts",
        ),
        ToolSpec::builtin(
            "prompt_get",
            "Context",
            ReadOnly,
            None,
            &[],
            false,
            "Get full prompt template by id",
        ),
        ToolSpec::builtin(
            "skill_search",
            "Skills",
            ReadOnly,
            None,
            &[],
            false,
            "Search indexed AGY/Open Agent Skills via FTS5",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Skill search query"},
                "limit": {"type": "integer", "description": "Max hits"}
            },
            "required": ["query"]
        })),
        ToolSpec::builtin(
            "skill_load",
            "Skills",
            ReadOnly,
            None,
            &[],
            false,
            "Load full SKILL.md instructions on demand",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Skill name"}
            },
            "required": ["name"]
        })),
        ToolSpec::builtin(
            "skill_read_resource",
            "Skills",
            ReadOnly,
            None,
            &[],
            false,
            "Read reference/asset file inside a skill",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Skill name"},
                "rel_path": {"type": "string", "description": "Relative resource path"}
            },
            "required": ["name", "rel_path"]
        })),
        ToolSpec::builtin(
            "tool_search",
            "Skills",
            ReadOnly,
            None,
            &[],
            false,
            "Discover relevant tools dynamically",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Tool keyword query"},
                "limit": {"type": "integer", "description": "Max hits"}
            },
            "required": ["query"]
        })),
        ToolSpec::builtin(
            "ctx_query",
            "Skills",
            ReadOnly,
            None,
            &[],
            false,
            "Query compacted tool output stored in session FTS5",
        )
        .with_schema(serde_json::json!({
            "type": "object",
            "properties": {
                "ref_id": {"type": "string", "description": "Compacted context reference ID"},
                "query": {"type": "string", "description": "Search query"},
                "limit": {"type": "integer", "description": "Max hits"}
            },
            "required": ["ref_id", "query"]
        })),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unknown_tool_is_fail_closed_and_clipboard_split() {
        let reg = ToolRegistry::new();
        let cfg = OmniConfig::default();

        assert_eq!(
            reg.effective_policy("unknown_xyz", &cfg),
            PolicyAction::Deny
        );
        assert_eq!(
            reg.effective_policy("clipboard_read", &cfg),
            PolicyAction::Allow
        );
        assert_eq!(
            reg.effective_policy("clipboard_write", &cfg),
            PolicyAction::Ask
        );
        assert!(
            reg.get("obsidian_search")
                .expect("obsidian_search")
                .path_args
                .is_empty()
        );
    }

    #[test]
    fn test_external_tool_disable_preserves_read_only_hint() {
        let reg = ToolRegistry::new();
        let mut cfg = OmniConfig::default();
        reg.register_external_tools(
            "blender",
            &[ExternalToolInput {
                name: "get_scene".to_owned(),
                description: "Read scene".to_owned(),
                read_only_hint: true,
                input_schema: None,
                ..Default::default()
            }],
        );
        assert_eq!(
            reg.effective_policy("blender__get_scene", &cfg),
            PolicyAction::Deny
        );
        cfg.security
            .tool_policy
            .insert("blender__get_scene".to_owned(), PolicyAction::Allow);
        assert_eq!(
            reg.effective_policy("blender__get_scene", &cfg),
            PolicyAction::Allow
        );

        reg.set_external_enabled("blender", false);
        let spec = reg.get("blender__get_scene").expect("external spec");
        assert!(spec.read_only_hint);
        assert_eq!(
            reg.effective_policy("blender__get_scene", &cfg),
            PolicyAction::Deny
        );
    }

    #[test]
    fn test_external_wildcard_policy_and_disable() {
        let reg = ToolRegistry::new();
        let mut cfg = OmniConfig::default();
        reg.register_external_tools(
            "rea",
            &[ExternalToolInput {
                name: "analyze_binary".to_owned(),
                description: "Analyze binary".to_owned(),
                read_only_hint: true,
                input_schema: Some(serde_json::json!({"type": "object"})),
                ..Default::default()
            }],
        );
        reg.register_external_tools(
            "other",
            &[ExternalToolInput {
                name: "ping".to_owned(),
                description: "Ping".to_owned(),
                read_only_hint: true,
                input_schema: None,
                ..Default::default()
            }],
        );

        assert_eq!(reg.effective_policy("rea__analyze_binary", &cfg), PolicyAction::Deny);
        cfg.security.tool_policy.insert("rea__*".to_owned(), PolicyAction::Allow);
        assert_eq!(reg.effective_policy("rea__analyze_binary", &cfg), PolicyAction::Allow);
        assert_eq!(reg.effective_policy("other__ping", &cfg), PolicyAction::Deny);

        reg.set_external_enabled("rea", false);
        assert_eq!(reg.effective_policy("rea__analyze_binary", &cfg), PolicyAction::Deny);
    }

    #[test]
    fn test_require_approval_false_allows_mutating_keeps_destructive_ask_and_has_schemas() {
        let reg = ToolRegistry::new();
        let mut cfg = OmniConfig::default();
        cfg.security.require_approval = false;

        assert_eq!(reg.effective_policy("list_directory", &cfg), PolicyAction::Allow);
        assert_eq!(reg.effective_policy("write_file", &cfg), PolicyAction::Allow);
        assert_eq!(reg.effective_policy("run_command", &cfg), PolicyAction::Allow);
        assert_eq!(reg.effective_policy("delete_path", &cfg), PolicyAction::Ask);
        assert_eq!(reg.effective_policy("kill_process", &cfg), PolicyAction::Ask);

        let ls = reg.get("list_directory").expect("list_directory");
        let schema = ls.input_schema.expect("input_schema");
        assert!(schema.pointer("/properties/path").is_some());
    }
}
