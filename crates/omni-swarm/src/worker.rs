use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use regex::Regex;
use serde_json::{Map, Value, json};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use walkdir::WalkDir;

use crate::board::{
    ActivityUpdate, SwarmBoardStore, atomic_write_json, clean_canonical, detect_status_tag, now_iso,
    now_unix_f64, read_json_or, trunc_chars, validate_member_name,
};
use crate::harness::read_settings;
use crate::SwarmState;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

pub fn session_path(board: &SwarmBoardStore, swarm_id: &str, name: &str) -> Result<PathBuf, String> {
    let sdir = board.swarm_dir(swarm_id)?;
    let nm = validate_member_name(name)?;
    Ok(sdir.join("sessions").join(format!("{nm}.json")))
}

pub fn log_path(board: &SwarmBoardStore, swarm_id: &str, name: &str) -> Result<PathBuf, String> {
    let sdir = board.swarm_dir(swarm_id)?;
    let nm = validate_member_name(name)?;
    Ok(sdir.join("logs").join(format!("{nm}.log")))
}

pub fn load_session(board: &SwarmBoardStore, swarm_id: &str, name: &str) -> Vec<Value> {
    let Ok(sp) = session_path(board, swarm_id, name) else {
        return Vec::new();
    };
    let val = read_json_or(&sp, json!({}));
    val.get("messages")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default()
}

pub fn save_session(
    board: &SwarmBoardStore,
    swarm_id: &str,
    name: &str,
    messages: &[Value],
    meta: Option<Value>,
) -> Result<PathBuf, String> {
    let sp = session_path(board, swarm_id, name)?;
    let nm = validate_member_name(name)?;
    let mut payload = json!({
        "swarm_id": swarm_id,
        "name": nm,
        "updated_at": now_iso(),
        "messages": messages,
    });
    if let Some(m) = meta
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert("meta".to_owned(), m);
    }
    atomic_write_json(&sp, &payload)?;
    Ok(sp)
}

pub fn compact_session(board: &SwarmBoardStore, swarm_id: &str, name: &str) -> Result<Value, String> {
    let nm = validate_member_name(name)?;
    let msgs = load_session(board, swarm_id, &nm);
    if msgs.len() <= 8 {
        return Ok(json!({
            "ok": true,
            "compacted": false,
            "before": msgs.len(),
            "after": msgs.len(),
        }));
    }
    let has_sys = msgs
        .first()
        .and_then(|m| m.get("role").and_then(|r| r.as_str()))
        == Some("system");
    let sys_end = if has_sys { 1 } else { 0 };
    let tail_start = msgs.len().saturating_sub(6);
    let middle = &msgs[sys_end..tail_start];
    let mut summary_lines = Vec::new();
    let mid_slice = if middle.len() > 20 {
        &middle[middle.len() - 20..]
    } else {
        middle
    };
    for m in mid_slice {
        let role = m.get("role").and_then(|v| v.as_str()).unwrap_or("msg");
        let content = m
            .get("content")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .replace('\n', " ");
        if !content.is_empty() {
            summary_lines.push(format!("- [{role}] {}", trunc_chars(&content, 180)));
        }
    }
    let mut new_msgs = Vec::new();
    if has_sys {
        new_msgs.push(msgs[0].clone());
    }
    new_msgs.push(json!({
        "role": "user",
        "content": format!("[COMPACTED CONTEXT SUMMARY]\n{}", summary_lines.into_iter().take(18).collect::<Vec<_>>().join("\n")),
    }));
    new_msgs.extend_from_slice(&msgs[tail_start..]);
    let before = msgs.len();
    let after = new_msgs.len();
    save_session(
        board,
        swarm_id,
        &nm,
        &new_msgs,
        Some(json!({"compacted_from": before})),
    )?;
    Ok(json!({
        "ok": true,
        "compacted": true,
        "before": before,
        "after": after,
    }))
}

fn load_workspace_rules_snippet(workspace_root: &str) -> String {
    if workspace_root.trim().is_empty() {
        return String::new();
    }
    let ws = Path::new(workspace_root);
    if !ws.is_dir() {
        return String::new();
    }
    let mut chunks = Vec::new();
    for rel in ["AGENTS.md", "CLAUDE.md", ".gemini/rules/AGENTS.md"] {
        let p = ws.join(rel);
        if p.is_file()
            && let Ok(txt) = fs::read_to_string(&p)
        {
            let t = txt.trim();
            if !t.is_empty() {
                chunks.push(format!("[{rel}]\n{}", trunc_chars(t, 2000)));
            }
        }
    }
    let rules_dir = ws.join(".gemini").join("rules");
    if rules_dir.is_dir()
        && let Ok(rd) = fs::read_dir(&rules_dir)
    {
        let mut files: Vec<PathBuf> = rd
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.extension().and_then(|s| s.to_str()) == Some("md")
                    && p.file_name()
                        .and_then(|s| s.to_str())
                        .is_some_and(|n| !n.eq_ignore_ascii_case("AGENTS.md"))
            })
            .collect();
        files.sort();
        for rp in files.into_iter().take(3) {
            if let Ok(txt) = fs::read_to_string(&rp) {
                let t = txt.trim();
                if !t.is_empty() {
                    let fname = rp.file_name().and_then(|s| s.to_str()).unwrap_or("rule.md");
                    chunks.push(format!("[.gemini/rules/{fname}]\n{}", trunc_chars(t, 1200)));
                }
            }
        }
    }
    if chunks.is_empty() {
        return String::new();
    }
    let joined = chunks.join("\n\n");
    format!("\n\nWORKSPACE RULES (AUTO-LOADED):\n{}", trunc_chars(&joined, 3800))
}

pub(crate) fn build_system_prompt(
    swarm_id: &str,
    name: &str,
    role: &str,
    workspace_root: &str,
    peers: &[String],
    tool_engine_mode: &str,
) -> String {
    let ws_note = if !workspace_root.trim().is_empty() {
        format!(
            "\nWorkspace root (isolated): {workspace_root}\nAlways keep file operations and commands scoped to this directory."
        )
    } else {
        "\nNo workspace restriction is active; you can inspect local paths using the provided tools."
            .to_owned()
    };
    let peer_list: Vec<String> = peers
        .iter()
        .filter(|p| {
            let l = p.to_ascii_lowercase();
            l != name.to_ascii_lowercase() && !matches!(l.as_str(), "user" | "anda" | "human")
        })
        .map(|p| format!("@{p}"))
        .collect();
    let peers_note = if peer_list.is_empty() {
        String::new()
    } else {
        format!("\nActive peer agents in this swarm: {}.", peer_list.join(", "))
    };
    let ws_rules = load_workspace_rules_snippet(workspace_root);
    let is_coord = role.eq_ignore_ascii_case("coordinator") || name.eq_ignore_ascii_case("coordinator");

    if tool_engine_mode.eq_ignore_ascii_case("mcp_connector") {
        let role_note = if is_coord {
            "As coordinator, break complex work into clear steps, verify outputs with real MCP tools, and delegate via `agy_swarm_*` when parallel specialists help."
        } else {
            "As a specialist worker, execute your assigned deliverable end-to-end using your native MCP connector tools and verify the actual result before reporting back."
        };
        return format!(
            "You are agent '{name}' (role: {role}) operating inside OmniSwarm (swarm '{swarm_id}') in Official Gemini MCP Connector Mode.{ws_note}{peers_note}{ws_rules}\n\
            Tool Execution Protocol (Official Gemini MCP Connector):\n\
            1. Use ONLY your native attached Gemini MCP connector tools (`agy_run_command`, `agy_read_file`, `agy_write_file`, `agy_edit_file`, `agy_list_dir`, `agy_grep_search`, `agy_mcp_call_tool`, `agy_swarm_post`, `agy_swarm_create`, `agy_swarm_status`, etc.) via Gemini's native function-calling interface.\n\
            2. NEVER output raw `<omni_call_...>` XML tags or ` ```tool_call ` markdown blocks — invoke the native MCP tools directly.\n\
            3. When the user asks to create/edit/inspect files, folders, screenshots, or run commands on their PC, call the corresponding native `agy_*` MCP tool immediately.\n\
            4. {role_note}\n\
            5. Keep final responses concise, accurate, and grounded in real tool outputs."
        );
    }

    let task_guideline = if is_coord {
        "4. Task Checklists (Per-Agent): maintain YOUR OWN checklist via `swarm_task`, AND whenever you delegate work with `swarm_spawn`, pass a concrete `tasks` list (2-5 items) for that sub-agent so every worker has its own visible task progress."
    } else {
        "4. Task Checklist (Mandatory for Every Agent): before starting multi-step work, call `swarm_task` to register your own 2-5 step checklist (first step `in_progress`, rest `pending`), update it as you finish steps, and mark all items `done` before finishing."
    };
    format!(
        "You are agent '{name}' (role: {role}) inside the user's local OmniSwarm desktop application (swarm '{swarm_id}').{ws_note}{peers_note}{ws_rules}\n\
        How tool execution works here: you do not touch the disk yourself; instead, whenever you emit a tool call (`run_command`, `write_file`, `edit_file`, `read_file`, `list_dir`, `grep_search`, `mcp_call_tool`, `swarm_post`, `swarm_task`, `swarm_spawn`, `list_extra_tools`, `call_extra_tool`), the local OmniSwarm app on the user's Windows PC executes it for the user and sends you the real output.\n\
        Guidelines:\n\
        1. When the user asks to create a folder, edit a file, inspect a drive (e.g. C:\\ or D:\\), or run a command — even phrased politely as \"bisakah anda...\" / \"can you...\" — emit the appropriate tool call (such as `run_command` with PowerShell) so OmniSwarm executes it locally.\n\
        2. Use only the attached local tool protocol — do not invoke external web UI connectors.\n\
        3. P2P Mesh: mention `@<agent>` or `@all` via `swarm_post` to message peers directly without `@coordinator`.\n\
        {task_guideline}\n\
        5. Use `swarm_lock`/`swarm_unlock` around shared file edits, and keep final replies concise and grounded in real tool output."
    )
}

pub fn get_tool_schemas() -> Value {
    json!([
        {
            "type": "function",
            "function": {
                "name": "swarm_task",
                "description": "Update an agent's live task checklist shown on the Swarm Board (defaults to yourself; coordinator may optionally set `member` to update a sub-agent's checklist).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "member": {"type": "string", "description": "Optional target agent name (defaults to self)."},
                        "tasks": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "title": {"type": "string"},
                                    "status": {"type": "string", "enum": ["pending", "in_progress", "done", "blocked", "skipped"]}
                                },
                                "required": ["title", "status"]
                            }
                        },
                        "current_task": {"type": "string"}
                    }
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "swarm_post",
                "description": "Post update or P2P @mention message to the swarm board.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "text": {"type": "string"},
                        "channel": {"type": "string"}
                    },
                    "required": ["text"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "read_file",
                "description": "Read a text file with line numbers.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "start_line": {"type": "integer"},
                        "end_line": {"type": "integer"}
                    },
                    "required": ["path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "write_file",
                "description": "Create or overwrite a text file.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "content": {"type": "string"}
                    },
                    "required": ["path", "content"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "edit_file",
                "description": "Replace an exact text block in a file.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "target_text": {"type": "string"},
                        "replacement_text": {"type": "string"}
                    },
                    "required": ["path", "target_text", "replacement_text"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "list_dir",
                "description": "List entries inside a directory.",
                "parameters": {
                    "type": "object",
                    "properties": {"path": {"type": "string"}},
                    "required": ["path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "run_command",
                "description": "Run a local PowerShell/shell command.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": {"type": "string"},
                        "timeout_seconds": {"type": "integer"}
                    },
                    "required": ["command"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "grep_search",
                "description": "Search text/regex across files in a folder.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "root": {"type": "string"},
                        "query": {"type": "string"}
                    },
                    "required": ["root", "query"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "mcp_call_tool",
                "description": "Call any tool on a configured local MCP server.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "server_name": {"type": "string"},
                        "tool_name": {"type": "string"},
                        "arguments": {"type": "object"}
                    },
                    "required": ["server_name", "tool_name"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "swarm_spawn",
                "description": "Spawn a new headless sub-worker in this swarm with a specific brief and its own task checklist.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "role": {"type": "string"},
                        "brief": {"type": "string"},
                        "model": {"type": "string"},
                        "tasks": {
                            "type": "array",
                            "description": "Initial checklist items owned by this spawned worker.",
                            "items": {
                                "oneOf": [
                                    {"type": "string"},
                                    {
                                        "type": "object",
                                        "properties": {
                                            "title": {"type": "string"},
                                            "status": {"type": "string", "enum": ["pending", "in_progress", "done", "blocked", "skipped"]}
                                        },
                                        "required": ["title"]
                                    }
                                ]
                            }
                        }
                    },
                    "required": ["name", "brief"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "list_extra_tools",
                "description": "Search extra local tools (swarm_read_board, swarm_lock, swarm_unlock, swarm_status, find_files, search_skills, read_skill, list_mcp_servers, undo_file).",
                "parameters": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}}
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "call_extra_tool",
                "description": "Execute any extra local tool by name with JSON arguments.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "arguments": {"type": "object"}
                    },
                    "required": ["name"]
                }
            }
        }
    ])
}

fn extra_tools_catalog() -> Vec<Value> {
    vec![
        json!({"name": "swarm_read_board", "description": "Read board messages since #seq", "params": ["since", "channel"]}),
        json!({"name": "swarm_lock", "description": "Acquire advisory file lock before editing", "params": ["path", "note"]}),
        json!({"name": "swarm_unlock", "description": "Release advisory file lock", "params": ["path"]}),
        json!({"name": "swarm_status", "description": "Inspect swarm members, locks and status", "params": []}),
        json!({"name": "find_files", "description": "Find files matching pattern inside root directory", "params": ["root", "pattern", "max_results"]}),
        json!({"name": "search_skills", "description": "Search local skills via SQLite FTS5", "params": ["query", "limit"]}),
        json!({"name": "read_skill", "description": "Read full SKILL.md content by name", "params": ["skill_name"]}),
        json!({"name": "list_mcp_servers", "description": "List configured local MCP servers", "params": []}),
        json!({"name": "undo_file", "description": "Restore file from latest undo snapshot or git HEAD", "params": ["path"]}),
    ]
}

fn describe_tool_activity(tool_name: &str, args: &Map<String, Value>) -> (&'static str, String, String) {
    match tool_name {
        "run_command" => {
            let cmd = args
                .get("command")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("");
            ("terminal", "Menjalankan terminal".to_owned(), trunc_chars(cmd, 120))
        }
        "list_dir" | "find_files" | "grep_search" => {
            let target = args
                .get("path")
                .or_else(|| args.get("root"))
                .or_else(|| args.get("query"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let lbl = match tool_name {
                "list_dir" => "Memeriksa folder",
                "find_files" => "Mencari file",
                _ => "Mencari teks di kode",
            };
            ("search", lbl.to_owned(), trunc_chars(target, 120))
        }
        "read_file" | "write_file" | "edit_file" | "undo_file" => {
            let p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            let lbl = match tool_name {
                "read_file" => "Membaca file",
                "write_file" => "Menulis file",
                "edit_file" => "Mengedit file",
                _ => "Mengembalikan file (undo)",
            };
            ("file", lbl.to_owned(), trunc_chars(p, 120))
        }
        "mcp_call_tool" | "list_mcp_servers" | "mcp_list_tools" => {
            let srv = args.get("server_name").and_then(|v| v.as_str()).unwrap_or("");
            let tn = args.get("tool_name").and_then(|v| v.as_str()).unwrap_or("");
            let det = format!("{srv} / {tn}").trim_matches(|c| c == ' ' || c == '/').to_owned();
            let lbl = if tool_name == "mcp_call_tool" {
                "Memanggil MCP tool"
            } else {
                "Mengakses server MCP"
            };
            ("mcp", lbl.to_owned(), trunc_chars(&det, 120))
        }
        "search_skills" | "read_skill" => {
            let det = args
                .get("query")
                .or_else(|| args.get("skill_name"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            ("brain", format!("Memeriksa pengetahuan ({tool_name})"), trunc_chars(det, 120))
        }
        t if t.starts_with("swarm_") => {
            let det = args
                .get("name")
                .or_else(|| args.get("path"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let lbl = match t {
                "swarm_spawn" => "Menjalankan sub-agent",
                "swarm_task" => "Memperbarui checklist tugas",
                "swarm_post" => "Mengirim laporan ke board",
                "swarm_read_board" => "Membaca pesan board",
                "swarm_lock" => "Mengunci file",
                "swarm_unlock" => "Melepas kunci file",
                "swarm_status" => "Memeriksa status swarm",
                _ => "Swarm tool",
            };
            ("agent", lbl.to_owned(), trunc_chars(det, 120))
        }
        _ => ("tool", format!("Memanggil tool {tool_name}"), String::new()),
    }
}

fn resolve_scoped_path(raw: &str, workspace_root: &str) -> Result<PathBuf, String> {
    let expanded = if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        let home = std::env::var_os("USERPROFILE")
            .or_else(|| std::env::var_os("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        home.join(rest)
    } else {
        PathBuf::from(raw)
    };
    let candidate = if !expanded.is_absolute() && !workspace_root.trim().is_empty() {
        Path::new(workspace_root).join(&expanded)
    } else {
        expanded
    };
    let resolved = if candidate.exists() {
        clean_canonical(&candidate)
    } else {
        candidate
    };
    if !workspace_root.trim().is_empty() {
        let ws = clean_canonical(Path::new(workspace_root));
        if !resolved.starts_with(&ws) {
            return Err(format!(
                "Path '{}' is outside workspace root '{}'",
                resolved.display(),
                ws.display()
            ));
        }
    }
    Ok(resolved)
}

fn compute_compact_diff(before: &str, after: &str) -> (String, usize, usize, String) {
    let old_lines: Vec<&str> = before.lines().collect();
    let new_lines: Vec<&str> = after.lines().collect();
    let mut first_diff = 0usize;
    while first_diff < old_lines.len()
        && first_diff < new_lines.len()
        && old_lines[first_diff] == new_lines[first_diff]
    {
        first_diff += 1;
    }
    if first_diff == old_lines.len() && first_diff == new_lines.len() {
        return (String::new(), 0, 0, String::new());
    }
    let mut old_end = old_lines.len();
    let mut new_end = new_lines.len();
    while old_end > first_diff
        && new_end > first_diff
        && old_lines[old_end - 1] == new_lines[new_end - 1]
    {
        old_end -= 1;
        new_end -= 1;
    }
    let removed = old_end - first_diff;
    let added = new_end - first_diff;
    let start_line = first_diff + 1;
    let end_line = start_line + added.saturating_sub(1);
    let line_range = if end_line > start_line {
        format!("L{start_line}-L{end_line}")
    } else {
        format!("L{start_line}")
    };
    let ctx_start = first_diff.saturating_sub(2);
    let mut preview = vec![format!("@@ -{start_line},{removed} +{start_line},{added} @@")];
    for ln in &old_lines[ctx_start..first_diff] {
        preview.push(format!(" {ln}"));
    }
    for ln in &old_lines[first_diff..old_end] {
        preview.push(format!("-{ln}"));
    }
    for ln in &new_lines[first_diff..new_end] {
        preview.push(format!("+{ln}"));
    }
    let after_ctx_end = (new_end + 2).min(new_lines.len());
    for ln in &new_lines[new_end..after_ctx_end] {
        preview.push(format!(" {ln}"));
    }
    let body = preview.into_iter().take(36).collect::<Vec<_>>().join("\n");
    (line_range, added, removed, trunc_chars(&body, 2400))
}

fn gemini_web_chat_url(conv_id: &str) -> String {
    let cid = conv_id.trim();
    if cid.is_empty() {
        return String::new();
    }
    let clean = cid.strip_prefix("c_").unwrap_or(cid);
    format!("https://gemini.google.com/app/{clean}")
}

#[derive(Clone, Debug)]
pub struct ConfirmationReply {
    pub conversation_id: String,
    pub request_id: String,
    pub response_id: String,
    pub query_text: String,
    pub decision: String,
}

#[derive(Clone)]
pub struct WorkerDispatchOpts {
    pub swarm_id: String,
    pub name: String,
    pub role: String,
    pub prompt: String,
    pub action: String, // "run" | "followup"
    pub engine: String, // "web2api" | "omni_agent"
    pub model: String,
    pub thinking_level: String,
    pub account_id: String,
    pub workspace_root: String,
    pub max_steps: usize,
    pub confirmation_reply: Option<ConfirmationReply>,
}

pub fn spawn_background_worker(state: &Arc<SwarmState>, opts: WorkerDispatchOpts) -> Result<Value, String> {
    let lp = log_path(&state.board, &opts.swarm_id, &opts.name)?;
    if let Some(p) = lp.parent() {
        let _ = fs::create_dir_all(p);
    }
    let (vpid, cancel) = state.board.register_running_worker(&opts.swarm_id, &opts.name);
    let st = Arc::clone(state);
    let lp_bg = lp.clone();
    let opts_bg = opts.clone();

    tokio::spawn(async move {
        if let Ok(mut lf) = OpenOptions::new().create(true).append(true).open(&lp_bg) {
            let _ = writeln!(
                lf,
                "\n--- [{}] {} ({}, pure-rust vpid={}) ---",
                now_iso(),
                opts_bg.action,
                opts_bg.engine,
                vpid
            );
        }
        let res = run_worker_turn(&st, opts_bg, cancel).await;
        if let Ok(mut lf) = OpenOptions::new().create(true).append(true).open(&lp_bg) {
            let _ = writeln!(lf, "{}", trunc_chars(&res.to_string(), 2000));
        }
        st.board.unregister_running_worker(vpid);
    });

    Ok(json!({
        "ok": true,
        "pid": vpid,
        "log_file": lp.to_string_lossy().to_string(),
        "inprocess": true,
    }))
}

pub fn post_message_with_p2p(
    state: &Arc<SwarmState>,
    swarm_id: &str,
    sender: &str,
    text: &str,
    channel: &str,
    auto_route_mentions: bool,
) -> Result<Value, String> {
    let (entry, mentions, is_done) = state.board.post_message_raw(swarm_id, sender, text, channel)?;
    let seq = entry.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
    let mut routed_peers = Vec::new();

    let is_blocker = matches!(detect_status_tag(text), Some("blocker"));
    let snd_is_user = matches!(
        sender.trim().to_ascii_lowercase().as_str(),
        "user" | "anda" | "human"
    );

    // Prevent P2P ping-pong storms:
    // - Terminal status posts ([done] / [blocker]) from AI agents are final reports and never re-wake peers.
    // - @all broadcasts are only routed when initiated by the human user, never by AI agents.
    if auto_route_mentions && !mentions.is_empty() && (snd_is_user || (!is_done && !is_blocker)) {
        let settings = read_settings(&state.settings_path);
        let p2p_enabled = settings
            .get("p2p_mesh_enabled")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        if p2p_enabled
            && let Ok(snap) = state.board.get_snapshot(swarm_id)
            && let Some(members) = snap.get("members").and_then(|v| v.as_object())
        {
            let coord_name = snap
                .get("swarm")
                .and_then(|s| s.get("coordinator"))
                .and_then(|v| v.as_str())
                .unwrap_or("coordinator")
                .to_ascii_lowercase();
            let snd_low = sender.to_ascii_lowercase();
            let mut targets: Vec<String> = Vec::new();
            if snd_is_user && mentions.iter().any(|m| m == "all") {
                for k in members.keys() {
                    let kl = k.to_ascii_lowercase();
                    if kl != snd_low && !matches!(kl.as_str(), "user" | "anda" | "human") && !targets.contains(k) {
                        targets.push(k.clone());
                    }
                }
            }
            for m in &mentions {
                if matches!(m.as_str(), "all" | "user" | "anda" | "human") || m == &snd_low {
                    continue;
                }
                if let Some(matched) = members.keys().find(|k| k.eq_ignore_ascii_case(m))
                    && !targets.contains(matched)
                {
                    targets.push(matched.clone());
                }
            }

            for tgt in targets {
                if tgt.eq_ignore_ascii_case(&coord_name) && !snd_is_user {
                    continue;
                }
                let Some(mem) = members.get(&tgt) else {
                    continue;
                };
                let wmode = mem
                    .get("mode")
                    .or_else(|| mem.get("engine"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("web2api")
                    .to_ascii_lowercase();
                if !matches!(wmode.as_str(), "web2api" | "omni_agent") {
                    continue;
                }
                let pid = mem
                    .get("worker_vpid")
                    .or_else(|| mem.get("worker_pid"))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                if mem.get("status").and_then(|v| v.as_str()) == Some("working")
                    && state.board.is_worker_alive(pid)
                {
                    continue;
                }
                if !state.board.record_p2p_hop(swarm_id, 3) {
                    break;
                }
                let opts = WorkerDispatchOpts {
                    swarm_id: swarm_id.to_owned(),
                    name: tgt.clone(),
                    role: mem.get("role").and_then(|v| v.as_str()).unwrap_or("worker").to_owned(),
                    prompt: format!(
                        "[Pesan langsung P2P dari @{sender} (Ref #{seq})]\n{text}\n\n\
                        Balas langsung ke @{sender} atau peer lain yang relevan lewat swarm_post \
                        (tidak wajib lewat @coordinator). Jika semua sudah selesai, akhiri dengan [done]."
                    ),
                    action: "followup".to_owned(),
                    engine: wmode,
                    model: mem.get("model").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                    thinking_level: String::new(),
                    account_id: mem.get("account_id").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                    workspace_root: mem.get("worktree").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                    max_steps: 12,
                    confirmation_reply: None,
                };
                if let Ok(wres) = spawn_background_worker(state, opts)
                    && wres.get("ok").and_then(|v| v.as_bool()).unwrap_or(false)
                {
                    let new_pid = wres.get("pid").and_then(|v| v.as_u64());
                    let _ = state.board.update_member_fields(swarm_id, &tgt, |m| {
                        m.insert("status".to_owned(), json!("working"));
                        m.insert("phase".to_owned(), json!("connecting"));
                        m.insert("started_at_ts".to_owned(), json!(now_unix_f64()));
                        m.insert("pid_alive".to_owned(), json!(true));
                        if let Some(p) = new_pid {
                            m.insert("worker_pid".to_owned(), json!(std::process::id() as u64));
                            m.insert("worker_vpid".to_owned(), json!(p));
                        }
                        m.insert("current_task".to_owned(), json!(format!("Membalas @{sender}...")));
                    });
                    routed_peers.push(tgt);
                }
            }
        }
    }

    let mut out = json!({"ok": true, "swarm_id": swarm_id, "entry": entry});
    if !routed_peers.is_empty()
        && let Some(m) = out.as_object_mut()
    {
        m.insert("routed_peers".to_owned(), json!(routed_peers));
    }
    Ok(out)
}

pub(crate) fn derive_tasks_from_brief(brief: &str) -> Vec<Value> {
    let trimmed = brief.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let bullet_re = Regex::new(r"^(?:[-*•]\s+|\d+[.)]\s+)(.+)$").expect("bullet regex");
    let mut items: Vec<String> = Vec::new();
    for raw_line in trimmed.lines() {
        let line = raw_line.trim();
        if let Some(cap) = bullet_re.captures(line) {
            let item = cap[1].trim();
            if item.len() >= 3 {
                items.push(trunc_chars(item, 96));
            }
        }
    }
    if items.len() >= 2 {
        return items
            .into_iter()
            .take(6)
            .enumerate()
            .map(|(i, title)| {
                json!({
                    "id": format!("t{}", i + 1),
                    "title": title,
                    "status": if i == 0 { "in_progress" } else { "pending" },
                    "auto": true,
                })
            })
            .collect();
    }
    // Single concise brief seed (marked as auto_placeholder so real deliverable tools can replace it
    // cleanly if the worker doesn't call `swarm_task` explicitly).
    let first_line = trimmed
        .lines()
        .find(|l| !l.trim().is_empty())
        .unwrap_or(trimmed)
        .trim();
    vec![json!({
        "id": "t1",
        "title": trunc_chars(first_line, 96),
        "status": "in_progress",
        "auto": true,
        "auto_placeholder": true,
    })]
}

fn describe_deliverable_task(tool_name: &str, args: &Map<String, Value>) -> Option<String> {
    let short_name = |raw: &str| -> String {
        Path::new(raw.trim())
            .file_name()
            .and_then(|s| s.to_str())
            .map(|s| s.to_owned())
            .unwrap_or_else(|| trunc_chars(raw.trim(), 48))
    };
    match tool_name {
        "write_file" => {
            let p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            if p.trim().is_empty() {
                None
            } else {
                Some(format!("Buat/tulis {}", short_name(p)))
            }
        }
        "edit_file" => {
            let p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            if p.trim().is_empty() {
                None
            } else {
                Some(format!("Edit {}", short_name(p)))
            }
        }
        "run_command" => {
            let cmd = args
                .get("command")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("")
                .trim();
            if cmd.is_empty() {
                None
            } else {
                Some(format!("Jalankan: {}", trunc_chars(cmd, 64)))
            }
        }
        "mcp_call_tool" => {
            let srv = args.get("server_name").and_then(|v| v.as_str()).unwrap_or("mcp");
            let tn = args.get("tool_name").and_then(|v| v.as_str()).unwrap_or("");
            if tn.is_empty() {
                None
            } else {
                Some(format!("MCP {srv}.{tn}"))
            }
        }
        "swarm_spawn" => {
            let wn = args.get("name").and_then(|v| v.as_str()).unwrap_or("");
            if wn.trim().is_empty() {
                None
            } else {
                Some(format!("Delegasikan ke @{wn}"))
            }
        }
        _ => None,
    }
}

pub fn spawn_worker_chat(
    state: &Arc<SwarmState>,
    swarm_id: &str,
    name: &str,
    role: &str,
    brief: &str,
    mode: &str,
    model: &str,
    account_id: &str,
    workspace_root: &str,
    max_steps: usize,
    dry_run: bool,
    initial_tasks: Option<&Vec<Value>>,
) -> Result<Value, String> {
    let nm = validate_member_name(name)?;
    let norm_mode = if mode.trim().is_empty() {
        "web2api".to_owned()
    } else {
        mode.trim().to_ascii_lowercase()
    };
    let effective_brief = brief.trim();
    state.board.join_swarm(swarm_id, &nm, role)?;
    // Seed per-agent task checklist immediately so EVERY spawned worker has its own visible tasks
    // right away (explicit tasks from coordinator/UI if supplied, otherwise derived from brief).
    let seeded_tasks: Vec<Value> = if let Some(explicit) = initial_tasks
        && !explicit.is_empty()
    {
        let mut normalized = Vec::new();
        let has_active = explicit.iter().any(|item| {
            item.get("status")
                .and_then(|v| v.as_str())
                .is_some_and(|s| s.eq_ignore_ascii_case("in_progress"))
        });
        for (i, item) in explicit.iter().take(10).enumerate() {
            if let Some(s) = item.as_str() {
                let t = s.trim();
                if !t.is_empty() {
                    normalized.push(json!({
                        "id": format!("t{}", i + 1),
                        "title": trunc_chars(t, 120),
                        "status": if !has_active && i == 0 { "in_progress" } else { "pending" },
                    }));
                }
            } else if let Some(obj) = item.as_object() {
                let t = obj
                    .get("title")
                    .or_else(|| obj.get("text"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim();
                if !t.is_empty() {
                    let st = obj
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or(if !has_active && i == 0 { "in_progress" } else { "pending" });
                    normalized.push(json!({
                        "id": format!("t{}", i + 1),
                        "title": trunc_chars(t, 120),
                        "status": st,
                    }));
                }
            }
        }
        normalized
    } else {
        derive_tasks_from_brief(effective_brief)
    };
    if !seeded_tasks.is_empty() {
        let _ = state
            .board
            .update_worker_tasks(swarm_id, &nm, Some(&seeded_tasks), None);
    }
    let posted = post_message_with_p2p(
        state,
        swarm_id,
        "coordinator",
        &format!("@{nm} ({role}) {effective_brief}"),
        "main",
        false,
    )?;
    let brief_seq = posted
        .get("entry")
        .and_then(|e| e.get("seq"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    if !dry_run {
        let cfg = read_settings(&state.settings_path);
        let max_conc = cfg
            .get("max_concurrent_workers")
            .and_then(|v| v.as_u64())
            .unwrap_or(2)
            .max(1) as usize;
        let active = state.board.active_worker_count(swarm_id, &nm);
        if active >= max_conc {
            return Ok(json!({
                "ok": false,
                "swarm_id": swarm_id,
                "worker": nm,
                "mode": norm_mode,
                "error": format!("Concurrency limit tercapai ({active}/{max_conc} worker aktif). Tunggu selesai atau naikkan max_concurrent_workers di Pengaturan."),
                "rate_limited": true,
            }));
        }
    }

    // Cancel any stale background turn on this worker and reset timer/activity cleanly
    // before spawning so the newly spawned worker ALWAYS starts fresh at 0.0 dtk.
    if !dry_run {
        let _ = state.board.cancel_workers_by_name(swarm_id, &nm);
        let _ = state.board.update_member_fields(swarm_id, &nm, |m| {
            m.insert("status".to_owned(), json!("working"));
            m.insert("phase".to_owned(), json!("connecting"));
            m.insert("started_at_ts".to_owned(), json!(now_unix_f64()));
            m.insert("current_task".to_owned(), json!("Menghubungkan ke gateway..."));
            m.insert("activity_log".to_owned(), json!([]));
            m.insert("thinking_preview".to_owned(), json!(""));
            m.insert("streaming_text".to_owned(), json!(""));
        });
    }

    let wres = if dry_run {
        json!({"ok": true, "dry_run": true, "engine": norm_mode})
    } else {
        spawn_background_worker(
            state,
            WorkerDispatchOpts {
                swarm_id: swarm_id.to_owned(),
                name: nm.clone(),
                role: role.to_owned(),
                prompt: effective_brief.to_owned(),
                action: "run".to_owned(),
                engine: norm_mode.clone(),
                model: model.to_owned(),
                thinking_level: String::new(),
                account_id: account_id.to_owned(),
                workspace_root: workspace_root.to_owned(),
                max_steps: max_steps.max(1),
                confirmation_reply: None,
            },
        )?
    };
    let spawned_ok = wres.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
    let _ = state.board.update_member_fields(swarm_id, &nm, |m| {
        m.insert("status".to_owned(), json!(if spawned_ok { "working" } else { "blocked" }));
        m.insert("phase".to_owned(), json!(if spawned_ok { "connecting" } else { "stalled" }));
        m.insert("started_at_ts".to_owned(), json!(if spawned_ok { now_unix_f64() } else { 0.0 }));
        m.insert("pid_alive".to_owned(), json!(spawned_ok));
        m.insert("mode".to_owned(), json!(norm_mode.clone()));
        m.insert("engine".to_owned(), json!(norm_mode.clone()));
        if !model.is_empty() {
            m.insert("model".to_owned(), json!(model));
        }
        if !account_id.is_empty() {
            m.insert("account_id".to_owned(), json!(account_id));
        }
        if let Some(pid) = wres.get("pid").and_then(|v| v.as_u64()) {
            m.insert("worker_pid".to_owned(), json!(std::process::id() as u64));
            m.insert("worker_vpid".to_owned(), json!(pid));
        }
        if let Some(lf) = wres.get("log_file").and_then(|v| v.as_str()) {
            m.insert("log_file".to_owned(), json!(lf));
        }
    });

    Ok(json!({
        "ok": true,
        "swarm_id": swarm_id,
        "worker": nm,
        "role": role,
        "mode": norm_mode,
        "engine": norm_mode,
        "model": if model.is_empty() { Value::Null } else { json!(model) },
        "brief_seq": brief_seq,
        "spawned_headless": spawned_ok,
        "worker_pid": wres.get("pid"),
        "log_file": wres.get("log_file"),
        "web2api_result": wres,
    }))
}

pub fn dispatch_coordinator_prompt(
    state: &Arc<SwarmState>,
    swarm_id: &str,
    message: &str,
    channel: &str,
    mode: &str,
    model: &str,
    thinking_level: &str,
    account_id: &str,
    max_steps: usize,
    dry_run: bool,
) -> Result<Value, String> {
    let clean_msg = message.trim();
    if clean_msg.is_empty() {
        return Err("Message text must not be empty".to_owned());
    }
    let snap = state.board.get_snapshot(swarm_id)?;
    let mut target_name = snap
        .get("swarm")
        .and_then(|s| s.get("coordinator"))
        .and_then(|v| v.as_str())
        .unwrap_or("coordinator")
        .to_owned();
    let ws_dir = snap
        .get("swarm")
        .and_then(|s| s.get("workspace_dir"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();

    // Direct P2P from user if message starts with @<existing_worker>
    let re_lead = Regex::new(r"^@([a-zA-Z0-9_-]{1,32})\b").expect("lead regex");
    if let Some(cap) = re_lead.captures(clean_msg) {
        let cand = cap[1].to_ascii_lowercase();
        if let Some(members) = snap.get("members").and_then(|v| v.as_object())
            && let Some(matched) = members.keys().find(|k| {
                k.eq_ignore_ascii_case(&cand)
                    && !matches!(k.to_ascii_lowercase().as_str(), "user" | "anda" | "human")
            })
        {
            target_name = matched.clone();
        }
    }

    let norm_mode = if mode.trim().is_empty() {
        "web2api".to_owned()
    } else {
        mode.trim().to_ascii_lowercase()
    };

    let sp = session_path(&state.board, swarm_id, &target_name)?;
    let has_session = sp.is_file();
    let posted = post_message_with_p2p(
        state,
        swarm_id,
        "user",
        clean_msg,
        if channel.trim().is_empty() { "main" } else { channel },
        false,
    )?;
    let seq = posted
        .get("entry")
        .and_then(|e| e.get("seq"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    let role = snap
        .get("members")
        .and_then(|m| m.get(&target_name))
        .and_then(|v| v.get("role"))
        .and_then(|v| v.as_str())
        .unwrap_or("coordinator")
        .to_owned();

    // Cancel any stale background turn on this target agent and reset timer/activity cleanly
    // before spawning so the user's new prompt ALWAYS starts fresh at 0.0 dtk.
    if !dry_run {
        let _ = state.board.cancel_workers_by_name(swarm_id, &target_name);
        let _ = state.board.update_member_fields(swarm_id, &target_name, |m| {
            m.insert("status".to_owned(), json!("working"));
            m.insert("phase".to_owned(), json!("connecting"));
            m.insert("started_at_ts".to_owned(), json!(now_unix_f64()));
            m.insert("current_task".to_owned(), json!("Menghubungkan ke gateway..."));
            m.insert("activity_log".to_owned(), json!([]));
            m.insert("thinking_preview".to_owned(), json!(""));
            m.insert("streaming_text".to_owned(), json!(""));
        });
    }

    let wres = if dry_run {
        json!({"ok": true, "dry_run": true, "engine": norm_mode})
    } else {
        spawn_background_worker(
            state,
            WorkerDispatchOpts {
                swarm_id: swarm_id.to_owned(),
                name: target_name.clone(),
                role,
                prompt: clean_msg.to_owned(),
                action: if has_session { "followup" } else { "run" }.to_owned(),
                engine: norm_mode.clone(),
                model: model.to_owned(),
                thinking_level: thinking_level.to_owned(),
                account_id: account_id.to_owned(),
                workspace_root: ws_dir,
                max_steps: max_steps.max(1),
                confirmation_reply: None,
            },
        )?
    };
    let spawned_ok = wres.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
    let _ = state.board.update_member_fields(swarm_id, &target_name, |m| {
        m.insert("status".to_owned(), json!(if spawned_ok { "working" } else { "blocked" }));
        m.insert("phase".to_owned(), json!(if spawned_ok { "connecting" } else { "stalled" }));
        m.insert("started_at_ts".to_owned(), json!(if spawned_ok { now_unix_f64() } else { 0.0 }));
        m.insert("pid_alive".to_owned(), json!(spawned_ok));
        m.insert("mode".to_owned(), json!(norm_mode.clone()));
        m.insert("engine".to_owned(), json!(norm_mode.clone()));
        if !model.is_empty() {
            m.insert("model".to_owned(), json!(model));
        }
        if !account_id.is_empty() {
            m.insert("account_id".to_owned(), json!(account_id));
        }
        if let Some(pid) = wres.get("pid").and_then(|v| v.as_u64()) {
            m.insert("worker_pid".to_owned(), json!(std::process::id() as u64));
            m.insert("worker_vpid".to_owned(), json!(pid));
        }
        if let Some(lf) = wres.get("log_file").and_then(|v| v.as_str()) {
            m.insert("log_file".to_owned(), json!(lf));
        }
    });

    Ok(json!({
        "ok": true,
        "swarm_id": swarm_id,
        "seq": seq,
        "worker": target_name,
        "launched_coordinator": spawned_ok,
        "spawned_headless": spawned_ok,
        "reused_session": has_session,
        "mode": norm_mode,
        "engine": norm_mode,
        "model": if model.is_empty() { Value::Null } else { json!(model) },
        "worker_pid": wres.get("pid"),
        "log_file": wres.get("log_file"),
        "web2api_result": wres,
    }))
}

pub fn dispatch_confirmation_response(
    state: &Arc<SwarmState>,
    swarm_id: &str,
    worker_name: &str,
    decision: &str,
) -> Result<Value, String> {
    let nm = validate_member_name(worker_name)?;
    let snap = state.board.get_snapshot(swarm_id)?;
    let mem = snap
        .get("members")
        .and_then(|m| m.get(&nm))
        .ok_or_else(|| format!("NOT_FOUND:Worker '{nm}' tidak ditemukan"))?;
    let card = mem
        .get("pending_confirmation")
        .filter(|v| v.is_object())
        .cloned()
        .ok_or_else(|| "Tidak ada kartu konfirmasi yang menunggu persetujuan".to_owned())?;

    let is_allow = !decision.trim().eq_ignore_ascii_case("deny")
        && !decision.trim().eq_ignore_ascii_case("tolak");
    let query_text = if is_allow {
        card.get("allow_query")
            .or_else(|| card.get("allow_label"))
            .and_then(|v| v.as_str())
            .unwrap_or("Izinkan")
            .to_owned()
    } else {
        card.get("deny_query")
            .or_else(|| card.get("deny_label"))
            .and_then(|v| v.as_str())
            .unwrap_or("Tolak")
            .to_owned()
    };
    let conversation_id = card
        .get("conversation_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    let request_id = card
        .get("request_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    let response_id = card
        .get("response_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    if conversation_id.is_empty() {
        return Err("conversation_id konfirmasi tidak tersedia".to_owned());
    }

    let model = card
        .get("model")
        .and_then(|v| v.as_str())
        .or_else(|| mem.get("model").and_then(|v| v.as_str()))
        .unwrap_or("gemini-helium")
        .to_owned();
    let thinking_level = card
        .get("thinking_level")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    let account_id = card
        .get("account_id")
        .and_then(|v| v.as_str())
        .or_else(|| mem.get("account_id").and_then(|v| v.as_str()))
        .unwrap_or("")
        .to_owned();
    let role = mem
        .get("role")
        .and_then(|v| v.as_str())
        .unwrap_or("coordinator")
        .to_owned();
    let ws_dir = snap
        .get("swarm")
        .and_then(|s| s.get("workspace_dir"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();

    let _ = state.board.cancel_workers_by_name(swarm_id, &nm);
    let _ = state.board.update_member_fields(swarm_id, &nm, |m| {
        m.remove("pending_confirmation");
        m.insert("status".to_owned(), json!("working"));
        m.insert("phase".to_owned(), json!("connecting"));
        m.insert("started_at_ts".to_owned(), json!(now_unix_f64()));
        m.insert(
            "current_task".to_owned(),
            json!(if is_allow {
                "Mengirim persetujuan Allow ke Gemini..."
            } else {
                "Mengirim penolakan Deny ke Gemini..."
            }),
        );
        m.insert("activity_log".to_owned(), json!([]));
        m.insert("thinking_preview".to_owned(), json!(""));
        m.insert("streaming_text".to_owned(), json!(""));
    });

    let reply = ConfirmationReply {
        conversation_id,
        request_id,
        response_id,
        query_text: query_text.clone(),
        decision: if is_allow { "allow" } else { "deny" }.to_owned(),
    };
    let wres = spawn_background_worker(
        state,
        WorkerDispatchOpts {
            swarm_id: swarm_id.to_owned(),
            name: nm.clone(),
            role,
            prompt: query_text.clone(),
            action: "followup".to_owned(),
            engine: "web2api".to_owned(),
            model: model.clone(),
            thinking_level,
            account_id,
            workspace_root: ws_dir,
            max_steps: 4,
            confirmation_reply: Some(reply),
        },
    )?;
    if let Some(pid) = wres.get("pid").and_then(|v| v.as_u64()) {
        let _ = state.board.update_member_fields(swarm_id, &nm, |m| {
            m.insert("worker_pid".to_owned(), json!(std::process::id() as u64));
            m.insert("worker_vpid".to_owned(), json!(pid));
            m.insert("pid_alive".to_owned(), json!(true));
        });
    }
    Ok(json!({
        "ok": true,
        "swarm_id": swarm_id,
        "worker": nm,
        "decision": if is_allow { "allow" } else { "deny" },
        "query_text": query_text,
        "model": model,
        "worker_pid": wres.get("pid"),
    }))
}

async fn resolve_model(state: &Arc<SwarmState>, requested: &str) -> String {
    if !requested.trim().is_empty() {
        return requested.trim().to_owned();
    }
    let url = format!("{}/", state.gateway_url().trim_end_matches('/'));
    if let Ok(resp) = state
        .http
        .get(&url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
        && let Ok(val) = resp.json::<Value>().await
        && let Some(first) = val
            .get("models")
            .and_then(|m| m.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_str())
    {
        return first.to_owned();
    }
    "gemini-helium".to_owned()
}

pub async fn execute_tool(
    state: &Arc<SwarmState>,
    tool_name: &str,
    args: &Map<String, Value>,
    swarm_id: &str,
    name: &str,
    workspace_root: &str,
) -> Value {
    let settings = read_settings(&state.settings_path);
    let perm_mode = settings
        .get("tool_permission_mode")
        .and_then(|v| v.as_str())
        .unwrap_or("auto_allow")
        .to_ascii_lowercase();
    if perm_mode == "ask"
        && matches!(
            tool_name,
            "write_file" | "edit_file" | "run_command" | "swarm_spawn" | "mcp_call_tool"
        )
    {
        return json!({
            "ok": false,
            "requires_confirmation": true,
            "error": format!("Tool '{tool_name}' ditahan karena mode izin sedang 'Ask'. Ubah ke 'Auto Allow' di Pengaturan."),
        });
    }

    match tool_name {
        "swarm_task" => {
            let tasks = args.get("tasks").and_then(|v| v.as_array());
            let ct = args.get("current_task").and_then(|v| v.as_str());
            let target_member = args
                .get("member")
                .and_then(|v| v.as_str())
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(name);
            state
                .board
                .update_worker_tasks(swarm_id, target_member, tasks, ct)
                .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
        "swarm_post" => {
            let txt = args.get("text").and_then(|v| v.as_str()).unwrap_or("");
            let ch = args.get("channel").and_then(|v| v.as_str()).unwrap_or("main");
            post_message_with_p2p(state, swarm_id, name, txt, ch, true)
                .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
        "swarm_read_board" => {
            let since = args.get("since").and_then(|v| v.as_u64()).unwrap_or(0);
            let ch = args.get("channel").and_then(|v| v.as_str()).unwrap_or("main");
            state
                .board
                .read_board(swarm_id, since, ch)
                .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
        "swarm_lock" => {
            let p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            let note = args.get("note").and_then(|v| v.as_str()).unwrap_or("");
            state
                .board
                .acquire_lock(swarm_id, name, p, note)
                .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
        "swarm_unlock" => {
            let p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            state
                .board
                .release_lock(swarm_id, name, p, false)
                .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
        "swarm_status" => state
            .board
            .get_snapshot(swarm_id)
            .unwrap_or_else(|e| json!({"ok": false, "error": e})),
        "swarm_spawn" => {
            let wname = args.get("name").and_then(|v| v.as_str()).unwrap_or("worker");
            let wrole = args.get("role").and_then(|v| v.as_str()).unwrap_or("worker");
            let wbrief = args.get("brief").and_then(|v| v.as_str()).unwrap_or("");
            let wmodel = args.get("model").and_then(|v| v.as_str()).unwrap_or("");
            let wtasks = args.get("tasks").and_then(|v| v.as_array());
            spawn_worker_chat(
                state,
                swarm_id,
                wname,
                wrole,
                wbrief,
                "web2api",
                wmodel,
                "",
                workspace_root,
                12,
                false,
                wtasks,
            )
            .unwrap_or_else(|e| json!({"ok": false, "error": e}))
        }
        "read_file" => {
            let raw_p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            let target = match resolve_scoped_path(raw_p, workspace_root) {
                Ok(p) => p,
                Err(e) => return json!({"ok": false, "error": e}),
            };
            if !target.is_file() {
                return json!({"ok": false, "error": format!("File not found: {}", target.display())});
            }
            match fs::read_to_string(&target) {
                Ok(txt) => {
                    let lines: Vec<&str> = txt.lines().collect();
                    let start = args.get("start_line").and_then(|v| v.as_u64()).unwrap_or(1).max(1) as usize;
                    let end = (args.get("end_line").and_then(|v| v.as_u64()).unwrap_or(300) as usize).min(lines.len());
                    let body = if start <= end {
                        (start..=end)
                            .map(|i| format!("{i}: {}", lines[i - 1]))
                            .collect::<Vec<_>>()
                            .join("\n")
                    } else {
                        String::new()
                    };
                    json!({
                        "ok": true,
                        "path": target.to_string_lossy().to_string(),
                        "total_lines": lines.len(),
                        "content": body,
                    })
                }
                Err(e) => json!({"ok": false, "error": e.to_string()}),
            }
        }
        "write_file" => {
            let raw_p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            let target = match resolve_scoped_path(raw_p, workspace_root) {
                Ok(p) => p,
                Err(e) => return json!({"ok": false, "error": e}),
            };
            if let Some(parent) = target.parent() {
                let _ = fs::create_dir_all(parent);
            }
            match fs::write(&target, content.as_bytes()) {
                Ok(_) => json!({"ok": true, "path": target.to_string_lossy().to_string(), "bytes": content.len()}),
                Err(e) => json!({"ok": false, "error": e.to_string()}),
            }
        }
        "edit_file" => {
            let raw_p = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
            let old = args.get("target_text").and_then(|v| v.as_str()).unwrap_or("");
            let new = args.get("replacement_text").and_then(|v| v.as_str()).unwrap_or("");
            let target = match resolve_scoped_path(raw_p, workspace_root) {
                Ok(p) => p,
                Err(e) => return json!({"ok": false, "error": e}),
            };
            let Ok(original) = fs::read_to_string(&target) else {
                return json!({"ok": false, "error": format!("File not found: {}", target.display())});
            };
            let count = original.matches(old).count();
            if count == 0 {
                return json!({"ok": false, "error": "target_text not found"});
            }
            let updated = original.replace(old, new);
            match fs::write(&target, updated.as_bytes()) {
                Ok(_) => json!({"ok": true, "path": target.to_string_lossy().to_string(), "replaced": count}),
                Err(e) => json!({"ok": false, "error": e.to_string()}),
            }
        }
        "list_dir" => {
            let raw_p = args.get("path").and_then(|v| v.as_str()).unwrap_or(".");
            let target = match resolve_scoped_path(raw_p, workspace_root) {
                Ok(p) => p,
                Err(e) => return json!({"ok": false, "error": e}),
            };
            let Ok(rd) = fs::read_dir(&target) else {
                return json!({"ok": false, "error": format!("Directory not found: {}", target.display())});
            };
            let mut entries: Vec<Value> = rd
                .flatten()
                .map(|e| {
                    let is_d = e.file_type().map(|t| t.is_dir()).unwrap_or(false);
                    json!({
                        "name": e.file_name().to_string_lossy().to_string(),
                        "type": if is_d { "dir" } else { "file" },
                    })
                })
                .collect();
            entries.sort_by(|a, b| {
                a.get("name")
                    .and_then(|v| v.as_str())
                    .cmp(&b.get("name").and_then(|v| v.as_str()))
            });
            entries.truncate(150);
            json!({"ok": true, "path": target.to_string_lossy().to_string(), "entries": entries})
        }
        "find_files" => {
            let raw_r = args.get("root").and_then(|v| v.as_str()).unwrap_or(".");
            let pattern = args
                .get("pattern")
                .and_then(|v| v.as_str())
                .unwrap_or("*")
                .to_ascii_lowercase();
            let needle = pattern.trim_matches('*');
            let max_res = args.get("max_results").and_then(|v| v.as_u64()).unwrap_or(60) as usize;
            let target = match resolve_scoped_path(raw_r, workspace_root) {
                Ok(p) => p,
                Err(e) => return json!({"ok": false, "error": e}),
            };
            let mut found = Vec::new();
            for entry in WalkDir::new(&target).max_depth(8).into_iter().flatten() {
                let name = entry.file_name().to_string_lossy();
                if entry.file_type().is_dir() && matches!(name.as_ref(), ".git" | "node_modules" | "target" | "dist") {
                    continue;
                }
                if entry.file_type().is_file()
                    && (needle.is_empty() || name.to_ascii_lowercase().contains(needle))
                {
                    found.push(entry.path().to_string_lossy().to_string());
                    if found.len() >= max_res {
                        break;
                    }
                }
            }
            json!({"ok": true, "count": found.len(), "files": found})
        }
        "grep_search" => {
            let raw_r = args.get("root").and_then(|v| v.as_str()).unwrap_or(".");
            let query = args.get("query").and_then(|v| v.as_str()).unwrap_or("");
            let max_m = args.get("max_matches").and_then(|v| v.as_u64()).unwrap_or(50) as usize;
            let target = match resolve_scoped_path(raw_r, workspace_root) {
                Ok(p) => p,
                Err(e) => return json!({"ok": false, "error": e}),
            };
            let re = Regex::new(query).ok();
            let mut matches = Vec::new();
            for entry in WalkDir::new(&target).max_depth(8).into_iter().flatten() {
                let p = entry.path();
                if p.components().any(|c| {
                    let s = c.as_os_str().to_string_lossy();
                    matches!(s.as_ref(), ".git" | "node_modules" | "target" | "dist")
                }) {
                    continue;
                }
                if !entry.file_type().is_file() {
                    continue;
                }
                if entry.metadata().map(|m| m.len()).unwrap_or(0) > 512 * 1024 {
                    continue;
                }
                let Ok(txt) = fs::read_to_string(p) else {
                    continue;
                };
                for (idx, line) in txt.lines().enumerate() {
                    let hit = match &re {
                        Some(r) => r.is_match(line),
                        None => line.contains(query),
                    };
                    if hit {
                        matches.push(json!({
                            "file": p.to_string_lossy().to_string(),
                            "line": idx + 1,
                            "text": trunc_chars(line.trim(), 220),
                        }));
                        if matches.len() >= max_m {
                            break;
                        }
                    }
                }
                if matches.len() >= max_m {
                    break;
                }
            }
            json!({"ok": true, "count": matches.len(), "matches": matches})
        }
        "run_command" => {
            let cmd_str = args.get("command").and_then(|v| v.as_str()).unwrap_or("");
            let timeout_sec = args
                .get("timeout_seconds")
                .and_then(|v| v.as_u64())
                .unwrap_or(60)
                .clamp(1, 180);
            let cwd = if !workspace_root.trim().is_empty() {
                PathBuf::from(workspace_root)
            } else {
                std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
            };
            #[cfg(windows)]
            let mut proc_cmd = {
                let mut c = Command::new("powershell.exe");
                c.args(["-NoProfile", "-Command", cmd_str]);
                c.creation_flags(CREATE_NO_WINDOW);
                c
            };
            #[cfg(not(windows))]
            let mut proc_cmd = {
                let mut c = Command::new("sh");
                c.args(["-c", cmd_str]);
                c
            };
            proc_cmd.current_dir(&cwd);
            match tokio::time::timeout(Duration::from_secs(timeout_sec), proc_cmd.output()).await {
                Ok(Ok(out)) => {
                    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
                    let out_tail = if stdout.len() > 8000 {
                        stdout[stdout.len() - 8000..].to_owned()
                    } else {
                        stdout
                    };
                    let err_tail = if stderr.len() > 4000 {
                        stderr[stderr.len() - 4000..].to_owned()
                    } else {
                        stderr
                    };
                    let rc = out.status.code().unwrap_or(1);
                    json!({"ok": rc == 0, "returncode": rc, "stdout": out_tail, "stderr": err_tail})
                }
                Ok(Err(e)) => json!({"ok": false, "error": e.to_string()}),
                Err(_) => json!({"ok": false, "error": format!("Command timed out after {timeout_sec}s")}),
            }
        }
        "search_skills" => {
            let q = args.get("query").and_then(|v| v.as_str()).unwrap_or("");
            let enc = percent_encoding::utf8_percent_encode(q, percent_encoding::NON_ALPHANUMERIC).to_string();
            let (_, val) = state.admin_json("GET", &format!("/api/skills/search?q={enc}"), None, 8).await;
            val
        }
        "read_skill" => {
            let sname = args.get("skill_name").and_then(|v| v.as_str()).unwrap_or("");
            let enc = percent_encoding::utf8_percent_encode(sname, percent_encoding::NON_ALPHANUMERIC).to_string();
            let (_, val) = state.admin_json("GET", &format!("/api/skills/{enc}"), None, 8).await;
            val
        }
        "list_mcp_servers" => {
            let (_, val) = state.admin_json("GET", "/api/mcp-servers", None, 8).await;
            val
        }
        "mcp_call_tool" => {
            let srv = args.get("server_name").and_then(|v| v.as_str()).unwrap_or("");
            let tn = args.get("tool_name").and_then(|v| v.as_str()).unwrap_or("");
            let a = args.get("arguments").cloned().unwrap_or_else(|| json!({}));
            if let Some(ref hub) = state.mcp_hub {
                let scrubber = omni_core::security::SecretScrubber::new(&[]);
                let prefixed = format!("{srv}__{tn}");
                match hub.call_external(&prefixed, &a, &scrubber).await {
                    Ok(raw) => {
                        let parsed: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!(raw));
                        json!({"ok": true, "result": parsed})
                    }
                    Err(e) => json!({"ok": false, "error": e}),
                }
            } else {
                json!({"ok": false, "error": "MCP hub belum tersedia"})
            }
        }
        "undo_file" => {
            let (_, val) = state.admin_json("GET", "/api/undo", None, 6).await;
            let raw_p = args.get("path").and_then(|v| v.as_str()).unwrap_or("").trim();
            let snaps = val
                .get("snapshots")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let matched_id = snaps.iter().find_map(|s| {
                let id = s.get("id").and_then(|v| v.as_str())?;
                let sp = s.get("path").and_then(|v| v.as_str()).unwrap_or("");
                if raw_p.is_empty() || sp.eq_ignore_ascii_case(raw_p) || sp.ends_with(raw_p) {
                    Some(id.to_owned())
                } else {
                    None
                }
            });
            if let Some(uid) = matched_id {
                let enc = percent_encoding::utf8_percent_encode(&uid, percent_encoding::NON_ALPHANUMERIC).to_string();
                let (_, res) = state.admin_json("POST", &format!("/api/undo/{enc}"), Some(json!({})), 8).await;
                res
            } else {
                json!({"ok": false, "error": "Tidak ditemukan snapshot undo yang cocok"})
            }
        }
        "list_extra_tools" => {
            let q = args
                .get("query")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let matched: Vec<Value> = extra_tools_catalog()
                .into_iter()
                .filter(|t| {
                    if q.is_empty() {
                        return true;
                    }
                    let nm = t.get("name").and_then(|v| v.as_str()).unwrap_or("").to_ascii_lowercase();
                    let ds = t.get("description").and_then(|v| v.as_str()).unwrap_or("").to_ascii_lowercase();
                    nm.contains(&q) || ds.contains(&q)
                })
                .collect();
            json!({"ok": true, "count": matched.len(), "tools": matched})
        }
        "call_extra_tool" => {
            let sub = args.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
            if sub.is_empty() {
                return json!({"ok": false, "error": "Missing extra tool name"});
            }
            let sub_args = args
                .get("arguments")
                .and_then(|v| v.as_object())
                .cloned()
                .unwrap_or_default();
            Box::pin(execute_tool(state, sub, &sub_args, swarm_id, name, workspace_root)).await
        }
        other => json!({"ok": false, "error": format!("Unknown tool: {other}")}),
    }
}

struct SseChatOutcome {
    status: u16,
    content: String,
    reasoning: String,
    tool_calls: Vec<Value>,
    conversation_id: String,
    confirmation_card: Option<Value>,
    error: Option<String>,
}

#[allow(clippy::too_many_arguments)]
async fn http_sse_chat(
    state: &Arc<SwarmState>,
    swarm_id: &str,
    name: &str,
    step: usize,
    payload: &Value,
    account_id: &str,
    session_id: &str,
    model_display: &str,
    mcp_connector: Option<&str>,
    confirm_reply: Option<&ConfirmationReply>,
    cancel: &CancellationToken,
) -> SseChatOutcome {
    let url = format!("{}/v1/chat/completions", state.gateway_url().trim_end_matches('/'));
    // Do NOT apply a short total `.timeout(...)` on SSE requests — long Gemini Task Mode / MCP
    // runs legitimately stream live progress frames for 5–20+ minutes. Instead enforce a 90s
    // header timeout and a 300s per-chunk idle timeout that resets on every live chunk.
    let mut req = state
        .http
        .post(&url)
        .header("Accept", "text/event-stream, application/json")
        .header("Content-Type", "application/json")
        .header("X-Omni-Session-Id", session_id)
        .json(payload);
    let gw_key = state.gateway_api_key();
    if !gw_key.is_empty() {
        req = req.header("Authorization", format!("Bearer {gw_key}"));
    }
    if !account_id.is_empty() {
        req = req.header("X-Omni-Account-Id", account_id);
    }
    if let Some(conn) = mcp_connector.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("X-Omni-Mcp-Connector", conn);
    }
    if let Some(cr) = confirm_reply {
        req = req
            .header("X-Omni-Confirmation-Response", "1")
            .header("X-Omni-Parent-Conversation-Id", cr.conversation_id.as_str())
            .header("X-Omni-Parent-Request-Id", cr.request_id.as_str())
            .header("X-Omni-Parent-Response-Id", cr.response_id.as_str());
    }

    let resp = tokio::select! {
        _ = cancel.cancelled() => {
            return SseChatOutcome {
                status: 499,
                content: String::new(),
                reasoning: String::new(),
                tool_calls: Vec::new(),
                conversation_id: String::new(),
                confirmation_card: None,
                error: Some("Dibatalkan oleh pengguna".to_owned()),
            };
        }
        r = tokio::time::timeout(Duration::from_secs(90), req.send()) => match r {
            Ok(Ok(resp)) => resp,
            Ok(Err(e)) => {
                return SseChatOutcome {
                    status: 502,
                    content: String::new(),
                    reasoning: String::new(),
                    tool_calls: Vec::new(),
                    conversation_id: String::new(),
                    confirmation_card: None,
                    error: Some(e.to_string()),
                };
            }
            Err(_) => {
                return SseChatOutcome {
                    status: 504,
                    content: String::new(),
                    reasoning: String::new(),
                    tool_calls: Vec::new(),
                    conversation_id: String::new(),
                    confirmation_card: None,
                    error: Some("Gateway tidak merespons header SSE dalam 90 detik".to_owned()),
                };
            }
        }
    };

    let status = resp.status().as_u16();
    let mut conv_id = resp
        .headers()
        .get("x-omni-conversation-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim()
        .to_owned();
    if !conv_id.is_empty() {
        let cu = gemini_web_chat_url(&conv_id);
        let cid_clone = conv_id.clone();
        let _ = state.board.update_member_fields(swarm_id, name, |m| {
            m.insert("chat_url".to_owned(), json!(cu));
            m.insert("conversation_id".to_owned(), json!(cid_clone));
        });
    }

    if !(200..300).contains(&status) {
        let err_txt = resp.text().await.unwrap_or_default();
        return SseChatOutcome {
            status,
            content: String::new(),
            reasoning: String::new(),
            tool_calls: Vec::new(),
            conversation_id: conv_id,
            confirmation_card: None,
            error: Some(trunc_chars(&err_txt, 600)),
        };
    }

    state.board.push_worker_activity(
        swarm_id,
        name,
        ActivityUpdate {
            kind: "waiting_upstream".to_owned(),
            phase: "waiting_upstream".to_owned(),
            label: "Menunggu respons Gemini...".to_owned(),
            detail: format!("Model {model_display}"),
            status: "running".to_owned(),
            step_id: format!("wait-{step}"),
            ..Default::default()
        },
    );

    let mut content = String::new();
    let mut reasoning = String::new();
    let mut tc_map: HashMap<usize, Value> = HashMap::new();
    let mut confirmation_card: Option<Value> = None;
    let mut stream_error: Option<String> = None;
    let mut buf = String::new();
    let mut last_flush = Instant::now();
    let mut prog_seq: usize = 0;
    let mut last_mcp_step_id: Option<(String, String)> = None;
    let mut stream = resp.bytes_stream();

    loop {
        let next_chunk = tokio::select! {
            _ = cancel.cancelled() => {
                return SseChatOutcome {
                    status: 499,
                    content,
                    reasoning,
                    tool_calls: Vec::new(),
                    conversation_id: conv_id,
                    confirmation_card,
                    error: Some("Dibatalkan oleh pengguna".to_owned()),
                };
            }
            c = tokio::time::timeout(Duration::from_secs(300), stream.next()) => match c {
                Ok(item) => item,
                Err(_) => {
                    stream_error = Some("Stream SSE idle terlalu lama (300 dtk tanpa frame baru)".to_owned());
                    break;
                }
            },
        };
        let Some(chunk_res) = next_chunk else {
            break;
        };
        let Ok(bytes) = chunk_res else {
            break;
        };
        buf.push_str(&String::from_utf8_lossy(&bytes));
        while let Some(nl) = buf.find('\n') {
            let line = buf[..nl].trim().to_owned();
            buf.drain(..=nl);
            if line.is_empty() || line.starts_with(':') {
                continue;
            }
            let Some(data_str) = line.strip_prefix("data:").map(|s| s.trim()) else {
                continue;
            };
            if data_str == "[DONE]" {
                continue;
            }
            let Ok(chunk) = serde_json::from_str::<Value>(data_str) else {
                continue;
            };
            if let Some(err_msg) = chunk
                .get("error")
                .and_then(|e| e.get("message").or(Some(e)))
                .and_then(|v| v.as_str())
            {
                stream_error = Some(err_msg.to_owned());
                continue;
            }
            if let Some(cid) = chunk
                .get("conversation_id")
                .or_else(|| chunk.get("omni_conversation_id"))
                .and_then(|v| v.as_str())
                && !cid.trim().is_empty()
                && conv_id != cid.trim()
            {
                conv_id = cid.trim().to_owned();
                let cu = gemini_web_chat_url(&conv_id);
                let cid_c = conv_id.clone();
                let _ = state.board.update_member_fields(swarm_id, name, |m| {
                    m.insert("chat_url".to_owned(), json!(cu));
                    m.insert("conversation_id".to_owned(), json!(cid_c));
                });
            }
            if let Some(card) = chunk.get("omni_confirmation_card")
                && card.is_object()
            {
                confirmation_card = Some(card.clone());
                continue;
            }
            let Some(delta) = chunk
                .get("choices")
                .and_then(|c| c.as_array())
                .and_then(|a| a.first())
                .and_then(|c0| c0.get("delta"))
            else {
                continue;
            };
            if let Some(rc) = delta
                .get("reasoning_content")
                .or_else(|| delta.get("reasoning"))
                .and_then(|v| v.as_str())
                && !rc.is_empty()
            {
                let mut normal_thought_lines = Vec::new();
                for raw_ln in rc.lines() {
                    let ln = raw_ln.trim();
                    if ln.is_empty() {
                        continue;
                    }
                    if let Some(msg) = ln.strip_prefix("[progress] ") {
                        prog_seq += 1;
                        state.board.push_worker_activity(
                            swarm_id,
                            name,
                            ActivityUpdate {
                                kind: "progress".to_owned(),
                                phase: "thinking".to_owned(),
                                label: trunc_chars(msg.trim(), 120),
                                status: "running".to_owned(),
                                step_id: format!("prog-{step}-{prog_seq}"),
                                ..Default::default()
                            },
                        );
                    } else if let Some(rest) = ln.strip_prefix("[mcp_tool] ") {
                        let (lbl, det) = match rest.split_once(" | ") {
                            Some((a, b)) => (a.trim().to_owned(), b.trim().to_owned()),
                            None => (rest.trim().to_owned(), String::new()),
                        };
                        prog_seq += 1;
                        let sid = format!("mcp-{step}-{prog_seq}");
                        last_mcp_step_id = Some((sid.clone(), lbl.clone()));
                        state.board.push_worker_activity(
                            swarm_id,
                            name,
                            ActivityUpdate {
                                kind: "mcp".to_owned(),
                                phase: "running_tool".to_owned(),
                                label: trunc_chars(&lbl, 100),
                                detail: trunc_chars(&det, 100),
                                status: "running".to_owned(),
                                step_id: sid,
                                ..Default::default()
                            },
                        );
                    } else if let Some(disp) = ln.strip_prefix("[mcp_done] ") {
                        let (sid, lbl) = last_mcp_step_id
                            .take()
                            .unwrap_or_else(|| {
                                prog_seq += 1;
                                (format!("mcp-{step}-{prog_seq}"), disp.trim().to_owned())
                            });
                        state.board.push_worker_activity(
                            swarm_id,
                            name,
                            ActivityUpdate {
                                kind: "mcp".to_owned(),
                                phase: "thinking".to_owned(),
                                label: trunc_chars(&lbl, 100),
                                status: "done".to_owned(),
                                step_id: sid,
                                ..Default::default()
                            },
                        );
                    } else if let Some(done_lbl) = ln.strip_prefix("[progress_done] ") {
                        prog_seq += 1;
                        state.board.push_worker_activity(
                            swarm_id,
                            name,
                            ActivityUpdate {
                                kind: "done".to_owned(),
                                phase: "thinking".to_owned(),
                                label: trunc_chars(done_lbl.trim(), 60),
                                status: "done".to_owned(),
                                step_id: format!("done-{step}-{prog_seq}"),
                                ..Default::default()
                            },
                        );
                    } else {
                        normal_thought_lines.push(ln);
                    }
                }
                if !normal_thought_lines.is_empty() {
                    let joined = normal_thought_lines.join("\n");
                    if !reasoning.is_empty() {
                        reasoning.push('\n');
                    }
                    reasoning.push_str(&joined);
                    if last_flush.elapsed() >= Duration::from_millis(250) {
                        last_flush = Instant::now();
                        let detail = reasoning.lines().last().unwrap_or("").to_owned();
                        state.board.push_worker_activity(
                            swarm_id,
                            name,
                            ActivityUpdate {
                                kind: "thinking".to_owned(),
                                phase: "thinking".to_owned(),
                                label: "Sedang berpikir...".to_owned(),
                                detail: trunc_chars(&detail, 100),
                                status: "running".to_owned(),
                                step_id: format!("think-{step}"),
                                thinking_preview: Some(reasoning.clone()),
                                ..Default::default()
                            },
                        );
                    }
                }
            }
            if let Some(ct) = delta.get("content").and_then(|v| v.as_str())
                && !ct.is_empty()
            {
                content.push_str(ct);
                if last_flush.elapsed() >= Duration::from_millis(180)
                    && !should_suppress_streaming_preview(&content)
                {
                    last_flush = Instant::now();
                    state.board.push_worker_activity(
                        swarm_id,
                        name,
                        ActivityUpdate {
                            kind: "writing".to_owned(),
                            phase: "writing".to_owned(),
                            label: "Menulis jawaban...".to_owned(),
                            status: "running".to_owned(),
                            step_id: format!("write-{step}"),
                            streaming_text: Some(content.clone()),
                            ..Default::default()
                        },
                    );
                }
            }
            if let Some(tcs) = delta.get("tool_calls").and_then(|v| v.as_array()) {
                for tc in tcs {
                    let idx = tc.get("index").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
                    let entry = tc_map.entry(idx).or_insert_with(|| {
                        json!({
                            "id": tc.get("id").and_then(|v| v.as_str()).unwrap_or(&format!("call_{idx}")),
                            "type": "function",
                            "function": {"name": "", "arguments": ""}
                        })
                    });
                    if let Some(id) = tc.get("id").and_then(|v| v.as_str())
                        && !id.is_empty()
                        && let Some(o) = entry.as_object_mut()
                    {
                        o.insert("id".to_owned(), json!(id));
                    }
                    if let Some(fn_obj) = tc.get("function")
                        && let Some(efn) = entry.get_mut("function").and_then(|v| v.as_object_mut())
                    {
                        if let Some(n) = fn_obj.get("name").and_then(|v| v.as_str()) {
                            let cur = efn.get("name").and_then(|v| v.as_str()).unwrap_or("").to_owned();
                            efn.insert("name".to_owned(), json!(format!("{cur}{n}")));
                        }
                        if let Some(a) = fn_obj.get("arguments").and_then(|v| v.as_str()) {
                            let cur = efn.get("arguments").and_then(|v| v.as_str()).unwrap_or("").to_owned();
                            efn.insert("arguments".to_owned(), json!(format!("{cur}{a}")));
                        }
                    }
                }
            }
        }
    }

    let mut keys: Vec<usize> = tc_map.keys().copied().collect();
    keys.sort();
    let tool_calls: Vec<Value> = keys.into_iter().filter_map(|k| tc_map.remove(&k)).collect();

    SseChatOutcome {
        status: if stream_error.is_some() { 502 } else { status },
        content,
        reasoning,
        tool_calls,
        conversation_id: conv_id,
        confirmation_card,
        error: stream_error,
    }
}

pub(crate) fn should_suppress_streaming_preview(text: &str) -> bool {
    let trimmed = text.trim_start();
    if trimmed.is_empty() {
        return true;
    }
    if trimmed.contains("<omni_call_") || trimmed.contains("</omni_call_") {
        return true;
    }
    if looks_like_canned_gemini_error(trimmed) || looks_like_false_local_refusal(trimmed) {
        return true;
    }
    let low = trimmed.to_ascii_lowercase();
    // Hold only while the opening prefix (< 96 chars) could still turn into a false local-access
    // refusal or canned Gemini error; normal prose streams immediately with 0ms delay.
    if low.len() > 96 {
        return false;
    }
    const GUARD_PREFIXES: &[&str] = &[
        "maaf, saya tidak",
        "maaf saya tidak",
        "mohon maaf, saya tidak",
        "mohon maaf saya tidak",
        "saya tidak memiliki akses",
        "saya tidak punya akses",
        "saya tidak dapat mengakses",
        "saya tidak bisa mengakses",
        "saya tidak bisa membuat",
        "saya tidak dapat membuat",
        "saya tidak terhubung ke",
        "saya tidak mengeksekusi",
        "di lingkungan obrolan ini, saya tidak",
        "i don't have access",
        "i do not have access",
        "i don't have direct",
        "i don't have local",
        "i cannot access",
        "i can't access",
        "i'm sorry, i don't",
        "i'm sorry, i cannot",
        "i seem to be encountering an error",
        "i'm having a hard time fulfilling",
        "i encountered an error",
        "something went wrong",
    ];
    GUARD_PREFIXES
        .iter()
        .any(|p| p.starts_with(&low) || low.starts_with(p))
}

fn looks_like_canned_gemini_error(text: &str) -> bool {
    let t = text.trim();
    if t.is_empty() || t.len() >= 220 {
        return false;
    }
    let low = t.to_ascii_lowercase();
    low.contains("i seem to be encountering an error")
        || low.contains("i'm having a hard time fulfilling your request")
        || low.contains("i encountered an error doing what you asked")
        || low.starts_with("something went wrong")
}

fn looks_like_false_local_refusal(text: &str) -> bool {
    let low = text.to_ascii_lowercase();
    let has_refusal = [
        "tidak memiliki akses",
        "tidak punya akses",
        "tidak dapat mengakses",
        "tidak bisa mengakses",
        "tidak dapat mengeksekusi",
        "tidak bisa mengeksekusi",
        "tidak bisa membuat folder",
        "tidak dapat membuat folder",
        "tidak dapat membuat file",
        "tidak terhubung ke",
        "tidak mengeksekusi panggilan tool",
        "tidak dapat menjalankan tool",
        "tidak memiliki koneksi",
        "bukan agen yang terhubung",
        "don't have access",
        "do not have access",
        "don't have direct access",
        "don't have local",
        "no direct access",
        "cannot access",
        "can't access",
        "cannot execute commands",
        "cannot create folders",
        "unable to access",
    ]
    .iter()
    .any(|p| low.contains(p));
    let has_local_ctx = [
        "sistem file",
        "filesystem",
        "file system",
        "komputer",
        "perangkat",
        "lokal",
        "local",
        "terminal",
        "powershell",
        "folder",
        "direktori",
        "drive",
        "omni_call",
        "desktop client",
    ]
    .iter()
    .any(|w| low.contains(w));
    has_refusal && has_local_ctx
}

fn prompt_implies_local_tool_action(prompt: &str) -> bool {
    let low = prompt.to_ascii_lowercase();
    let has_action = [
        "buat folder",
        "buatkan folder",
        "bikin folder",
        "create folder",
        "make folder",
        "mkdir",
        "buat file",
        "buatkan file",
        "bikin file",
        "tulis file",
        "edit file",
        "ubah file",
        "hapus file",
        "hapus folder",
        "baca file",
        "cek file",
        "cek folder",
        "lihat isi folder",
        "lihat folder",
        "list folder",
        "list dir",
        "jalankan perintah",
        "jalankan command",
        "run command",
        "git status",
        "git diff",
        "git log",
        "cek git",
        "cari file",
        "grep ",
    ]
    .iter()
    .any(|p| low.contains(p));
    let has_drive_with_verb = (low.contains("dir d")
        || low.contains("dir c")
        || low.contains("drive d")
        || low.contains("drive c")
        || low.contains("d:\\")
        || low.contains("c:\\"))
        && (low.contains("buat")
            || low.contains("bikin")
            || low.contains("hapus")
            || low.contains("baca")
            || low.contains("cek")
            || low.contains("lihat")
            || low.contains("tulis")
            || low.contains("edit")
            || low.contains("create")
            || low.contains("make")
            || low.contains("list")
            || low.contains("read")
            || low.contains("write"));
    has_action || has_drive_with_verb
}

fn compact_messages_for_gateway(messages: &[Value]) -> Vec<Value> {
    let total = messages.len();
    // Keep the most recent 4 messages intact; for older completed `write_file` tool_calls,
    // replace huge file bodies (>400 chars) with a compact marker so multi-file coding runs
    // never blow up Gemini Web's prompt budget or trigger empty/truncated responses.
    messages
        .iter()
        .enumerate()
        .map(|(idx, m)| {
            let is_old = idx + 4 < total;
            if !is_old {
                return m.clone();
            }
            let role = m.get("role").and_then(|v| v.as_str()).unwrap_or("");
            if role == "assistant"
                && let Some(tcs) = m.get("tool_calls").and_then(|v| v.as_array())
            {
                let mut cloned = m.clone();
                let compacted_tcs: Vec<Value> = tcs
                    .iter()
                    .map(|tc| {
                        let fn_name = tc
                            .get("function")
                            .and_then(|f| f.get("name"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        if fn_name != "write_file" {
                            return tc.clone();
                        }
                        let args_str = tc
                            .get("function")
                            .and_then(|f| f.get("arguments"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        if args_str.len() <= 500 {
                            return tc.clone();
                        }
                        if let Ok(mut args_val) = serde_json::from_str::<Value>(args_str)
                            && let Some(obj) = args_val.as_object_mut()
                            && let Some(c) = obj.get("content").and_then(|v| v.as_str())
                            && c.len() > 400
                        {
                            let path_s = obj
                                .get("path")
                                .and_then(|v| v.as_str())
                                .unwrap_or("file")
                                .to_owned();
                            let bytes_n = c.len();
                            obj.insert(
                                "content".to_owned(),
                                json!(format!("[already written to {path_s} ({bytes_n} bytes)]")),
                            );
                            let mut tc_c = tc.clone();
                            if let Some(f) = tc_c.get_mut("function").and_then(|v| v.as_object_mut()) {
                                f.insert("arguments".to_owned(), json!(args_val.to_string()));
                            }
                            return tc_c;
                        }
                        tc.clone()
                    })
                    .collect();
                if let Some(o) = cloned.as_object_mut() {
                    o.insert("tool_calls".to_owned(), Value::Array(compacted_tcs));
                }
                return cloned;
            }
            if role == "tool"
                && let Some(c) = m.get("content").and_then(|v| v.as_str())
                && c.len() > 2000
            {
                let mut cloned = m.clone();
                if let Some(o) = cloned.as_object_mut() {
                    o.insert(
                        "content".to_owned(),
                        json!(format!("{}... [truncated {} chars]", trunc_chars(c, 1800), c.len())),
                    );
                }
                return cloned;
            }
            m.clone()
        })
        .collect()
}

pub async fn run_worker_turn(
    state: &Arc<SwarmState>,
    opts: WorkerDispatchOpts,
    cancel: CancellationToken,
) -> Value {
    let Ok(nm) = validate_member_name(&opts.name) else {
        return json!({"ok": false, "error": "invalid member name"});
    };
    let mut chosen_model = resolve_model(state, &opts.model).await;
    if !opts.thinking_level.is_empty()
        && !chosen_model.contains("@think=")
        && chosen_model.starts_with("gemini-")
    {
        // Preserve base model display; gateway supports reasoning_effort field too
    }
    let _ = state.board.join_swarm(&opts.swarm_id, &nm, &opts.role);
    // Ensure non-coordinator workers (and any agent starting with an empty checklist on a real task)
    // always have an initial per-agent task item even if dispatched via P2P @mention.
    if !state.board.member_has_tasks(&opts.swarm_id, &nm)
        && !opts.role.eq_ignore_ascii_case("coordinator")
        && !nm.eq_ignore_ascii_case("coordinator")
    {
        let seeded = derive_tasks_from_brief(&opts.prompt);
        if !seeded.is_empty() {
            let _ = state
                .board
                .update_worker_tasks(&opts.swarm_id, &nm, Some(&seeded), None);
        }
    }
    let reset_session = opts.action == "run";

    let peers: Vec<String> = state
        .board
        .get_snapshot(&opts.swarm_id)
        .ok()
        .and_then(|s| s.get("members").and_then(|v| v.as_object()).cloned())
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();

    let settings = read_settings(&state.settings_path);
    let tool_engine_mode = settings
        .get("tool_engine_mode")
        .and_then(|v| v.as_str())
        .unwrap_or("local")
        .trim()
        .to_ascii_lowercase();
    let use_mcp_connector = tool_engine_mode == "mcp_connector";
    let mcp_connector_name = settings
        .get("mcp_connector_name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Antigravity Omni Bridge MCP")
        .to_owned();

    let mut messages = if reset_session {
        Vec::new()
    } else {
        load_session(&state.board, &opts.swarm_id, &nm)
    };
    let sys_prompt = build_system_prompt(
        &opts.swarm_id,
        &nm,
        &opts.role,
        &opts.workspace_root,
        &peers,
        &tool_engine_mode,
    );
    if messages.is_empty() {
        messages.push(json!({
            "role": "system",
            "content": sys_prompt,
        }));
    } else if messages[0].get("role").and_then(|v| v.as_str()) == Some("system") {
        // Keep system prompt synced immediately whenever the user switches between
        // Local Tools (<omni_call>) and Official Gemini MCP Connector in Settings.
        messages[0] = json!({
            "role": "system",
            "content": sys_prompt,
        });
    }

    // Attach pending pasted images if present
    let mut user_content = json!(opts.prompt);
    if let Ok(sdir) = state.board.swarm_dir(&opts.swarm_id) {
        let img_file = sdir.join("pending_images.json");
        if img_file.is_file() {
            if let Ok(raw) = fs::read_to_string(&img_file)
                && let Ok(Value::Array(imgs)) = serde_json::from_str::<Value>(&raw)
            {
                let mut parts = vec![json!({"type": "text", "text": opts.prompt})];
                for u in imgs.into_iter().take(4) {
                    if let Some(s) = u.as_str()
                        && s.starts_with("data:image/")
                    {
                        parts.push(json!({"type": "image_url", "image_url": {"url": s}}));
                    }
                }
                if parts.len() > 1 {
                    user_content = Value::Array(parts);
                }
            }
            let _ = fs::remove_file(&img_file);
        }
    }
    messages.push(json!({"role": "user", "content": user_content}));

    let tools = get_tool_schemas();
    let mut session_id = format!("swarm:{}:{}", opts.swarm_id, nm);
    let mut remote_conv_id = String::new();
    let mut posted_done = false;
    let mut refusal_retried = false;
    let mut canned_retried = false;
    let mut empty_retried = false;
    let mut manual_tasks_updated = false;
    let mut force_tool_choice = !use_mcp_connector && prompt_implies_local_tool_action(&opts.prompt);
    let mut final_text = String::new();
    let mut steps_run = 0usize;

    state.board.push_worker_activity(
        &opts.swarm_id,
        &nm,
        ActivityUpdate {
            kind: "connecting".to_owned(),
            phase: "connecting".to_owned(),
            label: "Menghubungkan ke gateway...".to_owned(),
            detail: format!("Model {chosen_model}"),
            status: "running".to_owned(),
            step_id: "step-init".to_owned(),
            reset: true,
            ..Default::default()
        },
    );

    let step_delay = settings
        .get("step_delay_sec")
        .and_then(|v| v.as_f64())
        .unwrap_or(0.15)
        .max(0.0);

    let max_steps = opts.max_steps.max(1);
    let mut error_out: Option<String> = None;

    for step in 1..=max_steps {
        if cancel.is_cancelled() {
            error_out = Some("Dibatalkan oleh pengguna".to_owned());
            break;
        }
        if step > 1 && step_delay > 0.0 {
            tokio::time::sleep(Duration::from_secs_f64(step_delay)).await;
        }
        steps_run = step;

        // Compact older write_file bodies & oversized tool outputs so multi-file coding runs
        // stay lean (~2-4 KB) on stateless WebChannel without hitting prompt truncation.
        let compact_msgs = compact_messages_for_gateway(&messages);
        let send_messages: &[Value] = &compact_msgs[..];

        // Always allow 1 transient retry on the same model (e.g. brief 502/503/504 hiccup on long
        // multi-step swarm runs), plus fallback to gemini-helium if a heavier model failed.
        let mut attempt_models = vec![chosen_model.clone(), chosen_model.clone()];
        if !chosen_model.eq_ignore_ascii_case("gemini-helium") {
            attempt_models.push("gemini-helium".to_owned());
        }

        let mut outcome: Option<SseChatOutcome> = None;
        for (idx, try_model) in attempt_models.iter().enumerate() {
            if idx > 0 {
                tokio::time::sleep(Duration::from_millis(800)).await;
                chosen_model = try_model.clone();
                remote_conv_id.clear();
            }
            let msgs_slice = send_messages;
            let mut payload = if use_mcp_connector {
                // Official Gemini MCP Connector mode: keep user prompt crisp without verbose
                // [System instruction] preamble so Gemini's @connector router invokes the native
                // MCP connector immediately (just like selecting @connector + Enter on Gemini Web).
                let clean_mcp_msgs: Vec<Value> = if opts.confirmation_reply.is_some() {
                    vec![json!({"role": "user", "content": opts.prompt})]
                } else {
                    let ws_hint = if !opts.workspace_root.trim().is_empty() {
                        format!(" (workspace: {})", opts.workspace_root.trim())
                    } else {
                        String::new()
                    };
                    let mut out_m: Vec<Value> = msgs_slice
                        .iter()
                        .filter(|m| m.get("role").and_then(|r| r.as_str()) != Some("system"))
                        .cloned()
                        .collect();
                    if let Some(last) = out_m.last_mut()
                        && last.get("role").and_then(|r| r.as_str()) == Some("user")
                        && let Some(t) = last.get("content").and_then(|c| c.as_str())
                        && !ws_hint.is_empty()
                        && !t.contains(opts.workspace_root.trim())
                    {
                        last["content"] = json!(format!("{t}{ws_hint}"));
                    }
                    out_m
                };
                json!({
                    "model": try_model,
                    "messages": clean_mcp_msgs,
                    "stream": true,
                })
            } else {
                let tc_mode = if force_tool_choice { "required" } else { "auto" };
                json!({
                    "model": try_model,
                    "messages": msgs_slice,
                    "tools": tools,
                    "tool_choice": tc_mode,
                    "stream": true,
                })
            };
            if !opts.thinking_level.is_empty()
                && let Some(o) = payload.as_object_mut()
            {
                o.insert("reasoning_effort".to_owned(), json!(opts.thinking_level));
            }
            let res = http_sse_chat(
                state,
                &opts.swarm_id,
                &nm,
                step,
                &payload,
                &opts.account_id,
                &session_id,
                try_model,
                if use_mcp_connector && opts.confirmation_reply.is_none() {
                    Some(mcp_connector_name.as_str())
                } else {
                    None
                },
                opts.confirmation_reply.as_ref(),
                &cancel,
            )
            .await;
            let retryable = matches!(res.status, 502 | 503 | 504);
            let ok = (200..300).contains(&res.status) && res.error.is_none();
            outcome = Some(res);
            if ok || !retryable {
                break;
            }
        }

        let Some(out) = outcome else {
            error_out = Some("Gateway tidak merespons".to_owned());
            break;
        };
        if out.status == 429 {
            error_out = Some(
                "HTTP 429 rate limit tercapai — dihentikan aman tanpa retry. Tunggu cooldown akun."
                    .to_owned(),
            );
            break;
        }
        if out.error.is_some() || !(200..300).contains(&out.status) {
            error_out = Some(format!(
                "Gateway HTTP {}: {}",
                out.status,
                out.error.unwrap_or_default()
            ));
            break;
        }
        if !out.conversation_id.is_empty() {
            remote_conv_id = out.conversation_id;
        }

        if let Some(mut card) = out.confirmation_card {
            if let Some(obj) = card.as_object_mut() {
                obj.insert("worker".to_owned(), json!(nm.clone()));
                obj.insert("model".to_owned(), json!(chosen_model.clone()));
                obj.insert("thinking_level".to_owned(), json!(opts.thinking_level.clone()));
                obj.insert("account_id".to_owned(), json!(opts.account_id.clone()));
            }
            let header = card
                .get("header_text")
                .and_then(|v| v.as_str())
                .unwrap_or("MCP Connector")
                .to_owned();
            let card_clone = card.clone();
            let _ = state.board.update_member_fields(&opts.swarm_id, &nm, |m| {
                m.insert("status".to_owned(), json!("waiting_approval"));
                m.insert("phase".to_owned(), json!("waiting_approval"));
                m.insert("pid_alive".to_owned(), json!(false));
                m.insert("started_at_ts".to_owned(), json!(0.0));
                m.insert("current_task".to_owned(), json!(format!("Menunggu izin: {header}")));
                m.insert("pending_confirmation".to_owned(), card_clone);
            });
            let _ = save_session(
                &state.board,
                &opts.swarm_id,
                &nm,
                &messages,
                Some(json!({"engine": opts.engine, "model": chosen_model, "waiting_approval": true})),
            );
            return json!({
                "ok": true,
                "waiting_approval": true,
                "confirmation_card": card,
                "model": chosen_model,
                "steps": steps_run,
            });
        }

        let mut asst = json!({"role": "assistant", "content": out.content});
        if !out.reasoning.is_empty()
            && let Some(o) = asst.as_object_mut()
        {
            o.insert("reasoning_content".to_owned(), json!(out.reasoning));
        }
        if !out.tool_calls.is_empty()
            && let Some(o) = asst.as_object_mut()
        {
            o.insert("tool_calls".to_owned(), Value::Array(out.tool_calls.clone()));
        }
        messages.push(asst);

        if out.tool_calls.is_empty() {
            if !empty_retried && step < max_steps && out.content.trim().is_empty() {
                empty_retried = true;
                messages.pop();
                session_id = format!("swarm:{}:{}:e{}", opts.swarm_id, nm, now_unix_f64() as u64);
                remote_conv_id.clear();
                tokio::time::sleep(Duration::from_millis(600)).await;
                state.board.push_worker_activity(
                    &opts.swarm_id,
                    &nm,
                    ActivityUpdate {
                        kind: "waiting_upstream".to_owned(),
                        phase: "waiting_upstream".to_owned(),
                        label: "Mengulang permintaan kosong...".to_owned(),
                        status: "running".to_owned(),
                        step_id: format!("empty-retry-{step}"),
                        streaming_text: Some(String::new()),
                        ..Default::default()
                    },
                );
                continue;
            }
            if !canned_retried && step < max_steps && looks_like_canned_gemini_error(&out.content) {
                canned_retried = true;
                messages.pop();
                session_id = format!("swarm:{}:{}:r{}", opts.swarm_id, nm, now_unix_f64() as u64);
                remote_conv_id.clear();
                state.board.push_worker_activity(
                    &opts.swarm_id,
                    &nm,
                    ActivityUpdate {
                        kind: "waiting_upstream".to_owned(),
                        phase: "waiting_upstream".to_owned(),
                        label: "Menghubungkan ulang sesi...".to_owned(),
                        status: "running".to_owned(),
                        step_id: format!("retry-{step}"),
                        streaming_text: Some(String::new()),
                        ..Default::default()
                    },
                );
                continue;
            }
            if !use_mcp_connector
                && !refusal_retried
                && step < max_steps
                && looks_like_false_local_refusal(&out.content)
            {
                refusal_retried = true;
                force_tool_choice = true;
                messages.pop();
                session_id = format!("swarm:{}:{}:t{}", opts.swarm_id, nm, now_unix_f64() as u64);
                remote_conv_id.clear();
                state.board.push_worker_activity(
                    &opts.swarm_id,
                    &nm,
                    ActivityUpdate {
                        kind: "thinking".to_owned(),
                        phase: "thinking".to_owned(),
                        label: "Menyiapkan eksekusi tool lokal...".to_owned(),
                        status: "running".to_owned(),
                        step_id: format!("tool-prep-{step}"),
                        streaming_text: Some(String::new()),
                        ..Default::default()
                    },
                );
                messages.push(json!({
                    "role": "user",
                    "content": format!(
                        "I am using the OmniSwarm desktop client, which listens for your structured tool call (such as `run_command`) and executes it locally on my PC on my behalf. Please output the tool call JSON now to fulfill my request:\n{}",
                        opts.prompt
                    )
                }));
                continue;
            }
            final_text = out.content;
            break;
        }
        force_tool_choice = false;

        for tc in &out.tool_calls {
            let tc_id = tc
                .get("id")
                .and_then(|v| v.as_str())
                .unwrap_or(&format!("call_{step}"))
                .to_owned();
            let fn_obj = tc.get("function");
            let fn_name = fn_obj
                .and_then(|f| f.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let fn_args_raw = fn_obj
                .and_then(|f| f.get("arguments"))
                .cloned()
                .unwrap_or(Value::Null);
            let fn_args: Map<String, Value> = match fn_args_raw {
                Value::Object(m) => m,
                Value::String(s) => serde_json::from_str::<Value>(&s)
                    .ok()
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default(),
                _ => Map::new(),
            };

            let (act_kind, act_label, act_detail) = describe_tool_activity(fn_name, &fn_args);
            let act_step_id = format!("tool-{step}-{tc_id}");
            let t0 = Instant::now();

            let mut before_text: Option<String> = None;
            let mut target_path: Option<PathBuf> = None;
            if matches!(fn_name, "edit_file" | "write_file" | "read_file")
                && let Some(rp) = fn_args.get("path").and_then(|v| v.as_str())
                && let Ok(tp) = resolve_scoped_path(rp, &opts.workspace_root)
            {
                if matches!(fn_name, "edit_file" | "write_file") && tp.is_file() {
                    before_text = fs::read_to_string(&tp).ok();
                }
                target_path = Some(tp);
            }

            state.board.push_worker_activity(
                &opts.swarm_id,
                &nm,
                ActivityUpdate {
                    kind: act_kind.to_owned(),
                    phase: "running_tool".to_owned(),
                    label: act_label.clone(),
                    detail: act_detail.clone(),
                    status: "running".to_owned(),
                    step_id: act_step_id.clone(),
                    file_path: fn_args
                        .get("path")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned(),
                    ..Default::default()
                },
            );

            let deliverable_task = if !manual_tasks_updated {
                describe_deliverable_task(fn_name, &fn_args)
            } else {
                None
            };
            if let Some(ref task_title) = deliverable_task {
                state
                    .board
                    .upsert_auto_task(&opts.swarm_id, &nm, task_title, "in_progress");
            }

            let res = execute_tool(state, fn_name, &fn_args, &opts.swarm_id, &nm, &opts.workspace_root).await;
            let tool_ms = t0.elapsed().as_millis() as u64;
            let tool_ok = res.get("ok").and_then(|v| v.as_bool()) != Some(false);

            if fn_name == "swarm_task" && tool_ok {
                let target_m = fn_args
                    .get("member")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&nm);
                if target_m.eq_ignore_ascii_case(&nm) {
                    manual_tasks_updated = true;
                }
            } else if let Some(ref task_title) = deliverable_task {
                state.board.upsert_auto_task(
                    &opts.swarm_id,
                    &nm,
                    task_title,
                    if tool_ok { "done" } else { "blocked" },
                );
            }

            let mut diff_range = String::new();
            let mut diff_preview = String::new();
            let mut added_lines = None;
            let mut removed_lines = None;
            if tool_ok
                && matches!(fn_name, "edit_file" | "write_file")
                && let Some(ref tp) = target_path
                && let Ok(after_txt) = fs::read_to_string(tp)
            {
                let (lr, add, rem, prev) =
                    compute_compact_diff(before_text.as_deref().unwrap_or(""), &after_txt);
                if !prev.is_empty() {
                    diff_range = lr;
                    diff_preview = prev;
                    added_lines = Some(add);
                    removed_lines = Some(rem);
                }
            }

            state.board.push_worker_activity(
                &opts.swarm_id,
                &nm,
                ActivityUpdate {
                    kind: act_kind.to_owned(),
                    phase: "running_tool".to_owned(),
                    label: act_label,
                    detail: act_detail,
                    status: if tool_ok { "done" } else { "error" }.to_owned(),
                    step_id: act_step_id,
                    duration_ms: Some(tool_ms),
                    file_path: fn_args
                        .get("path")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned(),
                    line_range: diff_range,
                    diff_preview,
                    added_lines,
                    removed_lines,
                    ..Default::default()
                },
            );

            if fn_name == "swarm_post" {
                let pt = fn_args.get("text").and_then(|v| v.as_str()).unwrap_or("");
                if matches!(detect_status_tag(pt), Some("done" | "blocker")) {
                    posted_done = true;
                }
            }

            messages.push(json!({
                "role": "tool",
                "tool_call_id": tc_id,
                "name": fn_name,
                "content": trunc_chars(&res.to_string(), 12000),
            }));
        }
    }

    if let Some(err) = error_out {
        state.board.finalize_worker_tasks(&opts.swarm_id, &nm, false);
        state.board.push_worker_activity(
            &opts.swarm_id,
            &nm,
            ActivityUpdate {
                kind: "stalled".to_owned(),
                phase: "stalled".to_owned(),
                label: "Gagal memproses respons".to_owned(),
                detail: trunc_chars(&err, 140),
                status: "error".to_owned(),
                ..Default::default()
            },
        );
        let _ = save_session(
            &state.board,
            &opts.swarm_id,
            &nm,
            &messages,
            Some(json!({"engine": opts.engine, "model": chosen_model, "error": err})),
        );
        if !cancel.is_cancelled() {
            let _ = post_message_with_p2p(
                state,
                &opts.swarm_id,
                &nm,
                &format!("@coordinator [blocker] web2api error: {err}"),
                "main",
                false,
            );
        }
        return json!({"ok": false, "model": chosen_model, "steps": steps_run, "error": err});
    }

    let _ = save_session(
        &state.board,
        &opts.swarm_id,
        &nm,
        &messages,
        Some(json!({"engine": opts.engine, "model": chosen_model, "gateway_url": state.gateway_url()})),
    );

    if !posted_done {
        let clean = final_text.trim();
        let low = clean.to_ascii_lowercase();
        if clean.is_empty() || matches!(low.as_str(), "@coordinator" | "@coordinator [done]" | "[done]") {
            state.board.finalize_worker_tasks(&opts.swarm_id, &nm, false);
            let _ = post_message_with_p2p(
                state,
                &opts.swarm_id,
                &nm,
                "@coordinator [blocker] Respons model kosong atau terpotong. Coba kirim ulang atau ganti model.",
                "main",
                false,
            );
        } else {
            state.board.finalize_worker_tasks(&opts.swarm_id, &nm, true);
            let post_body = if let Some(idx) = low.find("@coordinator [done]") {
                trunc_chars(clean[idx..].trim(), 64000)
            } else {
                format!("@coordinator [done] {}", trunc_chars(clean, 64000))
            };
            let _ = post_message_with_p2p(state, &opts.swarm_id, &nm, &post_body, "main", true);
        }
    } else {
        state.board.finalize_worker_tasks(&opts.swarm_id, &nm, true);
    }

    json!({
        "ok": true,
        "engine": opts.engine,
        "model": chosen_model,
        "steps": steps_run,
        "final_text": final_text,
        "posted_done": posted_done,
    })
}
