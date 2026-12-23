use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};

use chrono::{Datelike, Local, TimeZone, Timelike};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use uuid::Uuid;

use crate::board::{SwarmBoardStore, atomic_write_json, clean_canonical, now_iso, read_json_or};

const SKIP_DIRS: &[&str] = &[
    ".git",
    "node_modules",
    "target",
    "__pycache__",
    ".venv",
    "venv",
    "dist",
    "build",
    ".next",
    ".nuxt",
    ".cache",
];
const MAX_FILE_BYTES: usize = 512 * 1024;
const MAX_TERMINAL_LINES: usize = 600;
const MAX_TERMINAL_SESSIONS: usize = 24;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

pub fn default_settings() -> Value {
    json!({
        "auto_ghost": false,
        "auto_start_omni": true,
        "auto_start_bridge": true,
        "gateway_url": "http://127.0.0.1:8081",
        "default_worker_mode": "web2api",
        "default_model": "",
        "thinking_level": "medium",
        "max_steps": 12,
        "step_delay_sec": 0.15,
        "max_concurrent_workers": 2,
        "tool_engine_mode": "local",
        "mcp_connector_name": "Antigravity Omni Bridge MCP",
        "mcp_ngrok_password": "",
        "tool_permission_mode": "auto_allow",
        "notifications_enabled": true,
        "sounds_enabled": false,
        "p2p_mesh_enabled": true,
        "steps_detail": "default",
        "font_size": "13.5px",
        "layout_preset": "engineering",
        "send_key": "enter"
    })
}

pub fn read_settings(settings_path: &Path) -> Value {
    let mut out = default_settings();
    if let Ok(raw) = fs::read_to_string(settings_path)
        && let Ok(Value::Object(loaded)) = serde_json::from_str::<Value>(&raw)
        && let Some(dst) = out.as_object_mut()
    {
        for (k, v) in loaded {
            dst.insert(k, v);
        }
    }
    out
}

pub fn save_settings(settings_path: &Path, patch: &Value) -> Value {
    let mut cur = read_settings(settings_path);
    let defaults = default_settings();
    if let (Some(dst), Some(p), Some(def)) =
        (cur.as_object_mut(), patch.as_object(), defaults.as_object())
    {
        for k in def.keys() {
            if let Some(v) = p.get(k) {
                dst.insert(k.clone(), v.clone());
            }
        }
    }
    let _ = atomic_write_json(settings_path, &cur);
    cur
}

pub fn resolve_workspace_dir(board: &SwarmBoardStore, swarm_id: &str) -> Option<PathBuf> {
    if swarm_id.trim().is_empty() {
        return None;
    }
    let snap = board.get_snapshot(swarm_id).ok()?;
    let raw = snap
        .get("swarm")
        .and_then(|s| s.get("workspace_dir"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    if raw.is_empty() {
        return None;
    }
    let p = clean_canonical(Path::new(raw));
    if p.is_dir() { Some(p) } else { None }
}

pub fn safe_workspace_path(workspace: &Path, rel_path: &str) -> Result<PathBuf, String> {
    let base = clean_canonical(workspace);
    let clean = rel_path.replace('\\', "/");
    let clean = clean.trim_start_matches('/');
    if clean.is_empty() || clean == "." {
        return Ok(base);
    }
    let joined = base.join(clean);
    let candidate = if joined.exists() {
        clean_canonical(&joined)
    } else {
        // Normalize non-existent path components strictly inside base
        let mut acc = base.clone();
        for comp in Path::new(clean).components() {
            match comp {
                std::path::Component::Normal(seg) => acc.push(seg),
                std::path::Component::CurDir => {}
                std::path::Component::ParentDir => {
                    if !acc.pop() || !acc.starts_with(&base) {
                        return Err("FORBIDDEN:Path berada di luar workspace yang diizinkan".to_owned());
                    }
                }
                _ => {
                    return Err("FORBIDDEN:Path berada di luar workspace yang diizinkan".to_owned());
                }
            }
        }
        acc
    };
    if !candidate.starts_with(&base) {
        return Err("FORBIDDEN:Path berada di luar workspace yang diizinkan".to_owned());
    }
    Ok(candidate)
}

fn rel_slash(base: &Path, target: &Path) -> String {
    target
        .strip_prefix(base)
        .unwrap_or(target)
        .to_string_lossy()
        .replace('\\', "/")
}

pub fn list_workspace_tree(workspace: &Path, sub_path: &str, max_entries: usize) -> Result<Value, String> {
    let base = clean_canonical(workspace);
    let target = safe_workspace_path(&base, sub_path)?;
    if !target.is_dir() {
        return Err("Direktori tidak ditemukan".to_owned());
    }
    let mut children: Vec<PathBuf> = fs::read_dir(&target)
        .map_err(|e| e.to_string())?
        .flatten()
        .map(|e| e.path())
        .collect();
    children.sort_by(|a, b| {
        let ad = !a.is_dir();
        let bd = !b.is_dir();
        let an = a.file_name().and_then(|s| s.to_str()).unwrap_or("").to_ascii_lowercase();
        let bn = b.file_name().and_then(|s| s.to_str()).unwrap_or("").to_ascii_lowercase();
        (ad, an).cmp(&(bd, bn))
    });

    let mut entries = Vec::new();
    for item in children {
        let name = item.file_name().and_then(|s| s.to_str()).unwrap_or("");
        if SKIP_DIRS.contains(&name) {
            continue;
        }
        let Ok(meta) = fs::metadata(&item) else {
            continue;
        };
        let is_dir = meta.is_dir();
        let mtime = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        entries.push(json!({
            "name": name,
            "path": rel_slash(&base, &item),
            "is_dir": is_dir,
            "size": if is_dir { 0 } else { meta.len() },
            "mtime": mtime,
        }));
        if entries.len() >= max_entries {
            break;
        }
    }
    let rel_cur = rel_slash(&base, &target);
    Ok(json!({
        "ok": true,
        "workspace": base.to_string_lossy().to_string(),
        "sub_path": if rel_cur == "." { String::new() } else { rel_cur },
        "entries": entries,
    }))
}

pub fn read_workspace_file(workspace: &Path, rel_path: &str) -> Result<Value, String> {
    let base = clean_canonical(workspace);
    let target = safe_workspace_path(&base, rel_path)?;
    if !target.is_file() {
        return Err("NOT_FOUND:File tidak ditemukan".to_owned());
    }
    let meta = fs::metadata(&target).map_err(|e| e.to_string())?;
    let size = meta.len() as usize;
    let truncated = size > MAX_FILE_BYTES;
    let raw = fs::read(&target).map_err(|e| e.to_string())?;
    let slice = &raw[..raw.len().min(MAX_FILE_BYTES)];
    let check_len = slice.len().min(4096);
    if slice[..check_len].contains(&0u8) {
        return Ok(json!({
            "ok": true,
            "path": rel_slash(&base, &target),
            "size": size,
            "binary": true,
            "truncated": truncated,
            "content": "",
        }));
    }
    Ok(json!({
        "ok": true,
        "path": rel_slash(&base, &target),
        "size": size,
        "binary": false,
        "truncated": truncated,
        "content": String::from_utf8_lossy(slice).to_string(),
    }))
}

fn run_git_sync(workspace: &Path, args: &[&str]) -> (i32, String, String) {
    let mut cmd = std::process::Command::new("git");
    cmd.args(args).current_dir(workspace);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    match cmd.output() {
        Ok(out) => (
            out.status.code().unwrap_or(1),
            String::from_utf8_lossy(&out.stdout).to_string(),
            String::from_utf8_lossy(&out.stderr).to_string(),
        ),
        Err(e) => (127, String::new(), e.to_string()),
    }
}

pub fn git_status(workspace: &Path) -> Value {
    let (rc_top, out_top, err_top) = run_git_sync(workspace, &["rev-parse", "--abbrev-ref", "HEAD"]);
    if rc_top != 0 {
        return json!({
            "ok": true,
            "is_git": false,
            "workspace": workspace.to_string_lossy().to_string(),
            "branch": "",
            "files": [],
            "note": if err_top.trim().is_empty() { "Folder ini bukan repositori Git" } else { err_top.trim() },
        });
    }
    let branch = out_top.trim().to_owned();
    let (rc_st, out_st, _) = run_git_sync(workspace, &["status", "--porcelain=v1", "-uall"]);
    let (_, out_num, _) = run_git_sync(workspace, &["diff", "--numstat"]);
    let (_, out_num_cached, _) = run_git_sync(workspace, &["diff", "--cached", "--numstat"]);

    let mut stats: HashMap<String, (u64, u64)> = HashMap::new();
    for blob in [&out_num, &out_num_cached] {
        for line in blob.lines() {
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() >= 3 {
                let ins = parts[0].parse::<u64>().unwrap_or(0);
                let dels = parts[1].parse::<u64>().unwrap_or(0);
                let fp = parts[2].replace('\\', "/");
                let e = stats.entry(fp).or_insert((0, 0));
                e.0 += ins;
                e.1 += dels;
            }
        }
    }

    let mut files = Vec::new();
    if rc_st == 0 {
        for line in out_st.lines() {
            if line.len() < 4 {
                continue;
            }
            let xy = &line[..2];
            let mut fp = line[3..].trim().trim_matches('"').replace('\\', "/");
            if let Some((_, rhs)) = fp.split_once(" -> ") {
                fp = rhs.trim_matches('"').to_owned();
            }
            let (ins, dels) = stats.get(&fp).copied().unwrap_or((0, 0));
            let code = if xy.trim().is_empty() { "M" } else { xy.trim() };
            files.push(json!({
                "path": fp,
                "status": code,
                "added": ins,
                "deleted": dels,
            }));
        }
    }

    json!({
        "ok": true,
        "is_git": true,
        "workspace": workspace.to_string_lossy().to_string(),
        "branch": branch,
        "files": files,
    })
}

pub fn git_diff(workspace: &Path, rel_path: &str) -> Result<Value, String> {
    let base = clean_canonical(workspace);
    let (rc, mut out, err, clean_rel) = if !rel_path.trim().is_empty() {
        let target = safe_workspace_path(&base, rel_path)?;
        let rel = rel_slash(&base, &target);
        let (rc, mut out, err) = run_git_sync(&base, &["diff", "HEAD", "--", &rel]);
        if rc == 0 && out.trim().is_empty() && target.is_file() {
            if let Ok(info) = read_workspace_file(&base, &rel)
                && !info.get("binary").and_then(|b| b.as_bool()).unwrap_or(false)
            {
                let content = info.get("content").and_then(|s| s.as_str()).unwrap_or("");
                let mut lines = vec![format!("+++ b/{rel}")];
                for ln in content.lines().take(400) {
                    lines.push(format!("+{ln}"));
                }
                out = lines.join("\n");
            }
        }
        (rc, out, err, rel)
    } else {
        let (rc, out, err) = run_git_sync(&base, &["diff", "HEAD"]);
        (rc, out, err, String::new())
    };
    if rc != 0 && out.is_empty() {
        return Ok(json!({
            "ok": false,
            "path": clean_rel,
            "diff": "",
            "error": if err.trim().is_empty() { "git diff gagal" } else { err.trim() }
        }));
    }
    if out.len() > MAX_FILE_BYTES {
        out.truncate(MAX_FILE_BYTES);
        out.push_str("\n... [diff dipotong pada 512 KB]");
    }
    Ok(json!({"ok": true, "path": clean_rel, "diff": out}))
}

pub fn git_revert_file(workspace: &Path, rel_path: &str) -> Result<Value, String> {
    if rel_path.trim().is_empty() {
        return Err("path wajib diisi".to_owned());
    }
    let base = clean_canonical(workspace);
    let target = safe_workspace_path(&base, rel_path)?;
    let rel = rel_slash(&base, &target);
    let (rc, _, err) = run_git_sync(&base, &["checkout", "HEAD", "--", &rel]);
    if rc != 0 {
        return Ok(json!({
            "ok": false,
            "path": rel,
            "error": if err.trim().is_empty() { "Gagal revert file" } else { err.trim() }
        }));
    }
    Ok(json!({"ok": true, "path": rel}))
}

// ==================== ASYNC TERMINAL MANAGER ====================

struct TermSession {
    id: String,
    swarm_id: String,
    cwd: String,
    command: String,
    status: String,
    exit_code: Option<i32>,
    started_at: String,
    ended_at: Option<String>,
    lines: VecDeque<String>,
    kill_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl TermSession {
    fn to_json(&self) -> Value {
        let output = self.lines.iter().cloned().collect::<Vec<_>>().join("\n");
        json!({
            "id": self.id,
            "swarm_id": self.swarm_id,
            "cwd": self.cwd,
            "command": self.command,
            "status": self.status,
            "exit_code": self.exit_code,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "output": output,
        })
    }
}

pub struct TerminalManager {
    inner: Mutex<TermInner>,
}

struct TermInner {
    sessions: HashMap<String, TermSession>,
    order: VecDeque<String>,
}

impl TerminalManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(TermInner {
                sessions: HashMap::new(),
                order: VecDeque::new(),
            }),
        })
    }

    pub fn run_command(self: &Arc<Self>, swarm_id: &str, cwd: &Path, command: &str) -> Result<Value, String> {
        let cmd_str = command.trim().to_owned();
        if cmd_str.is_empty() {
            return Err("command wajib diisi".to_owned());
        }
        let sid = format!("term-{}", &Uuid::new_v4().simple().to_string()[..8]);
        let (kill_tx, mut kill_rx) = tokio::sync::oneshot::channel();
        let entry = TermSession {
            id: sid.clone(),
            swarm_id: swarm_id.to_owned(),
            cwd: cwd.to_string_lossy().to_string(),
            command: cmd_str.clone(),
            status: "running".to_owned(),
            exit_code: None,
            started_at: now_iso(),
            ended_at: None,
            lines: VecDeque::with_capacity(MAX_TERMINAL_LINES),
            kill_tx: Some(kill_tx),
        };
        let initial_json = entry.to_json();
        {
            let mut g = self.inner.lock().expect("term_lock");
            g.sessions.insert(sid.clone(), entry);
            g.order.push_front(sid.clone());
            while g.order.len() > MAX_TERMINAL_SESSIONS {
                if let Some(old_id) = g.order.pop_back()
                    && g.sessions.get(&old_id).is_some_and(|s| s.status != "running")
                {
                    g.sessions.remove(&old_id);
                }
            }
        }

        let mgr = Arc::clone(self);
        let cwd_buf = cwd.to_path_buf();
        let sid_bg = sid.clone();
        tokio::spawn(async move {
            #[cfg(windows)]
            let mut proc_cmd = {
                let mut c = Command::new("powershell");
                c.args(["-NoProfile", "-Command", &cmd_str]);
                c.creation_flags(CREATE_NO_WINDOW);
                c
            };
            #[cfg(not(windows))]
            let mut proc_cmd = {
                let mut c = Command::new("/bin/sh");
                c.args(["-c", &cmd_str]);
                c
            };
            proc_cmd
                .current_dir(&cwd_buf)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());

            let Ok(mut child) = proc_cmd.spawn() else {
                let mut g = mgr.inner.lock().expect("term_lock");
                if let Some(s) = g.sessions.get_mut(&sid_bg) {
                    s.status = "failed".to_owned();
                    s.exit_code = Some(1);
                    s.ended_at = Some(now_iso());
                    s.lines.push_back("[spawn error] gagal menjalankan shell".to_owned());
                    s.kill_tx = None;
                }
                return;
            };

            if let Some(stdout) = child.stdout.take() {
                let mgr_o = Arc::clone(&mgr);
                let sid_o = sid_bg.clone();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(stdout).lines();
                    while let Ok(Some(ln)) = lines.next_line().await {
                        let mut g = mgr_o.inner.lock().expect("term_lock");
                        if let Some(s) = g.sessions.get_mut(&sid_o) {
                            if s.lines.len() >= MAX_TERMINAL_LINES {
                                s.lines.pop_front();
                            }
                            s.lines.push_back(ln);
                        }
                    }
                });
            }
            if let Some(stderr) = child.stderr.take() {
                let mgr_e = Arc::clone(&mgr);
                let sid_e = sid_bg.clone();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(stderr).lines();
                    while let Ok(Some(ln)) = lines.next_line().await {
                        let mut g = mgr_e.inner.lock().expect("term_lock");
                        if let Some(s) = g.sessions.get_mut(&sid_e) {
                            if s.lines.len() >= MAX_TERMINAL_LINES {
                                s.lines.pop_front();
                            }
                            s.lines.push_back(ln);
                        }
                    }
                });
            }

            let exit_status = tokio::select! {
                res = child.wait() => res.ok(),
                _ = &mut kill_rx => {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    None
                }
            };

            let mut g = mgr.inner.lock().expect("term_lock");
            if let Some(s) = g.sessions.get_mut(&sid_bg) {
                if let Some(st) = exit_status {
                    let code = st.code().unwrap_or(1);
                    s.exit_code = Some(code);
                    if s.status == "running" {
                        s.status = if code == 0 { "done" } else { "failed" }.to_owned();
                    }
                } else {
                    s.status = "killed".to_owned();
                }
                s.ended_at = Some(now_iso());
                s.kill_tx = None;
            }
        });

        Ok(initial_json)
    }

    pub fn list_sessions(&self, swarm_id: &str) -> Vec<Value> {
        let g = self.inner.lock().expect("term_lock");
        let mut out = Vec::new();
        for sid in &g.order {
            if let Some(s) = g.sessions.get(sid) {
                if !swarm_id.is_empty() && s.swarm_id != swarm_id {
                    continue;
                }
                out.push(s.to_json());
            }
        }
        out
    }

    pub fn kill_session(&self, session_id: &str) -> Value {
        let mut g = self.inner.lock().expect("term_lock");
        let Some(s) = g.sessions.get_mut(session_id) else {
            return json!({"ok": false, "error": "Session tidak ditemukan"});
        };
        if let Some(tx) = s.kill_tx.take() {
            let _ = tx.send(());
        }
        s.status = "killed".to_owned();
        s.ended_at = Some(now_iso());
        json!({"ok": true, "id": session_id, "status": "killed"})
    }
}

// ==================== LOCAL AUTOMATIONS STORE & SCHEDULER ====================

pub struct AutomationsStore {
    path: PathBuf,
    lock: Mutex<()>,
}

fn parse_hhmm(raw: &str) -> (u32, u32) {
    let mut parts = raw.trim().split(':');
    let h = parts
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(9)
        .min(23);
    let m = parts
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0)
        .min(59);
    (h, m)
}

fn valid_schedule_type(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "daily" => "daily",
        "weekdays" => "weekdays",
        "weekly" => "weekly",
        "hourly" => "hourly",
        "interval" => "interval",
        _ => "interval",
    }
}

pub fn compute_next_run_epoch(item: &Map<String, Value>, now_epoch: Option<i64>) -> i64 {
    let now_ts = now_epoch.unwrap_or_else(|| Local::now().timestamp());
    let now_dt = Local
        .timestamp_opt(now_ts, 0)
        .single()
        .unwrap_or_else(Local::now);
    let stype = valid_schedule_type(
        item.get("schedule_type").and_then(|v| v.as_str()).unwrap_or("interval"),
    );

    if matches!(stype, "interval" | "hourly") {
        let iv_min = item
            .get("interval_minutes")
            .and_then(|v| v.as_i64())
            .unwrap_or(60)
            .clamp(1, 10080);
        let last_ep = item.get("last_run_epoch").and_then(|v| v.as_i64()).unwrap_or(0);
        if last_ep > 0 && last_ep + iv_min * 60 > now_ts {
            return last_ep + iv_min * 60;
        }
        return now_ts + iv_min * 60;
    }

    let (hh, mm) = parse_hhmm(
        item.get("time_hhmm").and_then(|v| v.as_str()).unwrap_or("09:00"),
    );
    let mut date = now_dt.date_naive();
    let naive_today = date.and_hms_opt(hh, mm, 0).unwrap_or_else(|| now_dt.naive_local());
    if naive_today <= now_dt.naive_local() {
        date = date.succ_opt().unwrap_or(date);
    }

    let days_filter: Vec<u32> = match stype {
        "daily" => vec![0, 1, 2, 3, 4, 5, 6],
        "weekdays" => vec![0, 1, 2, 3, 4],
        _ => {
            let mut d: Vec<u32> = item
                .get("days_of_week")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_u64().map(|n| (n % 7) as u32))
                        .collect()
                })
                .unwrap_or_default();
            if d.is_empty() {
                d.push(0);
            }
            d
        }
    };

    for _ in 0..8 {
        let wd = date.weekday().num_days_from_monday();
        if days_filter.contains(&wd) {
            if let Some(naive) = date.and_hms_opt(hh, mm, 0)
                && let Some(dt) = Local.from_local_datetime(&naive).earliest()
            {
                return dt.timestamp();
            }
        }
        date = date.succ_opt().unwrap_or(date);
    }
    now_ts + 3600
}

fn normalize_automation(raw: &Value) -> Value {
    let mut out = raw.as_object().cloned().unwrap_or_default();
    let stype = valid_schedule_type(
        out.get("schedule_type").and_then(|v| v.as_str()).unwrap_or("interval"),
    );
    out.insert("schedule_type".to_owned(), json!(stype));
    let (hh, mm) = parse_hhmm(
        out.get("time_hhmm").and_then(|v| v.as_str()).unwrap_or("09:00"),
    );
    out.insert("time_hhmm".to_owned(), json!(format!("{hh:02}:{mm:02}")));
    if !out.get("days_of_week").is_some_and(|v| v.is_array()) {
        out.insert(
            "days_of_week".to_owned(),
            if stype == "weekdays" { json!([0, 1, 2, 3, 4]) } else { json!([0]) },
        );
    }
    let iv = out
        .get("interval_minutes")
        .and_then(|v| v.as_i64())
        .unwrap_or(60)
        .clamp(1, 10080);
    out.insert("interval_minutes".to_owned(), json!(iv));
    let model = out.get("model").and_then(|v| v.as_str()).unwrap_or("").trim().to_owned();
    out.insert("model".to_owned(), json!(model));
    let think = out
        .get("thinking_level")
        .and_then(|v| v.as_str())
        .unwrap_or("medium")
        .trim()
        .to_ascii_lowercase();
    out.insert("thinking_level".to_owned(), json!(think));
    let cmode = if out
        .get("conversation_mode")
        .and_then(|v| v.as_str())
        .unwrap_or("same")
        .eq_ignore_ascii_case("new")
    {
        "new"
    } else {
        "same"
    };
    out.insert("conversation_mode".to_owned(), json!(cmode));
    let ws = out
        .get("workspace_dir")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_owned();
    out.insert("workspace_dir".to_owned(), json!(ws));
    let run_count = out.get("run_count").and_then(|v| v.as_u64()).unwrap_or(0);
    out.insert("run_count".to_owned(), json!(run_count));
    let last_sid = out
        .get("last_run_swarm_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    out.insert("last_run_swarm_id".to_owned(), json!(last_sid));

    let enabled = out.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
    let now_ep = Local::now().timestamp();
    let mut nxt = out.get("next_run_epoch").and_then(|v| v.as_i64()).unwrap_or(0);
    if nxt <= 0 || (enabled && nxt < now_ep - 300) {
        nxt = compute_next_run_epoch(&out, Some(now_ep));
        out.insert("next_run_epoch".to_owned(), json!(nxt));
    }
    let next_iso = Local
        .timestamp_opt(nxt, 0)
        .single()
        .map(|dt| dt.format("%Y-%m-%dT%H:%M%:z").to_string());
    out.insert("next_run_iso".to_owned(), json!(next_iso));
    Value::Object(out)
}

impl AutomationsStore {
    pub fn new(swarm_root: &Path) -> Arc<Self> {
        Arc::new(Self {
            path: swarm_root.join("_automations.json"),
            lock: Mutex::new(()),
        })
    }

    fn read_raw(&self) -> Vec<Value> {
        match read_json_or(&self.path, json!([])) {
            Value::Array(arr) => arr,
            _ => Vec::new(),
        }
    }

    fn save_raw(&self, items: &[Value]) {
        let _ = atomic_write_json(&self.path, &Value::Array(items.to_vec()));
    }

    pub fn list(&self) -> Vec<Value> {
        let _g = self.lock.lock().expect("auto_lock");
        self.read_raw()
            .iter()
            .filter(|v| v.is_object())
            .map(normalize_automation)
            .collect()
    }

    pub fn create(&self, body: &Value) -> Result<Value, String> {
        let nm = body.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
        let pr = body.get("prompt").and_then(|v| v.as_str()).unwrap_or("").trim();
        if nm.is_empty() {
            return Err("Nama jadwal wajib diisi".to_owned());
        }
        if pr.is_empty() {
            return Err("Instruksi (prompt) wajib diisi".to_owned());
        }
        let stype = valid_schedule_type(
            body.get("schedule_type").and_then(|v| v.as_str()).unwrap_or("daily"),
        );
        let (hh, mm) = parse_hhmm(
            body.get("time_hhmm").and_then(|v| v.as_str()).unwrap_or("09:00"),
        );
        let iv = body
            .get("interval_minutes")
            .and_then(|v| v.as_i64())
            .unwrap_or(60)
            .clamp(1, 10080);
        let dow: Vec<u32> = if stype == "weekly" {
            let mut v: Vec<u32> = body
                .get("days_of_week")
                .and_then(|a| a.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_u64().map(|n| (n % 7) as u32))
                        .collect()
                })
                .unwrap_or_else(|| vec![0]);
            v.sort();
            v.dedup();
            if v.is_empty() { vec![0] } else { v }
        } else if stype == "weekdays" {
            vec![0, 1, 2, 3, 4]
        } else {
            Vec::new()
        };

        let mut item = json!({
            "id": format!("auto-{}", &Uuid::new_v4().simple().to_string()[..8]),
            "name": nm,
            "swarm_id": body.get("swarm_id").and_then(|v| v.as_str()).unwrap_or("").trim(),
            "prompt": pr,
            "schedule_type": stype,
            "time_hhmm": format!("{hh:02}:{mm:02}"),
            "days_of_week": dow,
            "interval_minutes": iv,
            "model": body.get("model").and_then(|v| v.as_str()).unwrap_or("").trim(),
            "thinking_level": body.get("thinking_level").and_then(|v| v.as_str()).unwrap_or("medium").trim().to_ascii_lowercase(),
            "conversation_mode": if body.get("conversation_mode").and_then(|v| v.as_str()).unwrap_or("same").eq_ignore_ascii_case("new") { "new" } else { "same" },
            "workspace_dir": body.get("workspace_dir").and_then(|v| v.as_str()).unwrap_or("").trim(),
            "enabled": true,
            "created_at": now_iso(),
            "last_run_at": Value::Null,
            "last_run_epoch": 0,
            "last_run_swarm_id": "",
            "run_count": 0,
        });
        if let Some(m) = item.as_object_mut() {
            let nxt = compute_next_run_epoch(m, None);
            m.insert("next_run_epoch".to_owned(), json!(nxt));
        }
        let norm = normalize_automation(&item);
        {
            let _g = self.lock.lock().expect("auto_lock");
            let mut items = self.read_raw();
            items.insert(0, norm.clone());
            self.save_raw(&items);
        }
        Ok(norm)
    }

    pub fn update(&self, auto_id: &str, patch: &Value) -> Option<Value> {
        let _g = self.lock.lock().expect("auto_lock");
        let mut items = self.read_raw();
        let p = patch.as_object()?;
        for it in items.iter_mut() {
            if it.get("id").and_then(|v| v.as_str()) != Some(auto_id) {
                continue;
            }
            let mut cur = normalize_automation(it);
            if let Some(m) = cur.as_object_mut() {
                for key in ["name", "prompt", "model", "thinking_level", "workspace_dir", "swarm_id"] {
                    if let Some(s) = p.get(key).and_then(|v| v.as_str()) {
                        if matches!(key, "name" | "prompt") && s.trim().is_empty() {
                            continue;
                        }
                        m.insert(key.to_owned(), json!(s.trim()));
                    }
                }
                if let Some(st) = p.get("schedule_type").and_then(|v| v.as_str()) {
                    m.insert("schedule_type".to_owned(), json!(valid_schedule_type(st)));
                }
                if let Some(t) = p.get("time_hhmm").and_then(|v| v.as_str()) {
                    let (hh, mm) = parse_hhmm(t);
                    m.insert("time_hhmm".to_owned(), json!(format!("{hh:02}:{mm:02}")));
                }
                if let Some(arr) = p.get("days_of_week").and_then(|v| v.as_array()) {
                    let mut d: Vec<u32> = arr
                        .iter()
                        .filter_map(|x| x.as_u64().map(|n| (n % 7) as u32))
                        .collect();
                    d.sort();
                    d.dedup();
                    m.insert("days_of_week".to_owned(), json!(d));
                }
                if let Some(iv) = p.get("interval_minutes").and_then(|v| v.as_i64()) {
                    m.insert("interval_minutes".to_owned(), json!(iv.clamp(1, 10080)));
                }
                if let Some(cm) = p.get("conversation_mode").and_then(|v| v.as_str()) {
                    m.insert(
                        "conversation_mode".to_owned(),
                        json!(if cm.eq_ignore_ascii_case("new") { "new" } else { "same" }),
                    );
                }
                if let Some(en) = p.get("enabled").and_then(|v| v.as_bool()) {
                    m.insert("enabled".to_owned(), json!(en));
                }
                let nxt = compute_next_run_epoch(m, None);
                m.insert("next_run_epoch".to_owned(), json!(nxt));
            }
            let norm = normalize_automation(&cur);
            *it = norm.clone();
            self.save_raw(&items);
            return Some(norm);
        }
        None
    }

    pub fn toggle(&self, auto_id: &str) -> Option<Value> {
        let _g = self.lock.lock().expect("auto_lock");
        let mut items = self.read_raw();
        for it in items.iter_mut() {
            if it.get("id").and_then(|v| v.as_str()) != Some(auto_id) {
                continue;
            }
            if let Some(m) = it.as_object_mut() {
                let next_en = !m.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                m.insert("enabled".to_owned(), json!(next_en));
                if next_en {
                    let nxt = compute_next_run_epoch(m, None);
                    m.insert("next_run_epoch".to_owned(), json!(nxt));
                }
            }
            let norm = normalize_automation(it);
            *it = norm.clone();
            self.save_raw(&items);
            return Some(norm);
        }
        None
    }

    pub fn delete(&self, auto_id: &str) -> bool {
        let _g = self.lock.lock().expect("auto_lock");
        let items = self.read_raw();
        let before = items.len();
        let kept: Vec<Value> = items
            .into_iter()
            .filter(|it| it.get("id").and_then(|v| v.as_str()) != Some(auto_id))
            .collect();
        if kept.len() == before {
            return false;
        }
        self.save_raw(&kept);
        true
    }

    pub fn get(&self, auto_id: &str) -> Option<Value> {
        self.list()
            .into_iter()
            .find(|it| it.get("id").and_then(|v| v.as_str()) == Some(auto_id))
    }

    pub fn mark_executed(&self, auto_id: &str, swarm_id: &str, mode: &str) -> Option<Value> {
        let now_ep = Local::now().timestamp();
        let _g = self.lock.lock().expect("auto_lock");
        let mut items = self.read_raw();
        for it in items.iter_mut() {
            if it.get("id").and_then(|v| v.as_str()) != Some(auto_id) {
                continue;
            }
            let mut cur = normalize_automation(it);
            if let Some(m) = cur.as_object_mut() {
                m.insert("last_run_at".to_owned(), json!(now_iso()));
                m.insert("last_run_epoch".to_owned(), json!(now_ep));
                m.insert("last_run_swarm_id".to_owned(), json!(swarm_id));
                if mode == "same"
                    && m.get("swarm_id").and_then(|v| v.as_str()).unwrap_or("").is_empty()
                {
                    m.insert("swarm_id".to_owned(), json!(swarm_id));
                }
                let rc = m.get("run_count").and_then(|v| v.as_u64()).unwrap_or(0) + 1;
                m.insert("run_count".to_owned(), json!(rc));
                let nxt = compute_next_run_epoch(m, Some(now_ep + 1));
                m.insert("next_run_epoch".to_owned(), json!(nxt));
            }
            let norm = normalize_automation(&cur);
            *it = norm.clone();
            self.save_raw(&items);
            return Some(norm);
        }
        None
    }
}

pub fn format_time_local_hhmm_test_helper() -> u32 {
    Local::now().hour()
}
