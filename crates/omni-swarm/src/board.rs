use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use chrono::Utc;
use regex::Regex;
use serde_json::{Map, Value, json};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub fn now_iso() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%S+00:00").to_string()
}

pub fn now_unix_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub fn validate_swarm_id(swarm_id: &str) -> Result<String, String> {
    let sid = swarm_id.trim();
    if sid.is_empty()
        || !sid
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(format!("Invalid swarm_id: '{swarm_id}'"));
    }
    Ok(sid.to_owned())
}

pub fn validate_member_name(name: &str) -> Result<String, String> {
    let nm = name.trim().to_ascii_lowercase();
    let valid = !nm.is_empty()
        && nm.len() <= 32
        && nm.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
        && nm
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if !valid {
        return Err(format!(
            "Invalid member name '{name}'. Use 1-32 chars of letters, digits, '-' or '_'."
        ));
    }
    Ok(nm)
}

pub fn clean_canonical(p: &Path) -> PathBuf {
    let resolved = fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    #[cfg(windows)]
    {
        let s = resolved.to_string_lossy();
        if let Some(stripped) = s.strip_prefix(r"\\?\") {
            return PathBuf::from(stripped);
        }
    }
    resolved
}

pub fn norm_lock_path(raw: &str) -> String {
    let p = PathBuf::from(raw.trim());
    let abs = clean_canonical(&p);
    let s = abs.to_string_lossy().to_string();
    #[cfg(windows)]
    {
        s.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        s
    }
}

pub fn extract_mentions(text: &str) -> Vec<String> {
    let re = Regex::new(r"@([a-zA-Z0-9_-]+)").expect("mention regex");
    let mut seen = Vec::new();
    for cap in re.captures_iter(text) {
        let tok = cap[1].to_ascii_lowercase();
        if !seen.contains(&tok) {
            seen.push(tok);
        }
    }
    seen
}

pub fn detect_status_tag(text: &str) -> Option<&'static str> {
    let re = Regex::new(r"(?i)^(?:@[a-zA-Z0-9_-]+\s+)*\[(done|blocker)\](?:\s|$|[:.,!])")
        .expect("status tag regex");
    let cap = re.captures(text.trim())?;
    match cap[1].to_ascii_lowercase().as_str() {
        "done" => Some("done"),
        "blocker" => Some("blocker"),
        _ => None,
    }
}

pub fn atomic_write_json(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = path.with_extension(format!("json.{}.tmp", Uuid::new_v4().simple()));
    let body = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    fs::write(&tmp, body.as_bytes()).map_err(|e| e.to_string())?;
    fs::rename(&tmp, path).or_else(|_| {
        let _ = fs::remove_file(path);
        fs::rename(&tmp, path)
    }).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        e.to_string()
    })
}

pub fn read_json_or(path: &Path, default: Value) -> Value {
    match fs::read_to_string(path) {
        Ok(raw) => serde_json::from_str(&raw).unwrap_or(default),
        Err(_) => default,
    }
}

#[derive(Clone)]
pub struct RunningWorkerHandle {
    pub vpid: u64,
    pub swarm_id: String,
    pub name: String,
    pub cancel: CancellationToken,
}

pub struct SwarmBoardStore {
    pub root: PathBuf,
    io_lock: Mutex<()>,
    pub events_tx: broadcast::Sender<u64>,
    event_seq: Mutex<u64>,
    running_workers: RwLock<HashMap<u64, RunningWorkerHandle>>,
    next_vpid: Mutex<u64>,
    p2p_hops: Mutex<HashMap<String, Vec<Instant>>>,
}

impl SwarmBoardStore {
    pub fn new(root: PathBuf) -> Arc<Self> {
        let _ = fs::create_dir_all(&root);
        let (events_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            root,
            io_lock: Mutex::new(()),
            events_tx,
            event_seq: Mutex::new(1),
            running_workers: RwLock::new(HashMap::new()),
            next_vpid: Mutex::new(900_000_001),
            p2p_hops: Mutex::new(HashMap::new()),
        })
    }

    pub fn notify_change(&self) {
        let mut seq = self.event_seq.lock().expect("event_seq");
        *seq = seq.wrapping_add(1);
        let _ = self.events_tx.send(*seq);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<u64> {
        self.events_tx.subscribe()
    }

    pub fn swarm_dir(&self, swarm_id: &str) -> Result<PathBuf, String> {
        Ok(self.root.join(validate_swarm_id(swarm_id)?))
    }

    pub fn register_running_worker(&self, swarm_id: &str, name: &str) -> (u64, CancellationToken) {
        let vpid = {
            let mut g = self.next_vpid.lock().expect("vpid");
            let v = *g;
            *g += 1;
            v
        };
        let cancel = CancellationToken::new();
        let handle = RunningWorkerHandle {
            vpid,
            swarm_id: swarm_id.to_owned(),
            name: name.to_owned(),
            cancel: cancel.clone(),
        };
        if let Ok(mut w) = self.running_workers.write() {
            w.insert(vpid, handle);
        }
        (vpid, cancel)
    }

    pub fn unregister_running_worker(&self, vpid: u64) {
        if let Ok(mut w) = self.running_workers.write() {
            w.remove(&vpid);
        }
        self.notify_change();
    }

    pub fn is_worker_alive(&self, vpid: u64) -> bool {
        if vpid == 0 {
            return false;
        }
        self.running_workers
            .read()
            .map(|r| r.contains_key(&vpid))
            .unwrap_or(false)
    }

    pub fn cancel_worker_vpid(&self, vpid: u64) -> bool {
        if let Ok(r) = self.running_workers.read()
            && let Some(h) = r.get(&vpid)
        {
            h.cancel.cancel();
            return true;
        }
        false
    }

    pub fn cancel_workers_by_name(&self, swarm_id: &str, name: &str) -> usize {
        let mut count = 0usize;
        if let Ok(r) = self.running_workers.read() {
            for h in r.values() {
                if h.swarm_id == swarm_id && h.name.eq_ignore_ascii_case(name) {
                    h.cancel.cancel();
                    count += 1;
                }
            }
        }
        count
    }

    pub fn active_worker_count(&self, swarm_id: &str, exclude_name: &str) -> usize {
        self.running_workers
            .read()
            .map(|r| {
                r.values()
                    .filter(|h| h.swarm_id == swarm_id && !h.name.eq_ignore_ascii_case(exclude_name))
                    .count()
            })
            .unwrap_or(0)
    }

    pub fn record_p2p_hop(&self, swarm_id: &str, max_per_min: usize) -> bool {
        let mut g = self.p2p_hops.lock().expect("p2p_hops");
        let now = Instant::now();
        let hist = g.entry(swarm_id.to_owned()).or_default();
        hist.retain(|t| now.duration_since(*t).as_secs() < 60);
        if hist.len() >= max_per_min {
            return false;
        }
        hist.push(now);
        true
    }

    fn read_board_unlocked(&self, sdir: &Path, since: u64, channel: Option<&str>) -> Vec<Value> {
        let bp = sdir.join("board.jsonl");
        let Ok(raw) = fs::read_to_string(&bp) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(entry) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };
            let seq = entry.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
            if seq <= since {
                continue;
            }
            if let Some(ch) = channel
                && ch != "*"
            {
                let ech = entry.get("channel").and_then(|v| v.as_str()).unwrap_or("main");
                if ech != ch {
                    continue;
                }
            }
            out.push(entry);
        }
        out
    }

    fn reconcile_liveness(&self, members: &mut Map<String, Value>) -> bool {
        let mut changed = false;
        let now = now_unix_f64();
        let now_s = now_iso();
        for (_nm, v) in members.iter_mut() {
            let Some(m) = v.as_object_mut() else {
                continue;
            };
            let st = m
                .get("status")
                .and_then(|s| s.as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            let vpid = m
                .get("worker_vpid")
                .or_else(|| m.get("worker_pid"))
                .and_then(|p| p.as_u64())
                .unwrap_or(0);
            let alive = vpid > 0 && self.is_worker_alive(vpid);
            if alive && st == "blocked" {
                // Auto-heal if an external bridge (e.g. legacy Python MCP checking OS PIDs)
                // falsely marked an active in-process Tokio worker as blocked/stalled.
                m.insert("status".to_owned(), json!("working"));
                m.insert("phase".to_owned(), json!("thinking"));
                m.insert("pid_alive".to_owned(), json!(true));
                m.insert("worker_pid".to_owned(), json!(std::process::id() as u64));
                m.insert("updated_at".to_owned(), json!(now_s.clone()));
                changed = true;
            } else if st == "working" && vpid > 0 {
                if m.get("pid_alive").and_then(|b| b.as_bool()) != Some(alive) {
                    m.insert("pid_alive".to_owned(), json!(alive));
                }
                if !alive {
                    let started = m.get("started_at_ts").and_then(|f| f.as_f64()).unwrap_or(0.0);
                    if started <= 0.0 || (now - started) >= 2.5 {
                        m.insert("status".to_owned(), json!("blocked"));
                        m.insert("phase".to_owned(), json!("stalled"));
                        m.insert("pid_alive".to_owned(), json!(false));
                        m.insert(
                            "current_task".to_owned(),
                            json!("Proses worker terhenti (sesi tidak aktif)"),
                        );
                        m.insert("activity_log".to_owned(), json!([]));
                        m.insert("thinking_preview".to_owned(), json!(""));
                        m.insert("streaming_text".to_owned(), json!(""));
                        m.insert("updated_at".to_owned(), json!(now_s.clone()));
                        changed = true;
                    }
                }
            } else if st != "working" && m.get("pid_alive").and_then(|b| b.as_bool()).unwrap_or(false) {
                m.insert("pid_alive".to_owned(), json!(false));
            }
        }
        changed
    }

    pub fn list_swarms(&self) -> Value {
        let _g = self.io_lock.lock().expect("io_lock");
        if !self.root.exists() {
            return json!({"ok": true, "swarms": []});
        }
        let mut dirs: Vec<(PathBuf, SystemTime)> = fs::read_dir(&self.root)
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let p = e.path();
                if p.is_dir() {
                    let mt = e.metadata().and_then(|m| m.modified()).unwrap_or(UNIX_EPOCH);
                    Some((p, mt))
                } else {
                    None
                }
            })
            .collect();
        dirs.sort_by(|a, b| b.1.cmp(&a.1));

        let mut items = Vec::new();
        for (d, _) in dirs {
            let meta_val = read_json_or(&d.join("swarm.json"), Value::Null);
            let Some(mut meta) = meta_val.as_object().cloned() else {
                continue;
            };
            let msgs = self.read_board_unlocked(&d, 0, Some("*"));
            let members_val = read_json_or(&d.join("members.json"), json!({}));
            let members = members_val.as_object();
            let member_count = members.map(|m| m.len()).unwrap_or(0);
            let has_running = members.is_some_and(|m| {
                m.values().any(|mv| {
                    let st = mv
                        .get("status")
                        .and_then(|s| s.as_str())
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    matches!(st.as_str(), "working" | "running" | "active")
                })
            });
            let last_seq = msgs
                .last()
                .and_then(|m| m.get("seq").and_then(|s| s.as_u64()))
                .unwrap_or(0);
            let last_activity = msgs
                .last()
                .and_then(|m| m.get("ts").and_then(|s| s.as_str()))
                .map(|s| s.to_owned())
                .or_else(|| meta.get("updated_at").and_then(|s| s.as_str()).map(|s| s.to_owned()))
                .or_else(|| meta.get("created_at").and_then(|s| s.as_str()).map(|s| s.to_owned()))
                .unwrap_or_default();
            let pinned = meta.get("pinned").and_then(|v| v.as_bool()).unwrap_or(false);
            let ws_dir = meta
                .get("workspace_dir")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            meta.insert("pinned".to_owned(), json!(pinned));
            meta.insert("workspace_dir".to_owned(), json!(ws_dir));
            meta.insert("member_count".to_owned(), json!(member_count));
            meta.insert("message_count".to_owned(), json!(msgs.len()));
            meta.insert("last_seq".to_owned(), json!(last_seq));
            meta.insert("has_running_worker".to_owned(), json!(has_running));
            meta.insert("last_activity_at".to_owned(), json!(last_activity));
            items.push(Value::Object(meta));
        }
        json!({"ok": true, "swarms": items})
    }

    pub fn create_swarm(
        &self,
        title: &str,
        coordinator: &str,
        workspace_dir: &str,
    ) -> Result<Value, String> {
        let coord = validate_member_name(coordinator)?;
        let re = Regex::new(r"[^a-z0-9]+").expect("slug regex");
        let slug_raw = re
            .replace_all(&title.to_ascii_lowercase(), "-")
            .trim_matches('-')
            .to_owned();
        let slug: String = if slug_raw.is_empty() {
            "swarm".to_owned()
        } else {
            slug_raw.chars().take(20).collect()
        };
        let suffix = &Uuid::new_v4().simple().to_string()[..6];
        let swarm_id = format!("{slug}-{suffix}");
        let sdir = self.swarm_dir(&swarm_id)?;

        let mut ws_clean = String::new();
        let ws_trim = workspace_dir.trim();
        if !ws_trim.is_empty() {
            let wp = clean_canonical(Path::new(ws_trim));
            if wp.is_dir() {
                ws_clean = wp.to_string_lossy().to_string();
            }
        }

        let now = now_iso();
        let meta = json!({
            "swarm_id": swarm_id,
            "title": if title.trim().is_empty() { swarm_id.clone() } else { title.trim().to_owned() },
            "coordinator": coord,
            "created_at": now,
            "state": "active",
            "workspace_dir": ws_clean,
        });
        let members = json!({
            coord.clone(): {
                "name": coord,
                "role": "coordinator",
                "chat_title": "",
                "status": "waiting",
                "last_seen_seq": 0,
                "updated_at": now,
            }
        });

        {
            let _g = self.io_lock.lock().expect("io_lock");
            fs::create_dir_all(&sdir).map_err(|e| e.to_string())?;
            atomic_write_json(&sdir.join("swarm.json"), &meta)?;
            atomic_write_json(&sdir.join("members.json"), &members)?;
            atomic_write_json(&sdir.join("locks.json"), &json!({}))?;
            let bp = sdir.join("board.jsonl");
            if !bp.exists() {
                fs::write(&bp, "").map_err(|e| e.to_string())?;
            }
        }
        self.notify_change();

        let mut out = meta.as_object().cloned().unwrap_or_default();
        out.insert("ok".to_owned(), json!(true));
        out.insert("swarm_dir".to_owned(), json!(sdir.to_string_lossy().to_string()));
        Ok(Value::Object(out))
    }

    pub fn get_snapshot(&self, swarm_id: &str) -> Result<Value, String> {
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let _g = self.io_lock.lock().expect("io_lock");
        let meta = read_json_or(&sdir.join("swarm.json"), json!({}));
        let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
        if let Some(m) = members_val.as_object_mut()
            && self.reconcile_liveness(m)
        {
            let _ = atomic_write_json(&sdir.join("members.json"), &members_val);
        }
        let locks = read_json_or(&sdir.join("locks.json"), json!({}));
        let msgs = self.read_board_unlocked(&sdir, 0, Some("*"));
        let last_seq = msgs
            .last()
            .and_then(|m| m.get("seq").and_then(|s| s.as_u64()))
            .unwrap_or(0);
        Ok(json!({
            "ok": true,
            "swarm": meta,
            "last_seq": last_seq,
            "message_count": msgs.len(),
            "members": members_val,
            "locks": locks,
            "messages": msgs,
        }))
    }

    pub fn read_board(&self, swarm_id: &str, since: u64, channel: &str) -> Result<Value, String> {
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let _g = self.io_lock.lock().expect("io_lock");
        let msgs = self.read_board_unlocked(&sdir, since, Some(channel));
        let all = self.read_board_unlocked(&sdir, 0, Some("*"));
        let last_seq = all
            .last()
            .and_then(|m| m.get("seq").and_then(|s| s.as_u64()))
            .unwrap_or(0);
        Ok(json!({
            "ok": true,
            "swarm_id": swarm_id,
            "channel": channel,
            "since": since,
            "last_seq": last_seq,
            "count": msgs.len(),
            "messages": msgs,
        }))
    }

    pub fn pin_swarm(&self, swarm_id: &str, pinned: bool) -> Result<Value, String> {
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut meta = read_json_or(&sdir.join("swarm.json"), json!({}));
            if let Some(m) = meta.as_object_mut() {
                m.insert("pinned".to_owned(), json!(pinned));
                m.insert("updated_at".to_owned(), json!(now_iso()));
            }
            atomic_write_json(&sdir.join("swarm.json"), &meta)?;
        }
        self.notify_change();
        Ok(json!({"ok": true, "swarm_id": swarm_id, "pinned": pinned}))
    }

    pub fn archive_swarm(&self, swarm_id: &str, archived: bool) -> Result<Value, String> {
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let state_str = if archived { "archived" } else { "active" };
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut meta = read_json_or(&sdir.join("swarm.json"), json!({}));
            if let Some(m) = meta.as_object_mut() {
                m.insert("state".to_owned(), json!(state_str));
                m.insert("updated_at".to_owned(), json!(now_iso()));
            }
            atomic_write_json(&sdir.join("swarm.json"), &meta)?;
        }
        self.notify_change();
        Ok(json!({"ok": true, "swarm_id": swarm_id, "state": state_str}))
    }

    pub fn delete_swarm(&self, swarm_id: &str) -> Result<Value, String> {
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.exists() {
            return Ok(json!({"ok": true, "deleted": false, "reason": "not_found", "swarm_id": swarm_id}));
        }
        {
            let _g = self.io_lock.lock().expect("io_lock");
            fs::remove_dir_all(&sdir).map_err(|e| e.to_string())?;
        }
        self.notify_change();
        Ok(json!({"ok": true, "deleted": true, "swarm_id": swarm_id}))
    }

    pub fn set_workspace(&self, swarm_id: &str, workspace_dir: &str) -> Result<Value, String> {
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let ws_clean = if workspace_dir.trim().is_empty() {
            String::new()
        } else {
            let p = PathBuf::from(workspace_dir.trim());
            let canon = clean_canonical(&p);
            if !canon.is_dir() {
                return Err(format!("Workspace folder tidak ditemukan: '{workspace_dir}'"));
            }
            canon.to_string_lossy().to_string()
        };
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut meta = read_json_or(&sdir.join("swarm.json"), json!({}));
            if let Some(m) = meta.as_object_mut() {
                m.insert("workspace_dir".to_owned(), json!(ws_clean.clone()));
                m.insert("updated_at".to_owned(), json!(now_iso()));
            }
            atomic_write_json(&sdir.join("swarm.json"), &meta)?;
        }
        self.notify_change();
        Ok(json!({"ok": true, "swarm_id": swarm_id, "workspace_dir": ws_clean}))
    }

    pub fn join_swarm(&self, swarm_id: &str, name: &str, role: &str) -> Result<Value, String> {
        let nm = validate_member_name(name)?;
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let member_out;
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let members = members_val.as_object_mut().ok_or("invalid members.json")?;
            let existing = members.get(&nm).cloned().unwrap_or_else(|| json!({}));
            let mut m = existing.as_object().cloned().unwrap_or_default();
            m.insert("name".to_owned(), json!(nm.clone()));
            if !role.trim().is_empty() || !m.contains_key("role") {
                m.insert(
                    "role".to_owned(),
                    json!(if role.trim().is_empty() { "worker" } else { role.trim() }),
                );
            }
            m.entry("chat_title".to_owned()).or_insert_with(|| json!(""));
            m.insert("status".to_owned(), json!("working"));
            m.entry("last_seen_seq".to_owned()).or_insert_with(|| json!(0));
            m.insert("updated_at".to_owned(), json!(now_iso()));
            member_out = Value::Object(m.clone());
            members.insert(nm, Value::Object(m));
            atomic_write_json(&sdir.join("members.json"), &members_val)?;
        }
        self.notify_change();
        Ok(json!({"ok": true, "swarm_id": swarm_id, "member": member_out}))
    }

    pub fn update_member_fields<F>(&self, swarm_id: &str, name: &str, f: F) -> Result<(), String>
    where
        F: FnOnce(&mut Map<String, Value>),
    {
        let nm = validate_member_name(name)?;
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let members = members_val.as_object_mut().ok_or("invalid members.json")?;
            let entry = members
                .entry(nm.clone())
                .or_insert_with(|| json!({"name": nm, "role": "worker", "chat_title": "", "status": "waiting", "last_seen_seq": 0}));
            if let Some(m) = entry.as_object_mut() {
                f(m);
                m.insert("updated_at".to_owned(), json!(now_iso()));
            }
            atomic_write_json(&sdir.join("members.json"), &members_val)?;
        }
        self.notify_change();
        Ok(())
    }

    pub fn post_message_raw(
        &self,
        swarm_id: &str,
        sender: &str,
        text: &str,
        channel: &str,
    ) -> Result<(Value, Vec<String>, bool), String> {
        let snd = validate_member_name(sender)?;
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let msg_text = text.trim();
        if msg_text.is_empty() {
            return Err("Message text must not be empty".to_owned());
        }
        let mentions = extract_mentions(msg_text);
        let status_tag = detect_status_tag(msg_text);
        let is_done = status_tag == Some("done");
        let is_blocker = status_tag == Some("blocker");
        let ts = now_iso();
        let entry: Value;

        {
            let _g = self.io_lock.lock().expect("io_lock");
            let existing = self.read_board_unlocked(&sdir, 0, Some("*"));
            let next_seq = existing
                .last()
                .and_then(|e| e.get("seq").and_then(|v| v.as_u64()))
                .unwrap_or(0)
                + 1;
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let members = members_val.as_object_mut().ok_or("invalid members.json")?;

            let mut attached_activity: Vec<Value> = Vec::new();
            let is_human = matches!(snd.as_str(), "user" | "anda" | "human");
            if !is_human
                && let Some(prev_act) = members
                    .get(&snd)
                    .and_then(|m| m.get("activity_log"))
                    .and_then(|a| a.as_array())
            {
                let start = prev_act.len().saturating_sub(30);
                for item in &prev_act[start..] {
                    if let Some(mut obj) = item.as_object().cloned() {
                        if obj.get("status").and_then(|s| s.as_str()) == Some("running") {
                            obj.insert("status".to_owned(), json!("done"));
                        }
                        attached_activity.push(Value::Object(obj));
                    }
                }
            }

            let mut entry_map = Map::new();
            entry_map.insert("seq".to_owned(), json!(next_seq));
            entry_map.insert("ts".to_owned(), json!(ts.clone()));
            entry_map.insert("sender".to_owned(), json!(snd.clone()));
            entry_map.insert(
                "channel".to_owned(),
                json!(if channel.trim().is_empty() { "main" } else { channel.trim() }),
            );
            entry_map.insert("mentions".to_owned(), json!(mentions.clone()));
            entry_map.insert("text".to_owned(), json!(msg_text));
            if !attached_activity.is_empty() {
                entry_map.insert("activity_log".to_owned(), Value::Array(attached_activity));
            }
            entry = Value::Object(entry_map);

            let mut bf = OpenOptions::new()
                .create(true)
                .append(true)
                .open(sdir.join("board.jsonl"))
                .map_err(|e| e.to_string())?;
            writeln!(bf, "{}", serde_json::to_string(&entry).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;

            if is_human {
                if members.remove(&snd).is_some() {
                    let _ = atomic_write_json(&sdir.join("members.json"), &members_val);
                }
            } else {
                let m_val = members
                    .entry(snd.clone())
                    .or_insert_with(|| json!({"name": snd, "role": "worker", "chat_title": ""}));
                if let Some(m) = m_val.as_object_mut() {
                    m.insert("last_seen_seq".to_owned(), json!(next_seq));
                    m.insert("updated_at".to_owned(), json!(ts));
                    if is_done {
                        m.insert("status".to_owned(), json!("done"));
                        m.insert("phase".to_owned(), json!("done"));
                        m.insert("pid_alive".to_owned(), json!(false));
                        m.insert("started_at_ts".to_owned(), json!(0.0));
                        if let Some(tasks) = m.get_mut("tasks").and_then(|t| t.as_array_mut()) {
                            for t in tasks.iter_mut() {
                                if let Some(to) = t.as_object_mut() {
                                    let st = to.get("status").and_then(|s| s.as_str()).unwrap_or("");
                                    if matches!(st, "pending" | "in_progress") {
                                        to.insert("status".to_owned(), json!("done"));
                                    }
                                }
                            }
                            let done_cnt = tasks
                                .iter()
                                .filter(|t| {
                                    matches!(
                                        t.get("status").and_then(|s| s.as_str()),
                                        Some("done" | "skipped")
                                    )
                                })
                                .count();
                            let total = tasks.len();
                            m.insert("progress".to_owned(), json!({"done": done_cnt, "total": total}));
                        }
                        m.insert("current_task".to_owned(), json!("Selesai"));
                        m.insert("activity_log".to_owned(), json!([]));
                        m.insert("thinking_preview".to_owned(), json!(""));
                        m.insert("streaming_text".to_owned(), json!(""));
                    } else if is_blocker {
                        m.insert("status".to_owned(), json!("blocked"));
                        m.insert("phase".to_owned(), json!("stalled"));
                        m.insert("pid_alive".to_owned(), json!(false));
                        m.insert("started_at_ts".to_owned(), json!(0.0));
                        let re = Regex::new(r"(?i)^(?:@[a-zA-Z0-9_-]+\s+)*\[blocker\]\s*").expect("re");
                        let clean = re.replace(msg_text, "");
                        let short: String = if clean.is_empty() { msg_text } else { clean.as_ref() }
                            .chars()
                            .take(90)
                            .collect();
                        m.insert("current_task".to_owned(), json!(short));
                        m.insert("activity_log".to_owned(), json!([]));
                        m.insert("thinking_preview".to_owned(), json!(""));
                        m.insert("streaming_text".to_owned(), json!(""));
                    } else {
                        m.insert("status".to_owned(), json!("working"));
                        if m.get("started_at_ts").and_then(|v| v.as_f64()).unwrap_or(0.0) <= 0.0 {
                            m.insert("started_at_ts".to_owned(), json!(now_unix_f64()));
                        }
                    }
                }
                let _ = atomic_write_json(&sdir.join("members.json"), &members_val);
            }
        }
        self.notify_change();
        Ok((entry, mentions, is_done))
    }

    pub fn push_worker_activity(&self, swarm_id: &str, name: &str, update: ActivityUpdate) {
        let Ok(nm) = validate_member_name(name) else {
            return;
        };
        let Ok(sdir) = self.swarm_dir(swarm_id) else {
            return;
        };
        if !sdir.join("swarm.json").is_file() {
            return;
        }
        let now_s = now_iso();
        let now_ts = now_unix_f64();
        let resolved_phase = if !update.phase.is_empty() {
            update.phase.to_ascii_lowercase()
        } else if matches!(
            update.kind.as_str(),
            "connecting" | "waiting_upstream" | "thinking" | "writing" | "stalled"
        ) {
            update.kind.clone()
        } else {
            "running_tool".to_owned()
        };

        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let Some(members) = members_val.as_object_mut() else {
                return;
            };
            let m_val = members
                .entry(nm.clone())
                .or_insert_with(|| json!({"name": nm, "role": "worker", "chat_title": ""}));
            let Some(m) = m_val.as_object_mut() else {
                return;
            };
            let mut log: Vec<Value> = if update.reset {
                m.insert("thinking_preview".to_owned(), json!(""));
                m.insert("streaming_text".to_owned(), json!(""));
                m.insert("started_at_ts".to_owned(), json!(now_ts));
                m.insert("pid_alive".to_owned(), json!(true));
                Vec::new()
            } else {
                if m.get("started_at_ts").and_then(|v| v.as_f64()).unwrap_or(0.0) <= 0.0 {
                    m.insert("started_at_ts".to_owned(), json!(now_ts));
                }
                m.get("activity_log")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default()
            };

            let mut updated = false;
            if !update.step_id.is_empty() {
                for item in log.iter_mut().rev() {
                    if let Some(obj) = item.as_object_mut()
                        && obj.get("id").and_then(|v| v.as_str()) == Some(update.step_id.as_str())
                    {
                        obj.insert("status".to_owned(), json!(update.status.clone()));
                        if !update.label.is_empty() {
                            obj.insert("label".to_owned(), json!(trunc_chars(&update.label, 120)));
                        }
                        if !update.detail.is_empty() {
                            obj.insert("detail".to_owned(), json!(trunc_chars(&update.detail, 180)));
                        }
                        if let Some(ms) = update.duration_ms {
                            obj.insert("duration_ms".to_owned(), json!(ms));
                        }
                        if !update.file_path.is_empty() {
                            obj.insert("file_path".to_owned(), json!(trunc_chars(&update.file_path, 300)));
                        }
                        if !update.line_range.is_empty() {
                            obj.insert("line_range".to_owned(), json!(trunc_chars(&update.line_range, 40)));
                        }
                        if !update.diff_preview.is_empty() {
                            obj.insert("diff_preview".to_owned(), json!(trunc_chars(&update.diff_preview, 2400)));
                        }
                        if let Some(a) = update.added_lines {
                            obj.insert("added_lines".to_owned(), json!(a));
                        }
                        if let Some(r) = update.removed_lines {
                            obj.insert("removed_lines".to_owned(), json!(r));
                        }
                        obj.insert("ts".to_owned(), json!(now_s.clone()));
                        updated = true;
                        break;
                    }
                }
            }
            if !updated {
                if update.status == "running"
                    && let Some(last) = log.last_mut().and_then(|v| v.as_object_mut())
                {
                    let lk = last.get("kind").and_then(|v| v.as_str()).unwrap_or("");
                    if last.get("status").and_then(|v| v.as_str()) == Some("running")
                        && matches!(lk, "connecting" | "waiting_upstream" | "thinking" | "writing")
                    {
                        last.insert("status".to_owned(), json!("done"));
                    }
                }
                let mut e = Map::new();
                let eid = if update.step_id.is_empty() {
                    format!("act-{}-{}", (now_ts * 1000.0) as u64, log.len())
                } else {
                    update.step_id.clone()
                };
                e.insert("id".to_owned(), json!(eid));
                e.insert("kind".to_owned(), json!(update.kind));
                e.insert("label".to_owned(), json!(trunc_chars(&update.label, 120)));
                e.insert("detail".to_owned(), json!(trunc_chars(&update.detail, 180)));
                e.insert("status".to_owned(), json!(update.status));
                e.insert("ts".to_owned(), json!(now_s.clone()));
                if let Some(ms) = update.duration_ms {
                    e.insert("duration_ms".to_owned(), json!(ms));
                }
                if !update.file_path.is_empty() {
                    e.insert("file_path".to_owned(), json!(trunc_chars(&update.file_path, 300)));
                }
                if !update.line_range.is_empty() {
                    e.insert("line_range".to_owned(), json!(trunc_chars(&update.line_range, 40)));
                }
                if !update.diff_preview.is_empty() {
                    e.insert("diff_preview".to_owned(), json!(trunc_chars(&update.diff_preview, 2400)));
                }
                if let Some(a) = update.added_lines {
                    e.insert("added_lines".to_owned(), json!(a));
                }
                if let Some(r) = update.removed_lines {
                    e.insert("removed_lines".to_owned(), json!(r));
                }
                log.push(Value::Object(e));
            }
            if log.len() > 30 {
                let drop_n = log.len() - 30;
                log.drain(0..drop_n);
            }
            m.insert("activity_log".to_owned(), Value::Array(log));
            let ct = if update.detail.is_empty() {
                trunc_chars(&update.label, 110)
            } else {
                trunc_chars(&format!("{}: {}", update.label, update.detail), 110)
            };
            m.insert("current_task".to_owned(), json!(ct));
            m.insert("phase".to_owned(), json!(resolved_phase));
            if let Some(tp) = update.thinking_preview {
                m.insert("thinking_preview".to_owned(), json!(trunc_chars(tp.trim(), 420)));
            }
            if let Some(st) = update.streaming_text {
                m.insert("streaming_text".to_owned(), json!(trunc_chars(&st, 32000)));
            }
            let cur_st = m.get("status").and_then(|s| s.as_str()).unwrap_or("");
            if !matches!(cur_st, "done" | "blocked") || update.reset {
                m.insert("status".to_owned(), json!("working"));
            }
            m.insert("updated_at".to_owned(), json!(now_s));
            let _ = atomic_write_json(&sdir.join("members.json"), &members_val);
        }
        self.notify_change();
    }

    pub fn update_worker_tasks(
        &self,
        swarm_id: &str,
        name: &str,
        tasks: Option<&Vec<Value>>,
        current_task: Option<&str>,
    ) -> Result<Value, String> {
        let nm = validate_member_name(name)?;
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let normalized: Option<Vec<Value>> = tasks.map(|arr| {
            arr.iter()
                .enumerate()
                .filter_map(|(i, item)| {
                    let (title, status, id) = if let Some(s) = item.as_str() {
                        (s.trim().to_owned(), "pending".to_owned(), format!("t{}", i + 1))
                    } else if let Some(obj) = item.as_object() {
                        let t = obj
                            .get("title")
                            .or_else(|| obj.get("text"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .trim()
                            .to_owned();
                        let st_raw = obj
                            .get("status")
                            .and_then(|v| v.as_str())
                            .unwrap_or("pending")
                            .trim()
                            .to_ascii_lowercase();
                        let st = if matches!(
                            st_raw.as_str(),
                            "pending" | "in_progress" | "done" | "blocked" | "skipped"
                        ) {
                            st_raw
                        } else {
                            "pending".to_owned()
                        };
                        let tid = obj
                            .get("id")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_owned())
                            .unwrap_or_else(|| format!("t{}", i + 1));
                        (t, st, tid)
                    } else {
                        return None;
                    };
                    if title.is_empty() {
                        return None;
                    }
                    let auto_flag = item.get("auto").and_then(|v| v.as_bool()).unwrap_or(false);
                    let placeholder_flag = item
                        .get("auto_placeholder")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let mut out_obj = json!({"id": id, "title": trunc_chars(&title, 120), "status": status});
                    if let Some(m) = out_obj.as_object_mut() {
                        if auto_flag {
                            m.insert("auto".to_owned(), json!(true));
                        }
                        if placeholder_flag {
                            m.insert("auto_placeholder".to_owned(), json!(true));
                        }
                    }
                    Some(out_obj)
                })
                .collect()
        });

        let out_cur;
        let out_prog;
        let out_tasks;
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let members = members_val.as_object_mut().ok_or("invalid members.json")?;
            let m_val = members
                .entry(nm.clone())
                .or_insert_with(|| json!({"name": nm, "role": "worker", "chat_title": "", "status": "working", "last_seen_seq": 0}));
            let m = m_val.as_object_mut().ok_or("invalid member")?;
            if let Some(ref nt) = normalized {
                let done_cnt = nt
                    .iter()
                    .filter(|t| matches!(t.get("status").and_then(|s| s.as_str()), Some("done" | "skipped")))
                    .count();
                m.insert("tasks".to_owned(), Value::Array(nt.clone()));
                m.insert("progress".to_owned(), json!({"done": done_cnt, "total": nt.len()}));
                if current_task.unwrap_or("").is_empty() {
                    let active = nt
                        .iter()
                        .find(|t| t.get("status").and_then(|s| s.as_str()) == Some("in_progress"))
                        .and_then(|t| t.get("title").and_then(|s| s.as_str()))
                        .unwrap_or("");
                    m.insert("current_task".to_owned(), json!(active));
                }
            }
            if let Some(ct) = current_task
                && !ct.trim().is_empty()
            {
                m.insert("current_task".to_owned(), json!(trunc_chars(ct.trim(), 120)));
            }
            if m.get("status").and_then(|s| s.as_str()) == Some("waiting") {
                m.insert("status".to_owned(), json!("working"));
            }
            m.insert("updated_at".to_owned(), json!(now_iso()));
            out_cur = m.get("current_task").cloned().unwrap_or_else(|| json!(""));
            out_prog = m.get("progress").cloned().unwrap_or_else(|| json!({"done": 0, "total": 0}));
            out_tasks = m.get("tasks").cloned().unwrap_or_else(|| json!([]));
            atomic_write_json(&sdir.join("members.json"), &members_val)?;
        }
        self.notify_change();
        Ok(json!({
            "ok": true,
            "swarm_id": swarm_id,
            "name": nm,
            "current_task": out_cur,
            "progress": out_prog,
            "tasks": out_tasks,
        }))
    }

    pub fn member_has_tasks(&self, swarm_id: &str, name: &str) -> bool {
        let Ok(nm) = validate_member_name(name) else {
            return false;
        };
        let Ok(sdir) = self.swarm_dir(swarm_id) else {
            return false;
        };
        let _g = self.io_lock.lock().expect("io_lock");
        let members_val = read_json_or(&sdir.join("members.json"), json!({}));
        members_val
            .get(&nm)
            .and_then(|m| m.get("tasks"))
            .and_then(|v| v.as_array())
            .is_some_and(|arr| !arr.is_empty())
    }

    pub fn upsert_auto_task(&self, swarm_id: &str, name: &str, title: &str, status: &str) {
        let Ok(nm) = validate_member_name(name) else {
            return;
        };
        let Ok(sdir) = self.swarm_dir(swarm_id) else {
            return;
        };
        let clean_title = trunc_chars(title.trim(), 120);
        if clean_title.is_empty() || !sdir.join("swarm.json").is_file() {
            return;
        }
        let norm_status = match status.trim().to_ascii_lowercase().as_str() {
            "pending" | "in_progress" | "done" | "blocked" | "skipped" => {
                status.trim().to_ascii_lowercase()
            }
            _ => "in_progress".to_owned(),
        };
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let Some(members) = members_val.as_object_mut() else {
                return;
            };
            let m_val = members
                .entry(nm.clone())
                .or_insert_with(|| json!({"name": nm, "role": "worker", "chat_title": "", "status": "working", "last_seen_seq": 0}));
            let Some(m) = m_val.as_object_mut() else {
                return;
            };
            let mut tasks: Vec<Value> = m
                .get("tasks")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            // Drop single generic placeholder brief item once real deliverable tasks start arriving
            tasks.retain(|t| {
                !t.get("auto_placeholder")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
            });
            let mut found = false;
            for item in tasks.iter_mut() {
                if let Some(obj) = item.as_object_mut()
                    && obj
                        .get("title")
                        .and_then(|v| v.as_str())
                        .is_some_and(|t| t.eq_ignore_ascii_case(&clean_title))
                {
                    obj.insert("status".to_owned(), json!(norm_status.clone()));
                    found = true;
                    break;
                }
            }
            if !found && tasks.len() < 12 {
                let tid = format!("t{}", tasks.len() + 1);
                tasks.push(json!({
                    "id": tid,
                    "title": clean_title,
                    "status": norm_status,
                    "auto": true,
                }));
            }
            let done_cnt = tasks
                .iter()
                .filter(|t| matches!(t.get("status").and_then(|s| s.as_str()), Some("done" | "skipped")))
                .count();
            m.insert("tasks".to_owned(), Value::Array(tasks.clone()));
            m.insert("progress".to_owned(), json!({"done": done_cnt, "total": tasks.len()}));
            m.insert("updated_at".to_owned(), json!(now_iso()));
            let _ = atomic_write_json(&sdir.join("members.json"), &members_val);
        }
        self.notify_change();
    }

    pub fn finalize_worker_tasks(&self, swarm_id: &str, name: &str, succeeded: bool) {
        let Ok(nm) = validate_member_name(name) else {
            return;
        };
        let Ok(sdir) = self.swarm_dir(swarm_id) else {
            return;
        };
        if !sdir.join("swarm.json").is_file() {
            return;
        }
        let mut changed = false;
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let Some(members) = members_val.as_object_mut() else {
                return;
            };
            let Some(m) = members.get_mut(&nm).and_then(|v| v.as_object_mut()) else {
                return;
            };
            let Some(tasks) = m.get_mut("tasks").and_then(|v| v.as_array_mut()) else {
                return;
            };
            if tasks.is_empty() {
                return;
            }
            for item in tasks.iter_mut() {
                if let Some(obj) = item.as_object_mut() {
                    let st = obj
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or("pending")
                        .to_ascii_lowercase();
                    if succeeded {
                        if matches!(st.as_str(), "in_progress" | "pending") {
                            obj.insert("status".to_owned(), json!("done"));
                            changed = true;
                        }
                    } else if st == "in_progress" {
                        obj.insert("status".to_owned(), json!("blocked"));
                        changed = true;
                    }
                }
            }
            if changed {
                let done_cnt = tasks
                    .iter()
                    .filter(|t| matches!(t.get("status").and_then(|s| s.as_str()), Some("done" | "skipped")))
                    .count();
                let total = tasks.len();
                m.insert("progress".to_owned(), json!({"done": done_cnt, "total": total}));
                m.insert("updated_at".to_owned(), json!(now_iso()));
                let _ = atomic_write_json(&sdir.join("members.json"), &members_val);
            }
        }
        if changed {
            self.notify_change();
        }
    }

    pub fn acquire_lock(&self, swarm_id: &str, name: &str, path: &str, note: &str) -> Result<Value, String> {
        let nm = validate_member_name(name)?;
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let key = norm_lock_path(path);
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut locks_val = read_json_or(&sdir.join("locks.json"), json!({}));
            let locks = locks_val.as_object_mut().ok_or("invalid locks.json")?;
            if let Some(existing) = locks.get(&key)
                && existing.get("owner").and_then(|s| s.as_str()) != Some(nm.as_str())
            {
                return Ok(json!({
                    "ok": false,
                    "conflict": true,
                    "path": path,
                    "held_by": existing.get("owner"),
                    "locked_at": existing.get("locked_at"),
                    "note": existing.get("note").and_then(|s| s.as_str()).unwrap_or(""),
                }));
            }
            locks.insert(
                key,
                json!({
                    "owner": nm.clone(),
                    "path": path,
                    "locked_at": now_iso(),
                    "note": note,
                }),
            );
            atomic_write_json(&sdir.join("locks.json"), &locks_val)?;
        }
        self.notify_change();
        Ok(json!({"ok": true, "locked": true, "owner": nm, "path": path}))
    }

    pub fn release_lock(&self, swarm_id: &str, name: &str, path: &str, force: bool) -> Result<Value, String> {
        let nm = validate_member_name(name)?;
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let key = norm_lock_path(path);
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut locks_val = read_json_or(&sdir.join("locks.json"), json!({}));
            let locks = locks_val.as_object_mut().ok_or("invalid locks.json")?;
            let Some(existing) = locks.get(&key) else {
                return Ok(json!({"ok": true, "released": false, "reason": "not_locked", "path": path}));
            };
            if existing.get("owner").and_then(|s| s.as_str()) != Some(nm.as_str()) && !force {
                return Ok(json!({
                    "ok": false,
                    "released": false,
                    "held_by": existing.get("owner"),
                    "path": path,
                }));
            }
            locks.remove(&key);
            atomic_write_json(&sdir.join("locks.json"), &locks_val)?;
        }
        self.notify_change();
        Ok(json!({"ok": true, "released": true, "path": path}))
    }

    pub fn stop_worker(&self, swarm_id: &str, name: &str) -> Result<Value, String> {
        let nm = validate_member_name(name)?;
        let sdir = self.swarm_dir(swarm_id)?;
        if !sdir.join("swarm.json").is_file() {
            return Err(format!("NOT_FOUND:Swarm '{swarm_id}' not found"));
        }
        let mut killed = self.cancel_workers_by_name(swarm_id, &nm);
        let mut had_pid = false;
        {
            let _g = self.io_lock.lock().expect("io_lock");
            let mut members_val = read_json_or(&sdir.join("members.json"), json!({}));
            let members = members_val.as_object_mut().ok_or("invalid members.json")?;
            let Some(m) = members.get_mut(&nm).and_then(|v| v.as_object_mut()) else {
                return Err(format!("Worker '{nm}' not found in swarm '{swarm_id}'"));
            };
            if let Some(pid) = m
                .get("worker_vpid")
                .or_else(|| m.get("worker_pid"))
                .and_then(|p| p.as_u64())
                && pid > 0
            {
                had_pid = true;
                if self.cancel_worker_vpid(pid) {
                    killed += 1;
                }
            }
            m.insert("status".to_owned(), json!("stopped"));
            m.insert("phase".to_owned(), json!("done"));
            m.insert("pid_alive".to_owned(), json!(false));
            m.insert("worker_pid".to_owned(), Value::Null);
            m.insert("worker_vpid".to_owned(), Value::Null);
            m.insert("updated_at".to_owned(), json!(now_iso()));
            atomic_write_json(&sdir.join("members.json"), &members_val)?;
        }
        self.notify_change();
        Ok(json!({
            "ok": true,
            "swarm_id": swarm_id,
            "worker": nm,
            "cancelled": killed > 0 || !had_pid,
        }))
    }
}

#[derive(Default, Clone)]
pub struct ActivityUpdate {
    pub kind: String,
    pub phase: String,
    pub label: String,
    pub detail: String,
    pub status: String,
    pub step_id: String,
    pub duration_ms: Option<u64>,
    pub thinking_preview: Option<String>,
    pub streaming_text: Option<String>,
    pub file_path: String,
    pub line_range: String,
    pub diff_preview: String,
    pub added_lines: Option<usize>,
    pub removed_lines: Option<usize>,
    pub reset: bool,
}

pub fn trunc_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}
