use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use omni_core::OmniDb;
use omni_core::config::OmniConfig;
use omni_core::file_io::{
    NewlineMode, atomic_write_text, read_text_preserve_newlines, render_template_strict,
};
use omni_core::security::{SecretScrubber, check_path_access};
use serde_json::Value;
use walkdir::WalkDir;

use crate::undo::UndoManager;

const MAX_CACHE_ENTRY_BYTES: usize = 2 * 1024 * 1024;
const MAX_IMAGE_BYTES: usize = 15 * 1024 * 1024;

#[derive(Clone)]
struct CacheItem {
    mtime_ns: i64,
    content: String,
}

pub struct ReadCache {
    max_bytes: usize,
    used_bytes: usize,
    order: VecDeque<String>,
    items: HashMap<String, CacheItem>,
}

impl ReadCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(1024 * 1024),
            used_bytes: 0,
            order: VecDeque::new(),
            items: HashMap::new(),
        }
    }

    pub fn get(&mut self, key: &str, mtime_ns: i64) -> Option<&str> {
        if self.items.get(key).is_some_and(|i| i.mtime_ns == mtime_ns) {
            return self.items.get(key).map(|i| i.content.as_str());
        }
        None
    }

    pub fn insert(&mut self, key: String, mtime_ns: i64, content: String) {
        if content.len() > MAX_CACHE_ENTRY_BYTES || content.len() > self.max_bytes {
            return;
        }
        if let Some(old) = self.items.remove(&key) {
            self.used_bytes = self.used_bytes.saturating_sub(old.content.len());
            self.order.retain(|k| k != &key);
        }
        while self.used_bytes + content.len() > self.max_bytes {
            let Some(evict_k) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.items.remove(&evict_k) {
                self.used_bytes = self.used_bytes.saturating_sub(removed.content.len());
            }
        }
        self.used_bytes += content.len();
        self.order.push_back(key.clone());
        self.items.insert(key, CacheItem { mtime_ns, content });
    }

    pub fn clear_and_shrink(&mut self) {
        self.items.clear();
        self.items.shrink_to_fit();
        self.order.clear();
        self.order.shrink_to_fit();
        self.used_bytes = 0;
    }
}

fn file_mtime_ns(path: &Path) -> i64 {
    fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub fn handle_read_file(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    cache: &Arc<Mutex<ReadCache>>,
) -> Result<String, String> {
    let raw_path = args.get("path").and_then(Value::as_str).unwrap_or("");
    let target = check_path_access(raw_path, base_dir, cfg, false).map_err(|e| e.to_string())?;
    let mtime = file_mtime_ns(&target);
    let key = target.display().to_string();

    let text = {
        let mut guard = cache.lock().map_err(|_| "cache lock poisoned".to_owned())?;
        if let Some(hit) = guard.get(&key, mtime) {
            hit.to_owned()
        } else {
            drop(guard);
            let loaded = read_text_preserve_newlines(&target, true, Some(10 * 1024 * 1024))
                .map_err(|e| format!("ERROR: {e}"))?;
            if let Ok(mut g2) = cache.lock() {
                g2.insert(key, mtime, loaded.clone());
            }
            loaded
        }
    };

    let start_line = args
        .get("start_line")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .max(1) as usize;
    let end_line = args
        .get("end_line")
        .and_then(Value::as_u64)
        .map(|v| v as usize);

    let lines: Vec<&str> = text.lines().collect();
    let total = lines.len();
    let s_idx = (start_line - 1).min(total);
    let e_idx = end_line.unwrap_or(s_idx + 400).min(total);
    if s_idx >= e_idx {
        return Ok(format!("(empty range; total lines={total})"));
    }
    let slice: Vec<String> = lines[s_idx..e_idx]
        .iter()
        .enumerate()
        .map(|(i, l)| format!("{}: {l}", s_idx + i + 1))
        .collect();
    Ok(slice.join("\n"))
}

pub fn handle_write_file(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    undo: &UndoManager,
    db: &Arc<Mutex<OmniDb>>,
) -> Result<String, String> {
    let raw_path = args.get("path").and_then(Value::as_str).unwrap_or("");
    let content = args.get("content").and_then(Value::as_str).unwrap_or("");
    let append = args.get("append").and_then(Value::as_bool).unwrap_or(false);
    let make_parents = args
        .get("make_parents")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let target = check_path_access(raw_path, base_dir, cfg, false).map_err(|e| e.to_string())?;
    if cfg.security.undo_enabled {
        let _ = undo.snapshot(db, "write_file", &target);
    }
    let n = atomic_write_text(
        &target,
        content,
        append,
        make_parents,
        NewlineMode::Preserve,
        cfg.server.max_write_bytes,
    )
    .map_err(|e| format!("ERROR: {e}"))?;
    Ok(format!("Wrote {n} bytes to {}", target.display()))
}

pub fn handle_write_template_file(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    scrubber: &SecretScrubber,
    undo: &UndoManager,
    db: &Arc<Mutex<OmniDb>>,
) -> Result<String, String> {
    let raw_path = args.get("path").and_then(Value::as_str).unwrap_or("");
    let template = args
        .get("template")
        .or_else(|| args.get("content"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let strict = args.get("strict").and_then(Value::as_bool).unwrap_or(true);
    let target = check_path_access(raw_path, base_dir, cfg, false).map_err(|e| e.to_string())?;
    let (rendered, used) = render_template_strict(template, strict, cfg, base_dir, scrubber)
        .map_err(|e| format!("ERROR: {e}"))?;
    if cfg.security.undo_enabled {
        let _ = undo.snapshot(db, "write_template_file", &target);
    }
    let n = atomic_write_text(
        &target,
        &rendered,
        false,
        true,
        NewlineMode::Preserve,
        cfg.server.max_write_bytes,
    )
    .map_err(|e| format!("ERROR: {e}"))?;
    Ok(format!(
        "Rendered {n} bytes to {} (placeholders: {})",
        target.display(),
        used.join(", ")
    ))
}

pub fn handle_edit_file(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    undo: &UndoManager,
    db: &Arc<Mutex<OmniDb>>,
) -> Result<String, String> {
    let raw_path = args.get("path").and_then(Value::as_str).unwrap_or("");
    let old_text = args
        .get("old_text")
        .or_else(|| args.get("target"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let new_text = args
        .get("new_text")
        .or_else(|| args.get("replacement"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if old_text.is_empty() {
        return Err("ERROR: old_text cannot be empty.".to_owned());
    }
    let target = check_path_access(raw_path, base_dir, cfg, false).map_err(|e| e.to_string())?;
    let current = read_text_preserve_newlines(&target, true, Some(cfg.server.max_write_bytes))
        .map_err(|e| format!("ERROR: {e}"))?;
    if !current.contains(old_text) {
        return Err("ERROR: Target text not found in file.".to_owned());
    }
    let updated = current.replacen(old_text, new_text, 1);
    if cfg.security.undo_enabled {
        let _ = undo.snapshot(db, "edit_file", &target);
    }
    let n = atomic_write_text(
        &target,
        &updated,
        false,
        false,
        NewlineMode::Preserve,
        cfg.server.max_write_bytes,
    )
    .map_err(|e| format!("ERROR: {e}"))?;
    Ok(format!("Edited {} ({n} bytes)", target.display()))
}

pub fn handle_list_directory(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
) -> Result<String, String> {
    let raw_path = args.get("path").and_then(Value::as_str).unwrap_or(".");
    let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(200) as usize;
    let recursive = args
        .get("recursive")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let target = check_path_access(raw_path, base_dir, cfg, false).map_err(|e| e.to_string())?;
    if !target.is_dir() {
        return Err(format!("ERROR: '{}' is not a directory.", target.display()));
    }
    let max_depth = if recursive { 6 } else { 1 };
    let mut lines = Vec::new();
    for entry in WalkDir::new(&target)
        .min_depth(1)
        .max_depth(max_depth)
        .into_iter()
        .flatten()
    {
        if lines.len() >= limit {
            lines.push(format!("... (truncated at {limit} entries)"));
            break;
        }
        let kind = if entry.file_type().is_dir() {
            "dir"
        } else {
            "file"
        };
        let rel = entry
            .path()
            .strip_prefix(&target)
            .unwrap_or(entry.path())
            .display();
        lines.push(format!("[{kind:4}] {rel}"));
    }
    Ok(lines.join("\n"))
}

pub fn handle_search_files(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
) -> Result<String, String> {
    let raw_root = args.get("root").and_then(Value::as_str).unwrap_or(".");
    let query = args.get("query").and_then(Value::as_str).unwrap_or("");
    let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
    let root = check_path_access(raw_root, base_dir, cfg, false).map_err(|e| e.to_string())?;
    if query.is_empty() {
        return Err("ERROR: query is required.".to_owned());
    }
    let q_low = query.to_ascii_lowercase();
    let mut hits = Vec::new();
    for entry in WalkDir::new(&root).max_depth(8).into_iter().flatten() {
        if hits.len() >= limit {
            break;
        }
        if !entry.file_type().is_file() {
            continue;
        }
        let p = entry.path();
        if p.to_string_lossy().to_ascii_lowercase().contains(&q_low) {
            hits.push(format!("FILE {}", p.display()));
            continue;
        }
        if let Ok(meta) = entry.metadata()
            && meta.len() <= 512 * 1024
            && let Ok(txt) = fs::read_to_string(p)
        {
            for (idx, line) in txt.lines().enumerate() {
                if line.to_ascii_lowercase().contains(&q_low) {
                    hits.push(format!("{}:{}: {}", p.display(), idx + 1, line.trim()));
                    break;
                }
            }
        }
    }
    if hits.is_empty() {
        Ok("No matches found.".to_owned())
    } else {
        Ok(hits.join("\n"))
    }
}

pub fn handle_delete_path(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    undo: &UndoManager,
    db: &Arc<Mutex<OmniDb>>,
) -> Result<String, String> {
    let raw_path = args.get("path").and_then(Value::as_str).unwrap_or("");
    let target = check_path_access(raw_path, base_dir, cfg, true).map_err(|e| e.to_string())?;
    if !target.exists() {
        return Err(format!(
            "ERROR: Path '{}' does not exist.",
            target.display()
        ));
    }
    if cfg.security.undo_enabled {
        let _ = undo.snapshot(db, "delete_path", &target);
    }
    if target.is_dir() {
        fs::remove_dir_all(&target).map_err(|e| format!("ERROR: {e}"))?;
    } else {
        fs::remove_file(&target).map_err(|e| format!("ERROR: {e}"))?;
    }
    Ok(format!("Deleted {}", target.display()))
}

pub fn handle_move_path(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    undo: &UndoManager,
    db: &Arc<Mutex<OmniDb>>,
) -> Result<String, String> {
    let raw_src = args.get("source").and_then(Value::as_str).unwrap_or("");
    let raw_dst = args
        .get("destination")
        .and_then(Value::as_str)
        .unwrap_or("");
    let src = check_path_access(raw_src, base_dir, cfg, true).map_err(|e| e.to_string())?;
    let dst = check_path_access(raw_dst, base_dir, cfg, false).map_err(|e| e.to_string())?;
    if !src.exists() {
        return Err(format!("ERROR: Source '{}' does not exist.", src.display()));
    }
    if cfg.security.undo_enabled {
        let _ = undo.snapshot(db, "move_path", &src);
    }
    if let Some(p) = dst.parent() {
        let _ = fs::create_dir_all(p);
    }
    fs::rename(&src, &dst).map_err(|e| format!("ERROR: {e}"))?;
    Ok(format!("Moved {} -> {}", src.display(), dst.display()))
}

pub fn handle_read_image(
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
) -> Result<String, String> {
    let raw_path = args.get("path").and_then(Value::as_str).unwrap_or("");
    let target = check_path_access(raw_path, base_dir, cfg, false).map_err(|e| e.to_string())?;
    let bytes = fs::read(&target).map_err(|e| format!("ERROR: {e}"))?;
    if bytes.len() > MAX_IMAGE_BYTES {
        return Err(format!(
            "ERROR: Image size ({} bytes) exceeds 15 MiB cap.",
            bytes.len()
        ));
    }
    let b64 = B64.encode(&bytes);
    Ok(serde_json::json!({
        "path": target.display().to_string(),
        "bytes": bytes.len(),
        "base64": b64,
    })
    .to_string())
}
