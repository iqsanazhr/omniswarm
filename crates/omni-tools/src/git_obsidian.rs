use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use omni_core::OmniDb;
use omni_core::config::OmniConfig;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::security::check_path_access;
use serde_json::Value;
use walkdir::WalkDir;

use crate::undo::UndoManager;

fn run_git(repo: &Path, args: &[&str]) -> Result<String, String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .map_err(|e| format!("ERROR: failed to execute git: {e}"))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    if out.status.success() {
        Ok(if stdout.trim().is_empty() {
            stderr.trim().to_owned()
        } else {
            stdout.trim().to_owned()
        })
    } else {
        Err(format!(
            "ERROR: git exited {}: {}",
            out.status,
            stderr.trim()
        ))
    }
}

pub fn handle_git(
    tool_name: &str,
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
) -> Result<String, String> {
    let raw_repo = args.get("repo_path").and_then(Value::as_str).unwrap_or(".");
    let repo = check_path_access(raw_repo, base_dir, cfg, false).map_err(|e| e.to_string())?;
    match tool_name {
        "git_status" => run_git(&repo, &["status", "--short", "--branch"]),
        "git_diff" => {
            if let Some(p) = args.get("path").and_then(Value::as_str)
                && !p.trim().is_empty()
            {
                let _ = check_path_access(p, base_dir, cfg, false).map_err(|e| e.to_string())?;
                return run_git(&repo, &["diff", "--", p.trim()]);
            }
            run_git(&repo, &["diff"])
        }
        "git_branch" => {
            let name = args
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let create = args.get("create").and_then(Value::as_bool).unwrap_or(false);
            if name.is_empty() {
                run_git(&repo, &["branch", "--list"])
            } else if name.starts_with('-') {
                Err("ERROR: Branch name cannot start with '-'.".to_owned())
            } else if create {
                run_git(&repo, &["checkout", "-b", name])
            } else {
                // Use `--` separator to prevent flag injection!
                run_git(&repo, &["checkout", "--", name])
            }
        }
        "git_commit" => {
            let msg = args
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if msg.is_empty() {
                return Err("ERROR: Commit message cannot be empty.".to_owned());
            }
            run_git(&repo, &["commit", "-m", msg])
        }
        _ => Err(format!("ERROR: unknown git tool '{tool_name}'")),
    }
}

fn resolve_vault_path(
    rel_path: &str,
    base_dir: &Path,
    cfg: &OmniConfig,
) -> Result<PathBuf, String> {
    let vault_raw = cfg.features.obsidian_vault_dir.trim();
    if vault_raw.is_empty() {
        return Err("ERROR: features.obsidian_vault_dir is not configured.".to_owned());
    }
    let vault = check_path_access(vault_raw, base_dir, cfg, false).map_err(|e| e.to_string())?;
    let clean_rel = rel_path.trim().trim_start_matches(['/', '\\']);
    let joined = if clean_rel.is_empty() {
        vault.clone()
    } else {
        vault.join(clean_rel)
    };
    let checked = check_path_access(&joined.to_string_lossy(), base_dir, cfg, false)
        .map_err(|e| e.to_string())?;
    if !omni_core::security::path_is_within(&checked, &vault) {
        return Err("ERROR: Obsidian path escapes configured vault.".to_owned());
    }
    Ok(checked)
}

pub fn handle_obsidian(
    tool_name: &str,
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    undo: &UndoManager,
    db: &Arc<Mutex<OmniDb>>,
) -> Result<String, String> {
    match tool_name {
        "obsidian_list" => {
            let rel = args.get("path").and_then(Value::as_str).unwrap_or("");
            let dir = resolve_vault_path(rel, base_dir, cfg)?;
            let mut out = Vec::new();
            for entry in WalkDir::new(&dir).max_depth(4).into_iter().flatten() {
                if out.len() >= 200 {
                    break;
                }
                if entry.file_type().is_file() {
                    let r = entry.path().strip_prefix(&dir).unwrap_or(entry.path());
                    out.push(r.display().to_string());
                }
            }
            Ok(out.join("\n"))
        }
        "obsidian_search" => {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            if query.is_empty() {
                return Err("ERROR: query is required.".to_owned());
            }
            let vault = resolve_vault_path("", base_dir, cfg)?;
            let mut hits = Vec::new();
            for entry in WalkDir::new(&vault).max_depth(6).into_iter().flatten() {
                if hits.len() >= 40 {
                    break;
                }
                if entry.file_type().is_file()
                    && entry.path().extension().and_then(|e| e.to_str()) == Some("md")
                    && let Ok(txt) = fs::read_to_string(entry.path())
                    && txt.to_ascii_lowercase().contains(&query)
                {
                    let rel = entry.path().strip_prefix(&vault).unwrap_or(entry.path());
                    hits.push(rel.display().to_string());
                }
            }
            Ok(hits.join("\n"))
        }
        "obsidian_read" => {
            let rel = args.get("path").and_then(Value::as_str).unwrap_or("");
            let target = resolve_vault_path(rel, base_dir, cfg)?;
            fs::read_to_string(&target).map_err(|e| format!("ERROR: {e}"))
        }
        "obsidian_write" => {
            let rel = args.get("path").and_then(Value::as_str).unwrap_or("");
            let content = args.get("content").and_then(Value::as_str).unwrap_or("");
            let target = resolve_vault_path(rel, base_dir, cfg)?;
            if cfg.security.undo_enabled {
                let _ = undo.snapshot(db, "obsidian_write", &target);
            }
            let n = atomic_write_text(
                &target,
                content,
                false,
                true,
                NewlineMode::Preserve,
                cfg.server.max_write_bytes,
            )
            .map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!(
                "Wrote {n} bytes to Obsidian note {}",
                target.display()
            ))
        }
        _ => Err(format!("ERROR: unknown obsidian tool '{tool_name}'")),
    }
}
