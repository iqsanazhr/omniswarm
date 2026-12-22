use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aho_corasick::AhoCorasick;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use rand::RngCore;
use regex::Regex;
use rusqlite::params;
use serde::{Deserialize, Serialize};
use sha1::Sha1;
use sha2::Sha256;
use subtle::ConstantTimeEq;
use thiserror::Error;

use crate::config::{OmniConfig, ScopeMode};
use crate::db::OmniDb;
use crate::tool_registry::{ScopeKind, ToolSource, ToolSpec};

#[cfg(windows)]
use std::os::windows::fs::MetadataExt;

const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;

#[derive(Debug, Error)]
pub enum SecurityError {
    #[error("ERROR: {0}")]
    Denied(String),
    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),
}

pub fn constant_time_eq(a: &str, b: &str) -> bool {
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

// ---------------------------------------------------------------------------
// 3-Layer Path Containment & Live Reparse Guard (Zero Stale Cache)
// ---------------------------------------------------------------------------

const CANONICAL_PROTECTED_FILES_LOWER: &[&str] = &[
    "config.json",
    "config.example.json",
    "tasks.json",
    "profiles.json",
    "prompts.json",
    "templates.json",
    "secret-token.txt",
    "admin-token.txt",
    "admin-totp.txt",
    "agent_rules.md",
    "gemini.md",
    "public-url.txt",
    "omni.db",
    "omni.db-wal",
    "omni.db-shm",
];

const CANONICAL_PROTECTED_DIRS_LOWER: &[&str] = &["approvals", "undo", "logs"];

const SENSITIVE_PARENT_DIRS_LOWER: &[&str] = &[".ssh", ".gnupg", ".aws", "credentials"];

const DANGEROUS_SEGMENTS_LOWER: &[&str] = &[
    "$recycle.bin",
    "recycler",
    "system volume information",
    "appdata",
    "localappdata",
    "programdata",
    "windows",
    "system32",
    "syswow64",
    "boot",
    "efi",
    "recovery",
];

pub fn is_secret_filename(filename: &str) -> bool {
    let low = filename.to_ascii_lowercase();
    if matches!(
        low.as_str(),
        ".env"
            | ".env.local"
            | "id_rsa"
            | "id_ed25519"
            | "id_ecdsa"
            | "credentials"
            | "credential"
            | "secrets"
            | "secret"
            | "secret-token.txt"
            | "admin-token.txt"
            | "admin-totp.txt"
    ) {
        return true;
    }
    if low.starts_with(".env.") && low.ends_with(".local") && low.len() > ".env..local".len() {
        return true;
    }
    if low.starts_with("cookies") && low.ends_with(".json") {
        return true;
    }
    const SECRET_EXTS: &[&str] = &[
        ".pem",
        ".key",
        ".crt",
        ".cert",
        ".pfx",
        ".p12",
        ".kdbx",
        ".1password",
        ".bitwarden",
    ];
    SECRET_EXTS.iter().any(|ext| low.ends_with(ext))
}

fn has_windows_ads(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let start = if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        2
    } else {
        0
    };
    raw[start..].contains(':')
}

fn is_reparse_or_symlink(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return true;
        }
    }
    false
}

fn normalize_lexical(path: &Path) -> Result<PathBuf, SecurityError> {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(SecurityError::Denied(
                    "Path traversal ('..') is not allowed.".to_owned(),
                ));
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    Ok(out)
}

fn check_no_symlinks_along_path(abs_path: &Path) -> Result<(), SecurityError> {
    let mut cur = PathBuf::new();
    for comp in abs_path.components() {
        match comp {
            Component::Prefix(p) => cur.push(p.as_os_str()),
            Component::RootDir => cur.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(SecurityError::Denied(
                    "Path traversal ('..') is not allowed.".to_owned(),
                ));
            }
            Component::Normal(seg) => {
                cur.push(seg);
                match fs::symlink_metadata(&cur) {
                    Ok(meta) => {
                        if is_reparse_or_symlink(&meta) {
                            return Err(SecurityError::Denied(format!(
                                "Symlink or reparse point blocked at '{}'.",
                                cur.display()
                            )));
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        // Remaining components do not exist yet (e.g. new file write target).
                        break;
                    }
                    Err(e) => {
                        return Err(SecurityError::Denied(format!(
                            "Cannot inspect path '{}': {e}",
                            cur.display()
                        )));
                    }
                }
            }
        }
    }
    Ok(())
}

fn normalized_cmp_str(path: &Path) -> String {
    let s = path.to_string_lossy().replace('\\', "/");
    let stripped = s.strip_prefix("//?/").unwrap_or(&s);
    if cfg!(windows) {
        stripped.to_ascii_lowercase()
    } else {
        stripped.to_owned()
    }
}

pub fn path_is_within(candidate: &Path, root: &Path) -> bool {
    let cand_norm = normalized_cmp_str(candidate);
    let root_norm = normalized_cmp_str(root);
    let root_trim = root_norm.trim_end_matches('/');
    if cand_norm == root_trim {
        return true;
    }
    let prefix = format!("{root_trim}/");
    cand_norm.starts_with(&prefix)
}

pub fn check_path_access(
    raw_path: &str,
    base_dir: &Path,
    config: &OmniConfig,
    is_destructive: bool,
) -> Result<PathBuf, SecurityError> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return Err(SecurityError::Denied("Path cannot be empty.".to_owned()));
    }
    if trimmed.contains('\0') {
        return Err(SecurityError::Denied("NUL byte in path.".to_owned()));
    }
    if cfg!(windows) && has_windows_ads(trimmed) {
        return Err(SecurityError::Denied(
            "Windows Alternate Data Streams (':') are blocked.".to_owned(),
        ));
    }

    let raw_p = Path::new(trimmed);
    let abs = if raw_p.is_absolute() {
        normalize_lexical(raw_p)?
    } else {
        let cwd = std::env::current_dir()
            .map_err(|e| SecurityError::Denied(format!("Failed to get cwd: {e}")))?;
        normalize_lexical(&cwd.join(raw_p))?
    };

    check_no_symlinks_along_path(&abs)?;

    let abs_base = normalize_lexical(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());

    // Layer 1: Canonical application runtime protection under base_dir (strict lowercase)
    if path_is_within(&abs, &abs_base)
        && let Ok(rel) = abs.strip_prefix(&abs_base)
    {
        let rel_str = rel
            .to_string_lossy()
            .replace('\\', "/")
            .trim_start_matches('/')
            .to_ascii_lowercase();
        if let Some(first) = rel_str.split('/').next()
            && CANONICAL_PROTECTED_DIRS_LOWER.contains(&first)
        {
            return Err(SecurityError::Denied(format!(
                "Protected runtime directory '{first}' cannot be accessed."
            )));
        }
        if let Some(fname) = abs.file_name().and_then(|n| n.to_str()) {
            let low = fname.to_ascii_lowercase();
            if CANONICAL_PROTECTED_FILES_LOWER.contains(&low.as_str())
                || (low.starts_with("cookies") && low.ends_with(".json"))
            {
                return Err(SecurityError::Denied(format!(
                    "Protected runtime file '{fname}' cannot be accessed."
                )));
            }
        }
    }

    // Bidirectional parent protection for destructive operations
    if is_destructive && path_is_within(&abs_base, &abs) {
        return Err(SecurityError::Denied(
            "Cannot delete or move an ancestor directory of the agent runtime.".to_owned(),
        ));
    }

    // Layer 2: Global secret filenames & sensitive parent directories
    if let Some(fname) = abs.file_name().and_then(|n| n.to_str())
        && is_secret_filename(fname)
    {
        return Err(SecurityError::Denied(format!(
            "Secret or credential file '{fname}' is protected."
        )));
    }
    for comp in abs.components() {
        if let Component::Normal(seg) = comp {
            let low = seg.to_string_lossy().to_ascii_lowercase();
            if SENSITIVE_PARENT_DIRS_LOWER.contains(&low.as_str()) {
                return Err(SecurityError::Denied(format!(
                    "Sensitive directory '{low}' is protected."
                )));
            }
            if DANGEROUS_SEGMENTS_LOWER.contains(&low.as_str()) {
                return Err(SecurityError::Denied(format!(
                    "System/dangerous path segment '{low}' is blocked."
                )));
            }
        }
    }

    // Configured denylist
    for deny in &config.security.path_denylist {
        let d = deny.trim();
        if d.is_empty() {
            continue;
        }
        let deny_p = Path::new(d);
        if path_is_within(&abs, deny_p) {
            return Err(SecurityError::Denied(format!(
                "Path '{}' is blocked by path_denylist ('{d}').",
                abs.display()
            )));
        }
        if is_destructive && path_is_within(deny_p, &abs) {
            return Err(SecurityError::Denied(format!(
                "Cannot delete or move parent of denylisted path '{d}'."
            )));
        }
    }

    // Configured allowlist (if non-empty)
    if !config.security.path_allowlist.is_empty() {
        let allowed = config
            .security
            .path_allowlist
            .iter()
            .any(|a| !a.trim().is_empty() && path_is_within(&abs, Path::new(a.trim())));
        if !allowed {
            return Err(SecurityError::Denied(format!(
                "Path '{}' is outside configured path_allowlist.",
                abs.display()
            )));
        }
    }

    Ok(abs)
}

// ---------------------------------------------------------------------------
// Access Scope Enforcement (Zero Silent Fallthrough)
// ---------------------------------------------------------------------------

pub fn check_access_scope(
    spec: &ToolSpec,
    args: &serde_json::Value,
    config: &OmniConfig,
) -> Result<(), SecurityError> {
    let scope = &config.security.access_scope;
    if scope.mode == ScopeMode::Full {
        return Ok(());
    }

    if spec.source == ToolSource::ExternalMcp || spec.scope_kind == ScopeKind::External {
        if let Some(p) = config.security.tool_policy.get(&spec.name) {
            if *p != crate::config::PolicyAction::Deny {
                return Ok(());
            }
            return Err(SecurityError::Denied(format!(
                "External MCP tool '{}' is denied by tool_policy.",
                spec.name
            )));
        }
        let allowed_by_wildcard = spec
            .external_server_id
            .as_ref()
            .and_then(|sid| config.security.tool_policy.get(&format!("{sid}__*")))
            .is_some_and(|p| *p != crate::config::PolicyAction::Deny);
        if allowed_by_wildcard {
            return Ok(());
        }
        return Err(SecurityError::Denied(format!(
            "External MCP tool '{}' is blocked by access_scope.",
            spec.name
        )));
    }

    match spec.scope_kind {
        ScopeKind::None | ScopeKind::Network => Ok(()),
        ScopeKind::File | ScopeKind::Shell => {
            if matches!(scope.mode, ScopeMode::App) {
                return Err(SecurityError::Denied(format!(
                    "Tool '{}' is blocked in Apps-Only access_scope.",
                    spec.name
                )));
            }
            if scope.allowed_projects.is_empty() {
                return Err(SecurityError::Denied(
                    "Project access_scope is active with no allowed_projects configured. Add allowed folder paths or switch access_scope.mode to 'full' in Admin Dashboard (Log & Pengaturan -> Akses PC & Keamanan) or config.json."
                        .to_owned(),
                ));
            }
            let cwd = std::env::current_dir()
                .map_err(|e| SecurityError::Denied(format!("Failed to get cwd: {e}")))?;
            if spec.path_args.is_empty() {
                // Tools like memory_read/memory_write have no path_args; require explicit project config already verified above.
                return Ok(());
            }
            for arg_name in &spec.path_args {
                let raw = args
                    .get(arg_name)
                    .and_then(|v| v.as_str())
                    .unwrap_or(".")
                    .trim();
                let target = if Path::new(raw).is_absolute() {
                    normalize_lexical(Path::new(raw))?
                } else {
                    normalize_lexical(&cwd.join(raw))?
                };
                let inside = scope
                    .allowed_projects
                    .iter()
                    .any(|p| path_is_within(&target, Path::new(p.trim())));
                if !inside {
                    return Err(SecurityError::Denied(format!(
                        "Path '{}' for argument '{arg_name}' is outside allowed_projects. Add this folder to security.access_scope.allowed_projects or switch mode to 'full' in Admin Dashboard.",
                        target.display()
                    )));
                }
            }
            Ok(())
        }
        ScopeKind::App | ScopeKind::Gui => {
            if matches!(scope.mode, ScopeMode::Project) {
                return Err(SecurityError::Denied(format!(
                    "GUI/App tool '{}' is blocked in Project-Only access_scope. Switch access_scope.mode to 'full' or 'combined' in Admin Dashboard.",
                    spec.name
                )));
            }
            if scope.allowed_apps.is_empty() {
                return Err(SecurityError::Denied(
                    "App access_scope is active with no allowed_apps configured.".to_owned(),
                ));
            }
            let needle = args
                .get("window_title")
                .or_else(|| args.get("title_filter"))
                .or_else(|| args.get("target"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            if needle.is_empty() {
                if scope.restrict_global_gui {
                    return Err(SecurityError::Denied(format!(
                        "Global GUI tool '{}' requires an allowed app target.",
                        spec.name
                    )));
                }
                return Ok(());
            }
            let ok = scope
                .allowed_apps
                .iter()
                .any(|app| needle.contains(&app.trim().to_ascii_lowercase()));
            if !ok {
                return Err(SecurityError::Denied(format!(
                    "App/window '{needle}' is not in allowed_apps."
                )));
            }
            Ok(())
        }
        ScopeKind::External => unreachable!("handled above"),
    }
}

// ---------------------------------------------------------------------------
// Command Denylist Guard
// ---------------------------------------------------------------------------

pub struct CommandGuard {
    patterns: Vec<(String, Regex)>,
}

impl CommandGuard {
    pub fn new(raw_patterns: &[String]) -> Result<Self, regex::Error> {
        let mut patterns = Vec::new();
        for p in raw_patterns {
            let trimmed = p.trim();
            if !trimmed.is_empty() {
                patterns.push((trimmed.to_owned(), Regex::new(trimmed)?));
            }
        }
        Ok(Self { patterns })
    }

    pub fn check(&self, command: &str) -> Result<(), SecurityError> {
        for (raw, re) in &self.patterns {
            if re.is_match(command) {
                return Err(SecurityError::Denied(format!(
                    "Command blocked by security denylist pattern: {raw}"
                )));
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Single-Pass In-Memory Secret Scrubber
// ---------------------------------------------------------------------------

pub struct SecretScrubber {
    tokens_ac: Option<AhoCorasick>,
    patterns: Vec<(&'static str, Regex)>,
}

impl SecretScrubber {
    pub fn new(active_secrets: &[String]) -> Self {
        let filtered: Vec<&str> = active_secrets
            .iter()
            .map(|s| s.trim())
            .filter(|s| s.len() >= 8)
            .collect();
        let tokens_ac = if filtered.is_empty() {
            None
        } else {
            AhoCorasick::new(filtered).ok()
        };

        let patterns = vec![
            (
                "PEM private key",
                Regex::new(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?:[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----)?")
                    .expect("valid pem regex"),
            ),
            (
                "GitHub token",
                Regex::new(r"\b(?:ghp|gho|ghu|ghs)_[A-Za-z0-9]{20,}\b").expect("valid gh regex"),
            ),
            (
                "GitHub PAT",
                Regex::new(r"\bgithub_pat_[A-Za-z0-9_]{22,}\b").expect("valid gh pat regex"),
            ),
            (
                "Google API key",
                Regex::new(r"\bAIza[0-9A-Za-z\-_]{30,}\b").expect("valid google regex"),
            ),
            (
                "OpenAI/sk key",
                Regex::new(r"\bsk-(?:(?:proj|svcacct|admin)-[A-Za-z0-9_-]{20,}|[A-Za-z0-9]{20,})\b")
                    .expect("valid sk regex"),
            ),
        ];

        Self {
            tokens_ac,
            patterns,
        }
    }

    pub fn detect_secret_reason(&self, text: &str) -> Option<String> {
        if text.is_empty() {
            return None;
        }
        if let Some(ac) = &self.tokens_ac
            && ac.find(text).is_some()
        {
            return Some("active runtime secret".to_owned());
        }
        for (label, re) in &self.patterns {
            if re.is_match(text) {
                return Some(format!("{label} pattern"));
            }
        }
        None
    }

    pub fn sanitize(&self, text: &str) -> String {
        if text.is_empty() {
            return String::new();
        }
        let mut out = if let Some(ac) = &self.tokens_ac {
            let matches = ac.find_iter(text).count();
            if matches > 0 {
                let replacements = vec!["[REDACTED]"; ac.patterns_len()];
                ac.replace_all(text, &replacements)
            } else {
                text.to_owned()
            }
        } else {
            text.to_owned()
        };

        for (_, re) in &self.patterns {
            if re.is_match(&out) {
                out = re.replace_all(&out, "[REDACTED]").into_owned();
            }
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Sliding-Window Rate Limiter
// ---------------------------------------------------------------------------

pub struct RateLimiter {
    per_minute: usize,
    per_hour: usize,
    per_day: usize,
    timestamps: Mutex<VecDeque<Instant>>,
}

impl RateLimiter {
    pub fn new(per_minute: usize, per_hour: usize, per_day: usize) -> Self {
        Self {
            per_minute,
            per_hour,
            per_day,
            timestamps: Mutex::new(VecDeque::new()),
        }
    }

    pub fn check(&self) -> Result<(), SecurityError> {
        self.check_at(Instant::now())
    }

    pub fn check_at(&self, now: Instant) -> Result<(), SecurityError> {
        let mut guard = self
            .timestamps
            .lock()
            .map_err(|_| SecurityError::Denied("rate limiter lock poisoned".to_owned()))?;
        let day_ago = now.checked_sub(Duration::from_secs(86_400));
        if let Some(cutoff) = day_ago {
            while let Some(&front) = guard.front() {
                if front < cutoff {
                    guard.pop_front();
                } else {
                    break;
                }
            }
        }
        let min_ago = now.checked_sub(Duration::from_secs(60));
        let hour_ago = now.checked_sub(Duration::from_secs(3600));
        let count_min = match min_ago {
            Some(c) => guard.iter().filter(|&&t| t >= c).count(),
            None => guard.len(),
        };
        let count_hour = match hour_ago {
            Some(c) => guard.iter().filter(|&&t| t >= c).count(),
            None => guard.len(),
        };
        if self.per_minute > 0 && count_min >= self.per_minute {
            return Err(SecurityError::Denied(format!(
                "Rate limit exceeded ({}/min).",
                self.per_minute
            )));
        }
        if self.per_hour > 0 && count_hour >= self.per_hour {
            return Err(SecurityError::Denied(format!(
                "Rate limit exceeded ({}/hour).",
                self.per_hour
            )));
        }
        if self.per_day > 0 && guard.len() >= self.per_day {
            return Err(SecurityError::Denied(format!(
                "Rate limit exceeded ({}/day).",
                self.per_day
            )));
        }
        guard.push_back(now);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// RFC 6238 TOTP (Base32 + HMAC-SHA1)
// ---------------------------------------------------------------------------

pub mod totp {
    use super::*;

    type HmacSha1 = Hmac<Sha1>;
    const B32_ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

    pub fn generate_secret() -> String {
        let mut raw = [0u8; 20];
        rand::thread_rng().fill_bytes(&mut raw);
        base32_encode(&raw)
    }

    pub fn base32_encode(data: &[u8]) -> String {
        let mut out = String::with_capacity((data.len() * 8).div_ceil(5));
        let mut buf: u32 = 0;
        let mut bits: u8 = 0;
        for &b in data {
            buf = (buf << 8) | u32::from(b);
            bits += 8;
            while bits >= 5 {
                bits -= 5;
                let idx = ((buf >> bits) & 0x1F) as usize;
                out.push(B32_ALPHABET[idx] as char);
            }
        }
        if bits > 0 {
            let idx = ((buf << (5 - bits)) & 0x1F) as usize;
            out.push(B32_ALPHABET[idx] as char);
        }
        out
    }

    pub fn base32_decode(input: &str) -> Result<Vec<u8>, SecurityError> {
        let mut out = Vec::new();
        let mut buf: u32 = 0;
        let mut bits: u8 = 0;
        for ch in input.bytes() {
            if ch == b'=' || ch.is_ascii_whitespace() {
                continue;
            }
            let val = match ch.to_ascii_uppercase() {
                b'A'..=b'Z' => ch.to_ascii_uppercase() - b'A',
                b'2'..=b'7' => 26 + (ch - b'2'),
                _ => {
                    return Err(SecurityError::Denied(
                        "invalid base32 TOTP secret".to_owned(),
                    ));
                }
            };
            buf = (buf << 5) | u32::from(val);
            bits += 5;
            if bits >= 8 {
                bits -= 8;
                out.push(((buf >> bits) & 0xFF) as u8);
            }
        }
        Ok(out)
    }

    pub fn code_at(secret_b32: &str, unix_secs: u64) -> Result<String, SecurityError> {
        let key = base32_decode(secret_b32)?;
        let counter = unix_secs / 30;
        let msg = counter.to_be_bytes();
        let mut mac = HmacSha1::new_from_slice(&key)
            .map_err(|_| SecurityError::Denied("invalid HMAC key".to_owned()))?;
        mac.update(&msg);
        let digest = mac.finalize().into_bytes();
        let offset = (digest[19] & 0x0F) as usize;
        let bin = ((u32::from(digest[offset]) & 0x7F) << 24)
            | (u32::from(digest[offset + 1]) << 16)
            | (u32::from(digest[offset + 2]) << 8)
            | u32::from(digest[offset + 3]);
        Ok(format!("{:06}", bin % 1_000_000))
    }

    pub fn verify_at(secret_b32: &str, code: &str, unix_secs: u64, window: i64) -> bool {
        let clean: String = code.chars().filter(|c| !c.is_whitespace()).collect();
        if clean.len() != 6 || !clean.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        for delta in -window..=window {
            let shifted = (unix_secs as i64) + delta * 30;
            if shifted < 0 {
                continue;
            }
            if let Ok(expected) = code_at(secret_b32, shifted as u64)
                && constant_time_eq(&clean, &expected)
            {
                return true;
            }
        }
        false
    }

    pub fn otpauth_uri(secret_b32: &str, account: &str, issuer: &str) -> String {
        format!(
            "otpauth://totp/{issuer}:{account}?secret={secret_b32}&issuer={issuer}&digits=6&period=30"
        )
    }
}

// ---------------------------------------------------------------------------
// Two-Phase SQLite Approval Store (Fixes pending_ticket Dead-End)
// ---------------------------------------------------------------------------

pub struct ApprovalStore;

impl ApprovalStore {
    pub fn create_pending(
        db: &OmniDb,
        id: &str,
        tool_name: &str,
        args_json: &str,
        risk_tier: &str,
        now_ts: i64,
        ttl_secs: i64,
    ) -> Result<(), SecurityError> {
        db.conn().execute(
            "INSERT INTO approvals (id, tool_name, args_json, risk_tier, status, created_at, expires_at)
             VALUES (?1, ?2, ?3, ?4, 'pending', ?5, ?6)",
            params![id, tool_name, args_json, risk_tier, now_ts, now_ts + ttl_secs.max(1)],
        )?;
        Ok(())
    }

    pub fn mark_pending_ticket(
        db: &OmniDb,
        id: &str,
        ticket_ttl_secs: i64,
        now_ts: i64,
    ) -> Result<bool, SecurityError> {
        let changed = db.conn().execute(
            "UPDATE approvals
             SET status = 'pending_ticket', expires_at = ?2
             WHERE id = ?1 AND status = 'pending'",
            params![id, now_ts + ticket_ttl_secs.max(30)],
        )?;
        Ok(changed > 0)
    }

    pub fn decide(
        db: &OmniDb,
        id: &str,
        approve: bool,
        actor: &str,
        now_ts: i64,
    ) -> Result<bool, SecurityError> {
        let new_status = if approve { "approved" } else { "denied" };
        let changed = db.conn().execute(
            "UPDATE approvals
             SET status = ?2, decided_at = ?3, decision_by = ?4
             WHERE id = ?1 AND status IN ('pending', 'pending_ticket') AND expires_at >= ?3",
            params![id, new_status, now_ts, actor],
        )?;
        Ok(changed > 0)
    }

    pub fn consume_approved_ticket(
        db: &OmniDb,
        id: &str,
        tool_name: &str,
        args_json: &str,
        now_ts: i64,
    ) -> Result<bool, SecurityError> {
        let changed = db.conn().execute(
            "UPDATE approvals
             SET status = 'consumed'
             WHERE id = ?1 AND tool_name = ?2 AND args_json = ?3
               AND status = 'approved' AND expires_at >= ?4",
            params![id, tool_name, args_json, now_ts],
        )?;
        Ok(changed > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_registry::ToolRegistry;

    #[test]
    fn test_path_containment_fixes_uppercase_agent_rules_and_ads() {
        let mut base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("omni_sec_test_{}", std::process::id()));
        if !base.exists() {
            fs::create_dir_all(&base).expect("create temp base");
        }

        let mut cfg = OmniConfig::default();
        cfg.security.path_denylist.clear();

        // P0 bug fix: uppercase AGENT_RULES.md & GEMINI.md MUST be blocked under base_dir
        let rules_p = base.join("AGENT_RULES.md").to_string_lossy().into_owned();
        assert!(check_path_access(&rules_p, &base, &cfg, false).is_err());

        let gemini_p = base.join("GEMINI.md").to_string_lossy().into_owned();
        assert!(check_path_access(&gemini_p, &base, &cfg, false).is_err());

        // Layer 2 secret pattern
        let env_p = base
            .join(".env.production.local")
            .to_string_lossy()
            .into_owned();
        assert!(check_path_access(&env_p, &base, &cfg, false).is_err());

        // Traversal
        let trav = format!("{}\\..\\evil.txt", base.display());
        assert!(check_path_access(&trav, &base, &cfg, false).is_err());

        // Dangerous OS segment (AppData) must be blocked
        let appdata_p = "C:\\Users\\demo\\AppData\\Local\\test.txt";
        assert!(check_path_access(appdata_p, &base, &cfg, false).is_err());

        // Normal safe file under base_dir works
        let ok_p = base.join("notes.txt").to_string_lossy().into_owned();
        assert!(check_path_access(&ok_p, &base, &cfg, false).is_ok());

        #[cfg(windows)]
        {
            let ads = format!("{}\\notes.txt:hidden", base.display());
            assert!(check_path_access(&ads, &base, &cfg, false).is_err());
        }

        let _ = fs::remove_dir_all(&base);
        base.clear();
    }

    #[test]
    fn test_access_scope_no_silent_fallthrough() {
        let reg = ToolRegistry::new();
        let cfg = OmniConfig::default(); // Project scope, allowed_projects empty

        let ext = crate::tool_registry::ToolSpec {
            name: "blender__run".to_owned(),
            category: "External".to_owned(),
            description: String::new(),
            risk_tier: crate::tool_registry::RiskTier::Mutating,
            scope_kind: ScopeKind::External,
            path_args: vec![],
            mutates_state: true,
            source: ToolSource::ExternalMcp,
            external_server_id: Some("blender".to_owned()),
            read_only_hint: false,
            destructive_hint: false,
            idempotent_hint: false,
            open_world_hint: false,
            enabled: true,
            input_schema: None,
        };
        assert!(check_access_scope(&ext, &serde_json::json!({}), &cfg).is_err());

        let mem_w = reg.get("memory_write").expect("memory_write");
        assert!(check_access_scope(&mem_w, &serde_json::json!({}), &cfg).is_err());
    }

    #[test]
    fn test_secret_scrubber_and_rate_limiter() {
        let scrubber = SecretScrubber::new(&["super-secret-token-123".to_owned()]);
        let raw = format!(
            "tok=super-secret-token-123 key={}SyDummyKeyValue12345678901234567890",
            "AIza"
        );
        let raw = raw.as_str();
        assert!(scrubber.detect_secret_reason(raw).is_some());
        let cleaned = scrubber.sanitize(raw);
        assert!(!cleaned.contains("super-secret-token-123"));
        assert!(!cleaned.contains("AIzaSyDummy"));
        assert_eq!(cleaned, "tok=[REDACTED] key=[REDACTED]");

        let rl = RateLimiter::new(2, 10, 100);
        let t0 = Instant::now();
        assert!(rl.check_at(t0).is_ok());
        assert!(rl.check_at(t0 + Duration::from_secs(1)).is_ok());
        assert!(rl.check_at(t0 + Duration::from_secs(2)).is_err());
        assert!(rl.check_at(t0 + Duration::from_secs(62)).is_ok());
    }

    #[test]
    fn test_totp_rfc6238_vector() {
        // RFC 6238 SHA1 test vector: secret "12345678901234567890" -> Base32 "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"
        // At t = 59 -> 8-digit 94287082, 6-digit = 287082
        let secret = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ";
        let code = totp::code_at(secret, 59).expect("totp code");
        assert_eq!(code, "287082");
        assert!(totp::verify_at(secret, "287082", 59, 1));
        assert!(!totp::verify_at(secret, "000000", 59, 1));
    }

    #[test]
    fn test_two_phase_pending_ticket_approval_and_single_use_consume() {
        let db = OmniDb::open_in_memory().expect("db");
        ApprovalStore::create_pending(
            &db,
            "appr-1",
            "write_file",
            r#"{"path":"a.txt"}"#,
            "mutating",
            100,
            8,
        )
        .expect("create pending");
        assert!(ApprovalStore::mark_pending_ticket(&db, "appr-1", 300, 108).expect("ticket"));
        assert!(ApprovalStore::decide(&db, "appr-1", true, "admin", 120).expect("decide ticket"));
        assert!(
            ApprovalStore::consume_approved_ticket(
                &db,
                "appr-1",
                "write_file",
                r#"{"path":"a.txt"}"#,
                125
            )
            .expect("consume")
        );
        // Replay must fail
        assert!(
            !ApprovalStore::consume_approved_ticket(
                &db,
                "appr-1",
                "write_file",
                r#"{"path":"a.txt"}"#,
                126
            )
            .expect("replay fails")
        );
    }

    #[test]
    fn test_external_mcp_wildcard_access_scope() {
        let reg = ToolRegistry::new();
        reg.register_external_tools(
            "rea",
            &[crate::tool_registry::ExternalToolInput {
                name: "inspect".to_owned(),
                description: "Inspect".to_owned(),
                read_only_hint: true,
                input_schema: None,
                ..Default::default()
            }],
        );
        let spec = reg.get("rea__inspect").expect("rea__inspect");
        let mut cfg = OmniConfig::default();
        assert!(check_access_scope(&spec, &serde_json::json!({}), &cfg).is_err());

        cfg.security
            .tool_policy
            .insert("rea__*".to_owned(), crate::config::PolicyAction::Allow);
        assert!(check_access_scope(&spec, &serde_json::json!({}), &cfg).is_ok());

        // Explicit allow overrides wildcard deny
        cfg.security
            .tool_policy
            .insert("rea__*".to_owned(), crate::config::PolicyAction::Deny);
        assert!(check_access_scope(&spec, &serde_json::json!({}), &cfg).is_err());
        cfg.security
            .tool_policy
            .insert("rea__inspect".to_owned(), crate::config::PolicyAction::Allow);
        assert!(check_access_scope(&spec, &serde_json::json!({}), &cfg).is_ok());
    }

    #[test]
    fn test_full_scope_allows_user_folder_but_protects_os_and_secrets() {
        let mut base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("omni_full_scope_test_{}", std::process::id()));
        if !base.exists() {
            fs::create_dir_all(&base).expect("create temp base");
        }
        let reg = ToolRegistry::new();
        let ls = reg.get("list_directory").expect("list_directory");
        let mut cfg = OmniConfig::default();
        cfg.security.access_scope.mode = ScopeMode::Full;

        let target_str = base.to_string_lossy().into_owned();
        assert!(check_access_scope(&ls, &serde_json::json!({"path": target_str}), &cfg).is_ok());
        assert!(check_path_access(&target_str, &base, &cfg, false).is_ok());

        // OS and secret boundaries remain strictly blocked under Full mode
        assert!(check_path_access("C:\\Windows\\win.ini", &base, &cfg, false).is_err());
        assert!(check_path_access("C:\\Program Files\\test.txt", &base, &cfg, false).is_err());
        assert!(check_path_access("C:\\Users\\demo\\AppData\\Local\\x.txt", &base, &cfg, false).is_err());
        assert!(check_path_access(&base.join(".env").to_string_lossy(), &base, &cfg, false).is_err());
        assert!(check_path_access(&base.join("admin-token.txt").to_string_lossy(), &base, &cfg, false).is_err());
        assert!(check_path_access(&base.join("cookies.json").to_string_lossy(), &base, &cfg, false).is_err());

        let _ = fs::remove_dir_all(&base);
        base.clear();
    }

    #[test]
    fn test_mcp_ttl_token_roundtrip_expiry_scope_and_ip() {
        let secret = "super-master-secret-token";
        let now = 1_700_000_000u64;

        let tok = issue_mcp_ttl_token_at(
            secret,
            1800,
            McpTokenScope::ReadOnly,
            Some("203.0.113.10".to_owned()),
            now,
        )
        .expect("issue token");
        assert!(tok.starts_with("omni1."));

        // Valid within TTL & matching IP
        let claims = verify_mcp_ttl_token_at(secret, &tok, Some("203.0.113.10"), now + 60)
            .expect("verify ok");
        assert_eq!(claims.scope, McpTokenScope::ReadOnly);
        assert_eq!(claims.exp, now + 1800);
        assert_eq!(claims.ip.as_deref(), Some("203.0.113.10"));

        // Mismatched IP rejected
        assert!(verify_mcp_ttl_token_at(secret, &tok, Some("198.51.100.7"), now + 60).is_err());
        // Missing IP rejected when bound
        assert!(verify_mcp_ttl_token_at(secret, &tok, None, now + 60).is_err());
        // Expired token rejected
        assert!(verify_mcp_ttl_token_at(secret, &tok, Some("203.0.113.10"), now + 1801).is_err());
        // Wrong secret rejected
        assert!(verify_mcp_ttl_token_at("wrong", &tok, Some("203.0.113.10"), now + 60).is_err());
        // Tampered payload rejected
        let parts: Vec<&str> = tok.split('.').collect();
        let tampered = format!("{}.{}.{}", parts[0], parts[1], "AAAA");
        assert!(verify_mcp_ttl_token_at(secret, &tampered, Some("203.0.113.10"), now + 60).is_err());

        // TTL parsing
        assert_eq!(parse_ttl_spec("30m").unwrap(), 1800);
        assert_eq!(parse_ttl_spec("2h").unwrap(), 7200);
        assert_eq!(parse_ttl_spec("90s").unwrap(), 90);
        assert_eq!(parse_ttl_spec("1d").unwrap(), 86400);
        assert_eq!(parse_ttl_spec("120").unwrap(), 120);
        assert!(parse_ttl_spec("0m").is_err());
        assert!(parse_ttl_spec("abc").is_err());
    }

    #[test]
    fn test_fail2ban_sliding_window_ban_unban_and_cap() {
        let store = Fail2BanStore::new();
        let base = 1_700_000_000u64;

        for i in 0..4 {
            assert!(!store.record_failure_at("198.51.100.1", base + i * 10));
            assert!(!store.is_banned_at("198.51.100.1", base + i * 10));
        }
        // 5th failure within 5 minutes triggers 15-minute ban
        assert!(store.record_failure_at("198.51.100.1", base + 40));
        assert!(store.is_banned_at("198.51.100.1", base + 41));
        assert!(store.is_banned_at("198.51.100.1", base + 40 + 899));
        // Expires after 15 minutes
        assert!(!store.is_banned_at("198.51.100.1", base + 40 + 901));

        // Explicit unban clears immediately
        assert!(!store.record_failure_at("198.51.100.2", base));
        for i in 1..5 {
            store.record_failure_at("198.51.100.2", base + i);
        }
        assert!(store.is_banned_at("198.51.100.2", base + 10));
        assert!(store.clear_ip("198.51.100.2"));
        assert!(!store.is_banned_at("198.51.100.2", base + 10));

        // Bounded capacity <= 4096
        let cap_store = Fail2BanStore::with_params(5, 300, 900, 8);
        for i in 0..20 {
            cap_store.record_failure_at(&format!("10.0.0.{i}"), base + i as u64);
        }
        assert!(cap_store.tracked_count() <= 8);
    }
}

// ---------------------------------------------------------------------------
// Stateless HMAC-SHA256 TTL MCP Tokens (FR-4.1: omni1.<b64url_json>.<b64url_sig>)
// ---------------------------------------------------------------------------

type HmacSha256 = Hmac<Sha256>;

pub const MCP_TTL_TOKEN_PREFIX: &str = "omni1.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum McpTokenScope {
    Full,
    ReadOnly,
}

impl McpTokenScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::ReadOnly => "readonly",
        }
    }

    pub fn parse_str(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "full" => Ok(Self::Full),
            "readonly" | "read_only" | "ro" => Ok(Self::ReadOnly),
            other => Err(format!(
                "invalid scope '{other}'; expected 'full' or 'readonly'"
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct McpTokenClaims {
    pub exp: u64,
    pub scope: McpTokenScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
}

fn unix_now_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn parse_ttl_spec(raw: &str) -> Result<u64, String> {
    let s = raw.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Err("TTL cannot be empty".to_owned());
    }
    let (num_str, mult) = if let Some(v) = s.strip_suffix('s') {
        (v, 1u64)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60u64)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3_600u64)
    } else if let Some(v) = s.strip_suffix('d') {
        (v, 86_400u64)
    } else {
        (s.as_str(), 1u64)
    };
    let n = num_str
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("invalid TTL '{raw}'; examples: 30m, 2h, 90s, 1d"))?;
    if n == 0 {
        return Err("TTL must be greater than zero".to_owned());
    }
    n.checked_mul(mult)
        .ok_or_else(|| "TTL overflow".to_owned())
}

fn sign_mcp_payload(master_secret: &str, payload_b64: &str) -> Result<String, SecurityError> {
    let mut mac = HmacSha256::new_from_slice(master_secret.as_bytes())
        .map_err(|_| SecurityError::Denied("invalid HMAC secret".to_owned()))?;
    mac.update(b"omni1.");
    mac.update(payload_b64.as_bytes());
    let sig = mac.finalize().into_bytes();
    Ok(URL_SAFE_NO_PAD.encode(sig))
}

pub fn issue_mcp_ttl_token(
    master_secret: &str,
    ttl_secs: u64,
    scope: McpTokenScope,
    ip: Option<String>,
) -> Result<String, SecurityError> {
    issue_mcp_ttl_token_at(master_secret, ttl_secs, scope, ip, unix_now_u64())
}

pub fn issue_mcp_ttl_token_at(
    master_secret: &str,
    ttl_secs: u64,
    scope: McpTokenScope,
    ip: Option<String>,
    now_unix: u64,
) -> Result<String, SecurityError> {
    if master_secret.trim().is_empty() {
        return Err(SecurityError::Denied(
            "cannot issue TTL token with empty master secret".to_owned(),
        ));
    }
    if ttl_secs == 0 {
        return Err(SecurityError::Denied(
            "TTL must be greater than zero".to_owned(),
        ));
    }
    let clean_ip = ip
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let claims = McpTokenClaims {
        exp: now_unix.saturating_add(ttl_secs),
        scope,
        ip: clean_ip,
    };
    let json_bytes = serde_json::to_vec(&claims)
        .map_err(|e| SecurityError::Denied(format!("token serialize error: {e}")))?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(json_bytes);
    let sig_b64 = sign_mcp_payload(master_secret, &payload_b64)?;
    Ok(format!("{MCP_TTL_TOKEN_PREFIX}{payload_b64}.{sig_b64}"))
}

pub fn verify_mcp_ttl_token(
    master_secret: &str,
    token: &str,
    client_ip: Option<&str>,
) -> Result<McpTokenClaims, SecurityError> {
    verify_mcp_ttl_token_at(master_secret, token, client_ip, unix_now_u64())
}

pub fn verify_mcp_ttl_token_at(
    master_secret: &str,
    token: &str,
    client_ip: Option<&str>,
    now_unix: u64,
) -> Result<McpTokenClaims, SecurityError> {
    let rest = token
        .trim()
        .strip_prefix(MCP_TTL_TOKEN_PREFIX)
        .ok_or_else(|| SecurityError::Denied("not an omni1 TTL token".to_owned()))?;
    let (payload_b64, sig_b64) = rest
        .split_once('.')
        .ok_or_else(|| SecurityError::Denied("malformed omni1 token".to_owned()))?;
    if payload_b64.is_empty() || sig_b64.is_empty() || sig_b64.contains('.') {
        return Err(SecurityError::Denied("malformed omni1 token segments".to_owned()));
    }
    let expected_sig = sign_mcp_payload(master_secret, payload_b64)?;
    if !constant_time_eq(sig_b64, &expected_sig) {
        return Err(SecurityError::Denied("invalid omni1 token signature".to_owned()));
    }
    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| SecurityError::Denied("invalid omni1 base64 payload".to_owned()))?;
    let claims: McpTokenClaims = serde_json::from_slice(&payload_bytes)
        .map_err(|_| SecurityError::Denied("invalid omni1 JSON claims".to_owned()))?;
    if claims.exp <= now_unix {
        return Err(SecurityError::Denied("omni1 token expired".to_owned()));
    }
    if let Some(ref bound_ip) = claims.ip {
        let Some(actual_ip) = client_ip else {
            return Err(SecurityError::Denied(
                "omni1 token requires bound client IP".to_owned(),
            ));
        };
        if !constant_time_eq(bound_ip.trim(), actual_ip.trim()) {
            return Err(SecurityError::Denied(
                "omni1 token client IP mismatch".to_owned(),
            ));
        }
    }
    Ok(claims)
}

// ---------------------------------------------------------------------------
// Fail2Ban Sliding Window Store (FR-4.3: 5 fails / 5m -> 15m ban, max 4096 IPs)
// ---------------------------------------------------------------------------

pub const DEFAULT_F2B_MAX_FAILS: usize = 5;
pub const DEFAULT_F2B_WINDOW_SECS: u64 = 300;
pub const DEFAULT_F2B_BAN_SECS: u64 = 900;
pub const DEFAULT_F2B_MAX_ENTRIES: usize = 4096;

#[derive(Debug, Clone)]
struct IpTrack {
    fails: VecDeque<u64>,
    banned_until: Option<u64>,
    last_seen: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Fail2BanEntry {
    pub ip: String,
    pub fails_in_window: usize,
    pub banned: bool,
    pub banned_until_epoch: Option<u64>,
    pub remaining_ban_secs: u64,
}

pub struct Fail2BanStore {
    max_fails: usize,
    window_secs: u64,
    ban_secs: u64,
    max_entries: usize,
    entries: Mutex<HashMap<String, IpTrack>>,
}

impl Default for Fail2BanStore {
    fn default() -> Self {
        Self::new()
    }
}

impl Fail2BanStore {
    pub fn new() -> Self {
        Self::with_params(
            DEFAULT_F2B_MAX_FAILS,
            DEFAULT_F2B_WINDOW_SECS,
            DEFAULT_F2B_BAN_SECS,
            DEFAULT_F2B_MAX_ENTRIES,
        )
    }

    pub fn with_params(
        max_fails: usize,
        window_secs: u64,
        ban_secs: u64,
        max_entries: usize,
    ) -> Self {
        Self {
            max_fails: max_fails.max(1),
            window_secs: window_secs.max(1),
            ban_secs: ban_secs.max(1),
            max_entries: max_entries.max(1),
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_banned(&self, ip: &str) -> bool {
        self.is_banned_at(ip, unix_now_u64())
    }

    pub fn is_banned_at(&self, ip: &str, now_unix: u64) -> bool {
        let Ok(mut guard) = self.entries.lock() else {
            return false;
        };
        if let Some(track) = guard.get_mut(ip)
            && let Some(until) = track.banned_until
        {
            if now_unix < until {
                return true;
            }
            track.banned_until = None;
        }
        false
    }

    /// Record an auth or unknown-path failure. Returns `true` if the IP is now banned.
    pub fn record_failure(&self, ip: &str) -> bool {
        self.record_failure_at(ip, unix_now_u64())
    }

    pub fn record_failure_at(&self, ip: &str, now_unix: u64) -> bool {
        let Ok(mut guard) = self.entries.lock() else {
            return false;
        };
        let cutoff = now_unix.saturating_sub(self.window_secs);

        // Enforce max_entries cap before inserting a brand new IP
        if !guard.contains_key(ip) && guard.len() >= self.max_entries {
            guard.retain(|_, tr| {
                let still_banned = tr.banned_until.is_some_and(|u| u > now_unix);
                let has_recent = tr.fails.back().is_some_and(|&t| t >= cutoff);
                still_banned || has_recent
            });
            while guard.len() >= self.max_entries {
                if let Some(oldest_key) = guard
                    .iter()
                    .min_by_key(|(_, tr)| tr.last_seen)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest_key);
                } else {
                    break;
                }
            }
        }

        let track = guard.entry(ip.to_owned()).or_insert_with(|| IpTrack {
            fails: VecDeque::new(),
            banned_until: None,
            last_seen: now_unix,
        });
        track.last_seen = now_unix;
        while let Some(&front) = track.fails.front() {
            if front < cutoff {
                track.fails.pop_front();
            } else {
                break;
            }
        }
        track.fails.push_back(now_unix);
        if track.fails.len() >= self.max_fails {
            track.banned_until = Some(now_unix.saturating_add(self.ban_secs));
            track.fails.clear();
            return true;
        }
        track.banned_until.is_some_and(|u| now_unix < u)
    }

    pub fn clear_ip(&self, ip: &str) -> bool {
        let Ok(mut guard) = self.entries.lock() else {
            return false;
        };
        guard.remove(ip).is_some()
    }

    pub fn clear_all(&self) -> usize {
        let Ok(mut guard) = self.entries.lock() else {
            return 0;
        };
        let count = guard.len();
        guard.clear();
        count
    }

    pub fn tracked_count(&self) -> usize {
        self.entries.lock().map(|g| g.len()).unwrap_or(0)
    }

    pub fn list_entries(&self) -> Vec<Fail2BanEntry> {
        let now = unix_now_u64();
        let cutoff = now.saturating_sub(self.window_secs);
        let Ok(mut guard) = self.entries.lock() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (ip, tr) in guard.iter_mut() {
            while let Some(&front) = tr.fails.front() {
                if front < cutoff {
                    tr.fails.pop_front();
                } else {
                    break;
                }
            }
            let (banned, until, rem) = match tr.banned_until {
                Some(u) if u > now => (true, Some(u), u - now),
                _ => {
                    tr.banned_until = None;
                    (false, None, 0)
                }
            };
            if banned || !tr.fails.is_empty() {
                out.push(Fail2BanEntry {
                    ip: ip.clone(),
                    fails_in_window: tr.fails.len(),
                    banned,
                    banned_until_epoch: until,
                    remaining_ban_secs: rem,
                });
            }
        }
        out.sort_by(|a, b| b.banned.cmp(&a.banned).then_with(|| a.ip.cmp(&b.ip)));
        out
    }
}
