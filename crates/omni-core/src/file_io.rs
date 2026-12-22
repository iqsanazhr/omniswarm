use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::thread;
use std::time::Duration;

use regex::Regex;
use thiserror::Error;
use url::Url;
use uuid::Uuid;

use crate::config::OmniConfig;
use crate::security::SecretScrubber;

const FORBIDDEN_PLACEHOLDER_KEYWORDS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "KEY",
    "AUTH",
    "COOKIE",
    "CREDENTIAL",
    "TOTP",
];

#[derive(Debug, Error)]
pub enum FileIoError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Validation(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewlineMode {
    Preserve,
    Lf,
    Crlf,
}

pub fn atomic_write_bytes(
    path: &Path,
    data: &[u8],
    make_parents: bool,
    max_bytes: usize,
) -> Result<usize, FileIoError> {
    if data.len() > max_bytes {
        return Err(FileIoError::Validation(format!(
            "Payload ({} bytes) exceeds max_write_bytes ({max_bytes} bytes).",
            data.len()
        )));
    }
    if path.is_dir() {
        return Err(FileIoError::Validation(format!(
            "Target path is a directory: {}",
            path.display()
        )));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if make_parents {
        fs::create_dir_all(parent)?;
    }
    let fname = path.file_name().and_then(|n| n.to_str()).unwrap_or("file");
    let tmp_path = parent.join(format!(".{fname}.{}.tmp", Uuid::new_v4().simple()));

    let write_res = (|| -> Result<(), std::io::Error> {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)?;
        f.write_all(data)?;
        f.sync_all()?;
        Ok(())
    })();

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(FileIoError::Io(e));
    }

    let mut last_err = None;
    for _ in 0..8 {
        match fs::rename(&tmp_path, path) {
            Ok(()) => {
                last_err = None;
                break;
            }
            Err(e) => {
                last_err = Some(e);
                thread::sleep(Duration::from_millis(30));
            }
        }
    }
    if let Some(e) = last_err {
        let _ = fs::remove_file(&tmp_path);
        return Err(FileIoError::Io(e));
    }
    Ok(data.len())
}

pub fn atomic_write_text(
    path: &Path,
    content: &str,
    append: bool,
    make_parents: bool,
    newline: NewlineMode,
    max_bytes: usize,
) -> Result<usize, FileIoError> {
    let normalized = match newline {
        NewlineMode::Preserve => content.to_owned(),
        NewlineMode::Lf => content.replace("\r\n", "\n").replace('\r', "\n"),
        NewlineMode::Crlf => content
            .replace("\r\n", "\n")
            .replace('\r', "\n")
            .replace('\n', "\r\n"),
    };

    if append && path.exists() {
        let existing = fs::read(path)?;
        if existing.len() + normalized.len() > max_bytes {
            return Err(FileIoError::Validation(format!(
                "Combined append size ({}) exceeds max_write_bytes ({max_bytes}).",
                existing.len() + normalized.len()
            )));
        }
        let mut combined = existing;
        combined.extend_from_slice(normalized.as_bytes());
        return atomic_write_bytes(path, &combined, make_parents, max_bytes);
    }

    atomic_write_bytes(path, normalized.as_bytes(), make_parents, max_bytes)
}

pub fn read_text_preserve_newlines(
    path: &Path,
    reject_binary: bool,
    max_bytes: Option<usize>,
) -> Result<String, FileIoError> {
    let meta = fs::metadata(path)?;
    if let Some(limit) = max_bytes
        && meta.len() as usize > limit
    {
        return Err(FileIoError::Validation(format!(
            "File size ({} bytes) exceeds limit ({limit} bytes).",
            meta.len()
        )));
    }
    let raw = fs::read(path)?;
    if let Some(limit) = max_bytes
        && raw.len() > limit
    {
        return Err(FileIoError::Validation(format!(
            "File size ({} bytes) exceeds limit ({limit} bytes).",
            raw.len()
        )));
    }
    if reject_binary && raw.contains(&0) {
        return Err(FileIoError::Validation(format!(
            "Refusing binary file (NUL bytes detected): {}",
            path.display()
        )));
    }
    String::from_utf8(raw).map_err(|e| FileIoError::Validation(format!("Invalid UTF-8: {e}")))
}

fn extract_public_base_url(base_dir: &Path, scrubber: &SecretScrubber) -> Option<String> {
    let pub_file = base_dir.join("public-url.txt");
    let raw = fs::read_to_string(pub_file).ok()?;
    let first_line = raw.lines().map(str::trim).find(|l| !l.is_empty())?;
    let parsed = Url::parse(first_line).ok()?;
    let scheme = parsed.scheme().to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let host = parsed.host_str()?;
    let host_fmt = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    let origin = match parsed.port() {
        Some(p) => format!("{scheme}://{host_fmt}:{p}"),
        None => format!("{scheme}://{host_fmt}"),
    };
    if scrubber.detect_secret_reason(&origin).is_some() {
        return None;
    }
    Some(origin)
}

pub fn allowed_template_placeholders(
    config: &OmniConfig,
    base_dir: &Path,
    scrubber: &SecretScrubber,
) -> (BTreeMap<String, String>, BTreeMap<String, String>) {
    let host = &config.server.host;
    let host_fmt = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.clone()
    };
    let mut resolved = BTreeMap::from([
        (
            "GPA_LOCAL_AGENT_URL".to_owned(),
            format!("http://{host_fmt}:{}", config.server.port),
        ),
        (
            "GPA_LOCAL_MCP_URL".to_owned(),
            format!("http://{host_fmt}:{}/mcp", config.server.port),
        ),
        (
            "GPA_LOCAL_SSE_URL".to_owned(),
            format!("http://{host_fmt}:{}/sse", config.server.port),
        ),
        (
            "GPA_LOCAL_HEALTH_URL".to_owned(),
            format!("http://{host_fmt}:{}/health", config.server.port),
        ),
        (
            "GPA_LOCAL_ADMIN_URL".to_owned(),
            format!("http://127.0.0.1:{}", config.admin.port),
        ),
        ("GPA_LOCAL_HOST".to_owned(), host.clone()),
        ("GPA_LOCAL_PORT".to_owned(), config.server.port.to_string()),
        ("GPA_ADMIN_PORT".to_owned(), config.admin.port.to_string()),
        (
            "GPA_TUNNEL_HTTPS_PORT".to_owned(),
            config.tunnel.https_port.to_string(),
        ),
    ]);
    let mut unavailable = BTreeMap::new();

    match extract_public_base_url(base_dir, scrubber) {
        Some(origin) => {
            resolved.insert("GPA_PUBLIC_BASE_URL".to_owned(), origin);
        }
        None => {
            unavailable.insert(
                "GPA_PUBLIC_BASE_URL".to_owned(),
                "public-url.txt is not present or has no valid http(s) origin".to_owned(),
            );
        }
    }

    let custom_re = Regex::new(r"^GPA_CUSTOM_[A-Z0-9_]+$").expect("valid custom placeholder regex");
    for (raw_k, raw_v) in &config.features.template_placeholders {
        let key = raw_k.trim();
        if !custom_re.is_match(key) {
            unavailable.insert(
                if key.is_empty() { "<invalid>" } else { key }.to_owned(),
                "invalid custom placeholder name (must match GPA_CUSTOM_[A-Z0-9_]+)".to_owned(),
            );
            continue;
        }
        if FORBIDDEN_PLACEHOLDER_KEYWORDS
            .iter()
            .any(|kw| key.contains(kw))
        {
            unavailable.insert(
                key.to_owned(),
                "blocked: forbidden keyword in placeholder name".to_owned(),
            );
            continue;
        }
        if raw_v.len() > 2048 {
            unavailable.insert(
                key.to_owned(),
                "blocked: custom placeholder value exceeds 2048 chars".to_owned(),
            );
            continue;
        }
        if scrubber.detect_secret_reason(raw_v).is_some() {
            unavailable.insert(
                key.to_owned(),
                "blocked: value matches secret/credential pattern".to_owned(),
            );
            continue;
        }
        resolved.insert(key.to_owned(), raw_v.clone());
    }

    (resolved, unavailable)
}

pub fn render_template_strict(
    template: &str,
    strict: bool,
    config: &OmniConfig,
    base_dir: &Path,
    scrubber: &SecretScrubber,
) -> Result<(String, Vec<String>), FileIoError> {
    let (allowed, unavailable) = allowed_template_placeholders(config, base_dir, scrubber);
    let token_re = Regex::new(r"\{\{([^{}]+)\}\}").expect("valid placeholder token regex");

    let mut unknown = BTreeSet::new();
    let mut blocked = Vec::new();
    let mut used = BTreeSet::new();

    let rendered = token_re
        .replace_all(template, |caps: &regex::Captures<'_>| {
            let full = caps.get(0).map_or("", |m| m.as_str());
            let raw_name = caps.get(1).map_or("", |m| m.as_str().trim());
            if let Some(val) = allowed.get(raw_name) {
                if scrubber.detect_secret_reason(val).is_some() {
                    blocked.push(format!(
                        "{raw_name} (blocked: value matches secret/credential pattern)"
                    ));
                    return full.to_owned();
                }
                used.insert(raw_name.to_owned());
                return val.clone();
            }
            if let Some(reason) = unavailable.get(raw_name) {
                blocked.push(format!("{raw_name} ({reason})"));
                return full.to_owned();
            }
            if strict {
                unknown.insert(
                    if raw_name.is_empty() {
                        "<empty>"
                    } else {
                        raw_name
                    }
                    .to_owned(),
                );
            }
            full.to_owned()
        })
        .into_owned();

    if !blocked.is_empty() {
        return Err(FileIoError::Validation(format!(
            "Blocked/unavailable template placeholder(s): {}",
            blocked.join(", ")
        )));
    }
    if strict && !unknown.is_empty() {
        let unk: Vec<_> = unknown.into_iter().collect();
        return Err(FileIoError::Validation(format!(
            "Unknown template placeholder(s): {}",
            unk.join(", ")
        )));
    }

    Ok((rendered, used.into_iter().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strict_template_rendering_and_secret_rejection() {
        let mut cfg = OmniConfig::default();
        cfg.features.template_placeholders.insert(
            "GPA_CUSTOM_SITE".to_owned(),
            "https://example.org".to_owned(),
        );
        cfg.features
            .template_placeholders
            .insert("GPA_CUSTOM_API_TOKEN".to_owned(), "abc".to_owned());
        let scrubber = SecretScrubber::new(&[]);
        let tmp = std::env::temp_dir();

        let (out, used) = render_template_strict(
            "url={{GPA_LOCAL_MCP_URL}} site={{GPA_CUSTOM_SITE}}",
            true,
            &cfg,
            &tmp,
            &scrubber,
        )
        .expect("render ok");
        assert_eq!(
            out,
            "url=http://127.0.0.1:8767/mcp site=https://example.org"
        );
        assert_eq!(used, vec!["GPA_CUSTOM_SITE", "GPA_LOCAL_MCP_URL"]);

        assert!(
            render_template_strict("bad={{UNKNOWN_VAR}}", true, &cfg, &tmp, &scrubber).is_err()
        );
        assert!(
            render_template_strict("sec={{GPA_CUSTOM_API_TOKEN}}", true, &cfg, &tmp, &scrubber)
                .is_err()
        );
    }

    #[test]
    fn test_atomic_write_and_crlf_preserve() {
        let mut path = std::env::temp_dir();
        path.push(format!("omni_fio_test_{}.txt", std::process::id()));
        atomic_write_text(&path, "a\nb\n", false, true, NewlineMode::Crlf, 1024)
            .expect("atomic write");
        let text = read_text_preserve_newlines(&path, true, Some(1024)).expect("read back");
        assert_eq!(text, "a\r\nb\r\n");
        let _ = fs::remove_file(&path);
    }
}
