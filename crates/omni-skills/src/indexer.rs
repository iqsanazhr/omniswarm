use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use omni_core::OmniDb;
use omni_core::config::OmniConfig;
use omni_core::security::check_path_access;
use rusqlite::params;
use serde::Serialize;
use thiserror::Error;

use crate::frontmatter::parse_skill_frontmatter;

const HEADER_PEEK_BYTES: usize = 4096;

#[derive(Debug, Error)]
pub enum SkillError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),
    #[error("security denied: {0}")]
    Security(#[from] omni_core::security::SecurityError),
    #[error("skill not found: {0}")]
    NotFound(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RootKind {
    Workspace,
    GlobalAgents,
    GlobalGemini,
    GlobalPlugins,
    GlobalClaude,
    Extra,
}

impl RootKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::GlobalAgents => "global_agents",
            Self::GlobalGemini => "global_gemini",
            Self::GlobalPlugins => "global_plugins",
            Self::GlobalClaude => "global_claude",
            Self::Extra => "extra",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TrustTier {
    Trusted,
    Sandboxed,
}

impl TrustTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trusted => "trusted",
            Self::Sandboxed => "sandboxed",
        }
    }
}

#[derive(Debug, Clone)]
pub struct SkillRoot {
    pub path: PathBuf,
    pub kind: RootKind,
    pub trust_tier: TrustTier,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncStats {
    pub indexed: usize,
    pub skipped: usize,
    pub removed: usize,
    pub failed: usize,
    pub total: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SkillHit {
    pub name: String,
    pub description: String,
    pub root_kind: String,
    pub trust_tier: String,
    pub score: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct LoadedSkill {
    pub name: String,
    pub description: String,
    pub root_kind: String,
    pub trust_tier: String,
    pub body: String,
    pub truncated: bool,
    pub resources: Vec<String>,
}

pub fn discover_skill_roots(
    cwd: &Path,
    home: Option<&Path>,
    extra_roots: &[PathBuf],
) -> Vec<SkillRoot> {
    let mut roots = Vec::new();
    let mut seen = HashSet::new();
    let mut push_if_new = |path: PathBuf, kind: RootKind, trust: TrustTier| {
        if path.is_dir() && seen.insert(path.clone()) {
            roots.push(SkillRoot {
                path,
                kind,
                trust_tier: trust,
            });
        }
    };

    // 1. Workspace walk-up to .git root
    let mut cur = Some(cwd);
    while let Some(dir) = cur {
        for sub in &[".agents/skills", ".agent/skills"] {
            push_if_new(dir.join(sub), RootKind::Workspace, TrustTier::Trusted);
        }
        if dir.join(".git").exists() {
            break;
        }
        cur = dir.parent();
    }

    // 2. Global machine roots (read-only sandboxed by default)
    if let Some(h) = home {
        push_if_new(
            h.join(".agents").join("skills"),
            RootKind::GlobalAgents,
            TrustTier::Sandboxed,
        );
        push_if_new(
            h.join(".gemini").join("config").join("skills"),
            RootKind::GlobalGemini,
            TrustTier::Sandboxed,
        );
        let plugins_dir = h.join(".gemini").join("config").join("plugins");
        if let Ok(entries) = fs::read_dir(plugins_dir) {
            for entry in entries.flatten() {
                let skills_sub = entry.path().join("skills");
                push_if_new(skills_sub, RootKind::GlobalPlugins, TrustTier::Sandboxed);
            }
        }
        push_if_new(
            h.join(".claude").join("skills"),
            RootKind::GlobalClaude,
            TrustTier::Sandboxed,
        );
        let claude_installed = h
            .join(".claude")
            .join("plugins")
            .join("installed_plugins.json");
        if let Ok(raw) = fs::read_to_string(claude_installed)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(plugins_obj) = val.get("plugins").and_then(serde_json::Value::as_object)
        {
            for entries in plugins_obj.values() {
                if let Some(arr) = entries.as_array() {
                    for item in arr {
                        if let Some(ip) = item.get("installPath").and_then(serde_json::Value::as_str)
                        {
                            let p = PathBuf::from(ip);
                            push_if_new(
                                p.join("skills"),
                                RootKind::GlobalPlugins,
                                TrustTier::Sandboxed,
                            );
                        }
                    }
                }
            }
        }
    }

    for extra in extra_roots {
        push_if_new(extra.clone(), RootKind::Extra, TrustTier::Sandboxed);
    }

    roots
}

fn read_header_peek(path: &Path) -> Result<String, std::io::Error> {
    let mut f = File::open(path)?;
    let mut buf = vec![0u8; HEADER_PEEK_BYTES];
    let n = f.read(&mut buf)?;
    buf.truncate(n);
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn first_non_empty_line(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('#'))
        .unwrap_or("Skill workflow")
        .chars()
        .take(240)
        .collect()
}

fn sanitize_fts5_tokens(query: &str) -> Vec<String> {
    query
        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|t| format!("\"{}\"", t.replace('"', "")))
        .collect()
}

pub struct SkillIndex;

impl SkillIndex {
    pub fn sync(db: &OmniDb, roots: &[SkillRoot]) -> Result<SyncStats, SkillError> {
        let mut existing: HashMap<String, (i64, i64, String)> = HashMap::new();
        {
            let mut stmt = db
                .conn()
                .prepare("SELECT name, mtime_ns, size_bytes, path FROM skills_meta")?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?;
            for row in rows.flatten() {
                existing.insert(row.0, (row.1, row.2, row.3));
            }
        }

        // Deduplicate by skill name in precedence order BEFORE touching SQLite
        let mut discovered: HashMap<String, (PathBuf, RootKind, TrustTier, i64, i64)> =
            HashMap::new();
        for root in roots {
            let Ok(entries) = fs::read_dir(&root.path) else {
                continue;
            };
            for entry in entries.flatten() {
                let dir_path = entry.path();
                if !dir_path.is_dir() {
                    continue;
                }
                let skill_md = dir_path.join("SKILL.md");
                let Ok(meta) = fs::metadata(&skill_md) else {
                    continue;
                };
                if !meta.is_file() {
                    continue;
                }
                let dir_name = dir_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                if dir_name.is_empty() || discovered.contains_key(&dir_name) {
                    continue;
                }
                let mtime_ns = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos() as i64)
                    .unwrap_or(0);
                let size_bytes = meta.len() as i64;
                discovered.insert(
                    dir_name,
                    (skill_md, root.kind, root.trust_tier, mtime_ns, size_bytes),
                );
            }
        }

        let mut indexed = 0usize;
        let mut skipped = 0usize;
        let mut failed = 0usize;
        let mut removed = 0usize;

        let conn = db.conn();
        conn.execute_batch("BEGIN IMMEDIATE;")?;
        let tx_res: Result<(), SkillError> = (|| {
            for (dir_name, (path, kind, trust, mtime_ns, size_bytes)) in &discovered {
                let path_str = path.to_string_lossy().into_owned();
                if let Some((old_mtime, old_size, old_path)) = existing.get(dir_name)
                    && *old_mtime == *mtime_ns
                    && *old_size == *size_bytes
                    && *old_path == path_str
                {
                    skipped += 1;
                    continue;
                }

                let Ok(peek) = read_header_peek(path) else {
                    failed += 1;
                    continue;
                };
                let (fm, body) = parse_skill_frontmatter(&peek);
                let desc = fm.description.unwrap_or_else(|| first_non_empty_line(body));

                conn.execute(
                    "INSERT INTO skills_meta (name, root_kind, trust_tier, path, description, mtime_ns, size_bytes)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(name) DO UPDATE SET
                       root_kind = excluded.root_kind,
                       trust_tier = excluded.trust_tier,
                       path = excluded.path,
                       description = excluded.description,
                       mtime_ns = excluded.mtime_ns,
                       size_bytes = excluded.size_bytes",
                    params![
                        dir_name,
                        kind.as_str(),
                        trust.as_str(),
                        path_str,
                        desc,
                        mtime_ns,
                        size_bytes
                    ],
                )?;

                conn.execute("DELETE FROM skills_fts WHERE name = ?1", params![dir_name])?;
                conn.execute(
                    "INSERT INTO skills_fts (name, description) VALUES (?1, ?2)",
                    params![dir_name, desc],
                )?;
                conn.execute(
                    "DELETE FROM skills_trigram WHERE name = ?1",
                    params![dir_name],
                )?;
                conn.execute(
                    "INSERT INTO skills_trigram (name, description) VALUES (?1, ?2)",
                    params![dir_name, desc],
                )?;

                indexed += 1;
            }

            for old_name in existing.keys() {
                if !discovered.contains_key(old_name) {
                    conn.execute("DELETE FROM skills_meta WHERE name = ?1", params![old_name])?;
                    conn.execute("DELETE FROM skills_fts WHERE name = ?1", params![old_name])?;
                    conn.execute(
                        "DELETE FROM skills_trigram WHERE name = ?1",
                        params![old_name],
                    )?;
                    removed += 1;
                }
            }
            Ok(())
        })();

        match tx_res {
            Ok(()) => conn.execute_batch("COMMIT;")?,
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK;");
                return Err(e);
            }
        }

        Ok(SyncStats {
            indexed,
            skipped,
            removed,
            failed,
            total: discovered.len(),
        })
    }

    pub fn search(db: &OmniDb, query: &str, limit: usize) -> Result<Vec<SkillHit>, SkillError> {
        let trimmed = query.trim();
        if trimmed.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }

        let mut scores: HashMap<String, f64> = HashMap::new();
        let tokens = sanitize_fts5_tokens(trimmed);

        if !tokens.is_empty() {
            let fts_expr = tokens.join(" OR ");
            let mut stmt = db.conn().prepare(
                "SELECT name, bm25(skills_fts, 4.0, 1.0) AS rank_score
                 FROM skills_fts WHERE skills_fts MATCH ?1
                 ORDER BY rank_score LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![fts_expr, (limit * 3) as i64], |r| {
                r.get::<_, String>(0)
            })?;
            for (rank, row) in rows.flatten().enumerate() {
                *scores.entry(row).or_insert(0.0) += 1.0 / (60.0 + rank as f64);
            }
        }

        let clean_trigram = trimmed.replace('"', "");
        if clean_trigram.chars().count() >= 3 {
            let tri_expr = format!("\"{clean_trigram}\"");
            let mut stmt = db.conn().prepare(
                "SELECT name FROM skills_trigram WHERE skills_trigram MATCH ?1 LIMIT ?2",
            )?;
            if let Ok(rows) = stmt.query_map(params![tri_expr, (limit * 3) as i64], |r| {
                r.get::<_, String>(0)
            }) {
                for (rank, row) in rows.flatten().enumerate() {
                    *scores.entry(row).or_insert(0.0) += 1.0 / (60.0 + rank as f64);
                }
            }
        }

        // Exact name prefix / substring boost for small exact queries
        let low = trimmed.to_ascii_lowercase();
        let mut ranked: Vec<(String, f64)> = scores.into_iter().collect();
        for (name, sc) in &mut ranked {
            if *name == low {
                *sc += 1.0;
            } else if name.contains(&low) {
                *sc += 0.2;
            }
        }
        ranked.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        ranked.truncate(limit);

        let mut hits = Vec::with_capacity(ranked.len());
        let mut meta_stmt = db.conn().prepare(
            "SELECT description, root_kind, trust_tier FROM skills_meta WHERE name = ?1",
        )?;
        for (name, score) in ranked {
            if let Ok((description, root_kind, trust_tier)) =
                meta_stmt.query_row(params![name], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            {
                hits.push(SkillHit {
                    name,
                    description,
                    root_kind,
                    trust_tier,
                    score,
                });
            }
        }
        Ok(hits)
    }

    pub fn load(db: &OmniDb, name: &str, max_bytes: usize) -> Result<LoadedSkill, SkillError> {
        let key = name.trim().to_ascii_lowercase();
        let (description, root_kind, trust_tier, path_str): (String, String, String, String) = db
            .conn()
            .query_row(
                "SELECT description, root_kind, trust_tier, path FROM skills_meta WHERE name = ?1",
                params![key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(|_| SkillError::NotFound(name.to_owned()))?;

        let raw = fs::read_to_string(&path_str)?;
        let (_, body_raw) = parse_skill_frontmatter(&raw);
        let (body, truncated) = truncate_utf8_on_line_boundary(body_raw, max_bytes);

        let mut resources = Vec::new();
        if let Some(skill_dir) = Path::new(&path_str).parent() {
            for sub in &["scripts", "references", "assets", "examples"] {
                let sub_dir = skill_dir.join(sub);
                if let Ok(entries) = fs::read_dir(sub_dir) {
                    for entry in entries.flatten() {
                        if entry.path().is_file()
                            && let Some(fname) = entry.file_name().to_str()
                        {
                            resources.push(format!("{sub}/{fname}"));
                        }
                    }
                }
            }
        }
        resources.sort();

        Ok(LoadedSkill {
            name: key,
            description,
            root_kind,
            trust_tier,
            body,
            truncated,
            resources,
        })
    }

    pub fn read_resource(
        db: &OmniDb,
        name: &str,
        rel_path: &str,
        max_bytes: usize,
    ) -> Result<String, SkillError> {
        let key = name.trim().to_ascii_lowercase();
        let path_str: String = db
            .conn()
            .query_row(
                "SELECT path FROM skills_meta WHERE name = ?1",
                params![key],
                |r| r.get(0),
            )
            .map_err(|_| SkillError::NotFound(name.to_owned()))?;

        let skill_dir = Path::new(&path_str)
            .parent()
            .ok_or_else(|| SkillError::NotFound(name.to_owned()))?;

        let rel_p = Path::new(rel_path);
        if rel_p.is_absolute() {
            return Err(SkillError::Security(
                omni_core::security::SecurityError::Denied(
                    "Skill resource path must be relative.".to_owned(),
                ),
            ));
        }

        let full_target = skill_dir.join(rel_p);
        let mut cfg = OmniConfig::default();
        cfg.security.path_denylist.clear();
        let checked = check_path_access(
            &full_target.to_string_lossy(),
            &skill_dir.join("_internal_unused"),
            &cfg,
            false,
        )?;
        if !omni_core::security::path_is_within(&checked, skill_dir) {
            return Err(SkillError::Security(
                omni_core::security::SecurityError::Denied(
                    "Skill resource escapes skill directory.".to_owned(),
                ),
            ));
        }
        let raw = fs::read_to_string(&checked)?;
        let (out, _) = truncate_utf8_on_line_boundary(&raw, max_bytes);
        Ok(out)
    }
}

pub fn truncate_utf8_on_line_boundary(text: &str, max_bytes: usize) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text.to_owned(), false);
    }
    let mut cut = max_bytes;
    while cut > 0 && !text.is_char_boundary(cut) {
        cut -= 1;
    }
    let slice = &text[..cut];
    let line_cut = slice.rfind('\n').unwrap_or(cut);
    (text[..line_cut].to_owned(), true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_skill_sync_search_load_and_resource_confinement() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("omni_skill_test_{}", std::process::id()));
        let s1 = base.join("skills").join("alpha-debug");
        let s1_refs = s1.join("references");
        fs::create_dir_all(&s1_refs).unwrap();
        fs::write(
            s1.join("SKILL.md"),
            "---\nname: alpha-debug\ndescription: Systematic debugging helper\n---\n# Steps\n1. Inspect logs.\n",
        )
        .unwrap();
        fs::write(s1_refs.join("guide.md"), "Guide content").unwrap();

        let db = OmniDb::open_in_memory().unwrap();
        let roots = vec![SkillRoot {
            path: base.join("skills"),
            kind: RootKind::Workspace,
            trust_tier: TrustTier::Trusted,
        }];
        let stats1 = SkillIndex::sync(&db, &roots).unwrap();
        assert_eq!(stats1.indexed, 1);
        assert_eq!(stats1.skipped, 0);

        // Warm sync skips unchanged
        let stats2 = SkillIndex::sync(&db, &roots).unwrap();
        assert_eq!(stats2.indexed, 0);
        assert_eq!(stats2.skipped, 1);

        let hits = SkillIndex::search(&db, "systematic debugging", 5).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].name, "alpha-debug");

        let loaded = SkillIndex::load(&db, "alpha-debug", 24_576).unwrap();
        assert!(loaded.body.contains("Inspect logs."));
        assert_eq!(loaded.resources, vec!["references/guide.md"]);

        assert_eq!(
            SkillIndex::read_resource(&db, "alpha-debug", "references/guide.md", 4096).unwrap(),
            "Guide content"
        );
        assert!(SkillIndex::read_resource(&db, "alpha-debug", "../secret.txt", 4096).is_err());

        let _ = fs::remove_dir_all(&base);
    }
}
