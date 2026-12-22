use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::indexer::truncate_utf8_on_line_boundary;

#[derive(Debug, Clone, Serialize)]
pub struct LoadedRule {
    pub path: String,
    pub content: Option<String>,
    pub pointer_only: bool,
    pub byte_len: usize,
}

pub fn load_workspace_rules(
    cwd: &Path,
    per_file_cap: usize,
    total_byte_budget: usize,
) -> Vec<LoadedRule> {
    let mut dirs = Vec::new();
    let mut cur = Some(cwd);
    while let Some(d) = cur {
        dirs.push(d.to_path_buf());
        if d.join(".git").exists() {
            break;
        }
        cur = d.parent();
    }
    // Root-most first, cwd last
    dirs.reverse();

    let mut candidates = Vec::new();
    for dir in dirs {
        for fname in &["GEMINI.md", "AGENTS.md", "CLAUDE.md"] {
            let p = dir.join(fname);
            if p.is_file() {
                candidates.push(p);
            }
        }
        let rules_dir = dir.join(".agents").join("rules");
        if let Ok(entries) = fs::read_dir(rules_dir) {
            let mut mds: Vec<PathBuf> = entries
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.is_file() && p.extension().and_then(|e| e.to_str()) == Some("md"))
                .collect();
            mds.sort();
            candidates.extend(mds);
        }
    }

    let mut seen = HashSet::new();
    let mut used_bytes = 0usize;
    let mut out = Vec::new();

    for path in candidates {
        let canon = fs::canonicalize(&path).unwrap_or(path);
        if !seen.insert(canon.clone()) {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&canon) else {
            continue;
        };
        let (capped, _) = truncate_utf8_on_line_boundary(&raw, per_file_cap);
        let byte_len = capped.len();
        if used_bytes + byte_len <= total_byte_budget {
            used_bytes += byte_len;
            out.push(LoadedRule {
                path: canon.display().to_string(),
                content: Some(capped),
                pointer_only: false,
                byte_len,
            });
        } else {
            out.push(LoadedRule {
                path: canon.display().to_string(),
                content: None,
                pointer_only: true,
                byte_len,
            });
        }
    }

    out
}

fn is_ignored_doc_file(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    matches!(
        name.to_ascii_uppercase().as_str(),
        "README.MD"
            | "CONTRIBUTING.MD"
            | "CODE_OF_CONDUCT.MD"
            | "RELEASE-NOTES.MD"
            | "CHANGELOG.MD"
            | "LICENSE.MD"
    )
}

fn is_contributor_boilerplate(raw: &str) -> bool {
    let head: String = raw.chars().take(600).collect();
    let low = head.to_ascii_lowercase();
    low.contains("contributor guidelines") || low.contains("pull_request_template.md")
}

fn trim_on_word_boundary(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let slice: String = s.chars().take(max_chars.saturating_sub(3)).collect();
    let trimmed = slice
        .rsplit_once(' ')
        .map(|(head, _)| head)
        .filter(|h| !h.is_empty())
        .unwrap_or(&slice);
    format!("{}...", trimmed.trim_end_matches([',', ';', ':', '-']))
}

/// Condenses verbose markdown rule files to headings + complete bullets/paragraphs
/// within `max_bytes`, joining soft-wrapped lines and skipping markdown tables/code blocks.
pub fn condense_rule_markdown(raw: &str, max_bytes: usize) -> String {
    let mut blocks: Vec<(bool, bool, String)> = Vec::new();
    let mut in_code_fence = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("```") {
            in_code_fence = !in_code_fence;
            continue;
        }
        if in_code_fence || trimmed.starts_with("@./") || trimmed.starts_with('|') {
            continue;
        }
        if trimmed.is_empty() {
            blocks.push((false, false, String::new()));
            continue;
        }
        let is_heading = trimmed.starts_with('#');
        let is_bullet = trimmed.starts_with("- ")
            || trimmed.starts_with("* ")
            || (trimmed
                .as_bytes()
                .first()
                .is_some_and(|b| b.is_ascii_digit())
                && trimmed.contains(". "));
        if is_heading || is_bullet {
            blocks.push((is_heading, is_bullet, trimmed.to_owned()));
        } else if let Some(last) = blocks.last_mut()
            && !last.0
            && !last.2.is_empty()
        {
            last.2.push(' ');
            last.2.push_str(trimmed);
        } else {
            blocks.push((false, false, trimmed.to_owned()));
        }
    }

    let mut out = String::new();
    let mut prose_kept = 0usize;
    for (is_heading, is_bullet, text) in blocks {
        if text.is_empty() {
            continue;
        }
        let keep = if is_heading {
            !text.starts_with("###")
        } else if is_bullet {
            true
        } else {
            prose_kept < 1
        };
        if !keep {
            continue;
        }
        if !is_heading && !is_bullet {
            prose_kept += 1;
        }
        let line_capped = trim_on_word_boundary(&text, 160);
        if out.len() + line_capped.len() + 1 > max_bytes {
            break;
        }
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&line_capped);
    }
    out
}

pub fn load_plugin_rules(
    rule_dirs: &[PathBuf],
    per_file_cap: usize,
    total_byte_budget: usize,
) -> Vec<LoadedRule> {
    let mut candidates = Vec::new();
    for dir_or_file in rule_dirs {
        if dir_or_file.is_file() {
            candidates.push(dir_or_file.clone());
            continue;
        }
        if !dir_or_file.is_dir() {
            continue;
        }
        for fname in &["AGENTS.md", "RULES.md"] {
            let p = dir_or_file.join(fname);
            if p.is_file() {
                candidates.push(p);
            }
        }
        let mut mds: Vec<PathBuf> = fs::read_dir(dir_or_file)
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.extension().and_then(|e| e.to_str()) == Some("md")
                    && !is_ignored_doc_file(p)
            })
            .collect();
        mds.sort();
        candidates.extend(mds);

        let sub_rules = dir_or_file.join("rules");
        if sub_rules.is_dir() {
            let mut sub_mds: Vec<PathBuf> = fs::read_dir(sub_rules)
                .ok()
                .into_iter()
                .flatten()
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.is_file()
                        && p.extension().and_then(|e| e.to_str()) == Some("md")
                        && !is_ignored_doc_file(p)
                })
                .collect();
            sub_mds.sort();
            candidates.extend(sub_mds);
        }
    }

    let mut seen = HashSet::new();
    let mut used_bytes = 0usize;
    let mut out = Vec::new();
    for path in candidates {
        let canon = fs::canonicalize(&path).unwrap_or(path);
        if !seen.insert(canon.clone()) {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&canon) else {
            continue;
        };
        if is_contributor_boilerplate(&raw) {
            continue;
        }
        let (capped, _) = truncate_utf8_on_line_boundary(&raw, per_file_cap);
        let byte_len = capped.len();
        if used_bytes + byte_len <= total_byte_budget {
            used_bytes += byte_len;
            out.push(LoadedRule {
                path: canon.display().to_string(),
                content: Some(capped),
                pointer_only: false,
                byte_len,
            });
        } else {
            out.push(LoadedRule {
                path: canon.display().to_string(),
                content: None,
                pointer_only: true,
                byte_len,
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_workspace_rules_dedup_and_budget_pointer_demotion() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("omni_rules_test_{}", std::process::id()));
        let sub = base.join("sub");
        fs::create_dir_all(&sub).unwrap();
        fs::create_dir_all(base.join(".git")).unwrap();
        fs::write(base.join("GEMINI.md"), "Root rule content\n").unwrap();
        fs::write(
            sub.join("AGENTS.md"),
            "Subdirectory rule that exceeds tiny budget\n",
        )
        .unwrap();

        let rules = load_workspace_rules(&sub, 24_000, 25);
        assert_eq!(rules.len(), 2);
        assert!(!rules[0].pointer_only);
        assert!(rules[1].pointer_only);

        let _ = fs::remove_dir_all(&base);
    }
}
