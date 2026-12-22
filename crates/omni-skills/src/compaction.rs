use std::time::{SystemTime, UNIX_EPOCH};

use omni_core::OmniDb;
use rusqlite::params;
use serde::Serialize;
use unicode_segmentation::UnicodeSegmentation;
use uuid::Uuid;

use crate::indexer::SkillError;

#[derive(Debug, Clone, Serialize)]
pub struct CompactOutput {
    pub compacted: bool,
    pub ref_id: Option<String>,
    pub raw_bytes: usize,
    pub preview: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContextSnippet {
    pub ref_id: String,
    pub snippet: String,
}

fn unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub fn compact_messages_grapheme_safe(text: &str, max_graphemes: usize) -> String {
    let total = text.graphemes(true).count();
    if total <= max_graphemes {
        return text.to_owned();
    }
    if max_graphemes < 10 {
        return text.graphemes(true).take(max_graphemes).collect();
    }
    let head_len = (max_graphemes * 60) / 100;
    let tail_len = max_graphemes - head_len;
    let head: String = text.graphemes(true).take(head_len).collect();
    let tail_vec: Vec<&str> = text.graphemes(true).rev().take(tail_len).collect();
    let tail: String = tail_vec.into_iter().rev().collect();
    format!("{head}\n...[compacted {total} -> {max_graphemes} graphemes]...\n{tail}")
}

pub fn compact_tool_output(
    db: &OmniDb,
    session_id: &str,
    source: &str,
    raw: &str,
    threshold_bytes: usize,
) -> Result<CompactOutput, SkillError> {
    if raw.len() <= threshold_bytes {
        return Ok(CompactOutput {
            compacted: false,
            ref_id: None,
            raw_bytes: raw.len(),
            preview: raw.to_owned(),
        });
    }

    let ref_id = format!("ctx_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let now = unix_secs();

    let conn = db.conn();
    conn.execute(
        "INSERT INTO context_blobs (ref_id, session_id, source, created_at, byte_len, content)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![ref_id, session_id, source, now, raw.len() as i64, raw],
    )?;
    conn.execute(
        "INSERT INTO context_fts (ref_id, content) VALUES (?1, ?2)",
        params![ref_id, raw],
    )?;

    let lines: Vec<&str> = raw.lines().collect();
    let head: String = lines
        .iter()
        .take(12)
        .copied()
        .collect::<Vec<_>>()
        .join("\n");
    let tail: String = lines
        .iter()
        .rev()
        .take(15)
        .copied()
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n");

    let preview = format!(
        "[Output compacted: {} bytes, {} lines -> ref_id={ref_id}. Use ctx_query(ref_id=\"{ref_id}\", query=\"...\") for details]\n--- HEAD ---\n{head}\n--- TAIL ---\n{tail}",
        raw.len(),
        lines.len()
    );

    Ok(CompactOutput {
        compacted: true,
        ref_id: Some(ref_id),
        raw_bytes: raw.len(),
        preview,
    })
}

pub fn ctx_query(
    db: &OmniDb,
    ref_id: &str,
    query: &str,
    limit: usize,
) -> Result<Vec<ContextSnippet>, SkillError> {
    let tokens: Vec<String> = query
        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|t| format!("\"{}\"", t.replace('"', "")))
        .collect();
    if tokens.is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    let expr = tokens.join(" OR ");
    let mut stmt = db.conn().prepare(
        "SELECT ref_id, snippet(context_fts, 1, '[', ']', '...', 24)
         FROM context_fts
         WHERE ref_id = ?1 AND context_fts MATCH ?2
         LIMIT ?3",
    )?;
    let rows = stmt.query_map(params![ref_id, expr, limit as i64], |r| {
        Ok(ContextSnippet {
            ref_id: r.get(0)?,
            snippet: r.get(1)?,
        })
    })?;
    let mut out = Vec::new();
    for row in rows.flatten() {
        out.push(row);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_output_compaction_and_ctx_query_plus_grapheme_safety() {
        let db = OmniDb::open_in_memory().unwrap();
        let mut big = String::new();
        for i in 0..300 {
            if i == 150 {
                big.push_str("FATAL_ERROR: connection reset on port 8767\n");
            } else {
                big.push_str(&format!("info line {i}: normal progress output\n"));
            }
        }
        let comp = compact_tool_output(&db, "sess-1", "run_command", &big, 1024).unwrap();
        assert!(comp.compacted);
        let ref_id = comp.ref_id.unwrap();
        assert!(comp.preview.contains(&ref_id));

        let hits = ctx_query(&db, &ref_id, "FATAL_ERROR", 5).unwrap();
        assert_eq!(hits.len(), 1);
        assert!(hits[0].snippet.contains("FATAL_ERROR"));

        // Emoji grapheme safety (no mid-cluster split!)
        let emojis = "👨‍👩‍👧‍👦".repeat(20);
        let compacted = compact_messages_grapheme_safe(&emojis, 10);
        assert!(compacted.contains("compacted 20 -> 10 graphemes"));
    }
}
