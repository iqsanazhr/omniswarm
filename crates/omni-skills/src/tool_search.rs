use std::collections::HashSet;

use omni_core::ToolSpec;

pub struct ToolSearchIndex;

fn has_word_token(haystack: &str, token: &str) -> bool {
    haystack
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .any(|w| w == token)
}

impl ToolSearchIndex {
    pub fn search(tools: &[ToolSpec], query: &str, top_k: usize) -> Vec<ToolSpec> {
        let q = query.trim().to_ascii_lowercase();
        if q.is_empty() || top_k == 0 {
            return Vec::new();
        }
        let tokens: Vec<&str> = q
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .filter(|t| !t.is_empty())
            .collect();

        let mut scored: Vec<(f64, ToolSpec)> = Vec::new();
        for tool in tools {
            if !tool.enabled {
                continue;
            }
            let name_low = tool.name.to_ascii_lowercase();
            let cat_low = tool.category.to_ascii_lowercase();
            let desc_low = tool.description.to_ascii_lowercase();

            let mut score = 0.0;
            if name_low == q {
                score += 100.0;
            } else if q.len() >= 3 && name_low.contains(&q) {
                score += 40.0;
            }

            let mut matched_tokens = 0usize;
            for tok in &tokens {
                // Short tokens (< 3 chars, e.g. "lu", "di", "ya") must match whole words only
                // so they don't match unrelated substrings like "vaLUe", "voLUme", "evaLUate".
                let short = tok.len() < 3;
                let mut hit = false;
                if (!short && name_low.contains(tok)) || (short && has_word_token(&name_low, tok)) {
                    score += 12.0;
                    hit = true;
                }
                if (!short && cat_low.contains(tok)) || (short && has_word_token(&cat_low, tok)) {
                    score += 6.0;
                    hit = true;
                }
                if !short && (has_word_token(&desc_low, tok) || (tok.len() >= 4 && desc_low.contains(tok))) {
                    score += 4.0;
                    hit = true;
                }
                if hit {
                    matched_tokens += 1;
                }
            }
            if matched_tokens > 1 {
                score += (matched_tokens as f64) * 20.0;
            }

            if score > 0.0 {
                scored.push((score, tool.clone()));
            }
        }

        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(top_k);
        scored.into_iter().map(|(_, t)| t).collect()
    }

    pub fn select_active_tools(
        all_tools: &[ToolSpec],
        core_names: &[&str],
        query: &str,
        top_k: usize,
    ) -> Vec<ToolSpec> {
        let core_set: HashSet<&str> = core_names.iter().copied().collect();
        let mut selected: Vec<ToolSpec> = all_tools
            .iter()
            .filter(|t| t.enabled && core_set.contains(t.name.as_str()))
            .cloned()
            .collect();
        let mut seen: HashSet<String> = selected.iter().map(|t| t.name.clone()).collect();

        for hit in Self::search(all_tools, query, top_k) {
            if seen.insert(hit.name.clone()) {
                selected.push(hit);
            }
        }
        selected
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use omni_core::ToolRegistry;

    #[test]
    fn test_dynamic_tool_search_cuts_prompt_budget() {
        let reg = ToolRegistry::new();
        let all = reg.list_all();
        assert!(all.len() >= 65);

        let core = [
            "agent_bootstrap",
            "tool_search",
            "skill_search",
            "skill_load",
            "ctx_query",
            "read_file",
            "run_command",
        ];
        let active = ToolSearchIndex::select_active_tools(&all, &core, "screenshot window", 4);
        assert!(active.len() <= 11);
        assert!(active.iter().any(|t| t.name == "take_screenshot"));

        // Short casual tokens like "lu" must not substring-match "voLUme" (set_volume)
        let casual = ToolSearchIndex::search(&all, "lu neon?", 8);
        assert!(!casual.iter().any(|t| t.name == "set_volume"));
    }
}
