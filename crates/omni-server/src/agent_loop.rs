use std::path::PathBuf;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use omni_core::config::PolicyAction;
use omni_gemini::{
    ResolvedTelemetry, ToolDef, detect_file_mime, messages_to_prompt, parse_tool_calls,
};
use omni_skills::{
    SkillIndex, ToolSearchIndex, condense_rule_markdown, load_plugin_rules, load_workspace_rules,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::state::AppState;

pub const MAX_AGENT_ATTACHMENTS: usize = 6;
pub const MAX_AGENT_ATTACHMENT_BYTES: usize = 15 * 1024 * 1024;
const MAX_INLINE_TEXT_PREVIEW_BYTES: usize = 12 * 1024;

#[derive(Debug, Clone, Deserialize)]
pub struct AgentAttachmentInput {
    pub name: String,
    #[serde(default)]
    pub mime_type: Option<String>,
    pub data_base64: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentAttachmentSummary {
    pub name: String,
    pub mime_type: String,
    pub size_bytes: usize,
    pub local_path: String,
    pub uploaded_to_model: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentStepTrace {
    pub step: usize,
    pub tool: String,
    pub ok: bool,
    pub output_preview: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentLoopResult {
    pub reply: String,
    pub steps: Vec<AgentStepTrace>,
    pub activated_skill: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_telemetry: Option<ResolvedTelemetry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AgentAttachmentSummary>,
}

pub fn sanitize_attachment_filename(raw: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("attachment.bin")
        .trim();
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches(['.', '_']);
    if trimmed.is_empty() {
        "attachment.bin".to_owned()
    } else if trimmed.len() > 80 {
        trimmed[..80].to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub fn decode_attachment_base64(raw: &str) -> Result<(Vec<u8>, Option<String>), String> {
    let trimmed = raw.trim();
    let (data_mime, b64_part) = if let Some(rest) = trimmed.strip_prefix("data:") {
        let Some((meta, data)) = rest.split_once(',') else {
            return Err("invalid data URL format in attachment".to_owned());
        };
        let mime = meta
            .split(';')
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        (mime, data)
    } else {
        (None, trimmed)
    };
    let compact: String = b64_part.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = B64
        .decode(compact.as_bytes())
        .map_err(|e| format!("invalid base64 attachment: {e}"))?;
    if bytes.is_empty() {
        return Err("attachment is empty".to_owned());
    }
    if bytes.len() > MAX_AGENT_ATTACHMENT_BYTES {
        return Err(format!(
            "attachment exceeds max size ({} bytes > {} bytes)",
            bytes.len(),
            MAX_AGENT_ATTACHMENT_BYTES
        ));
    }
    Ok((bytes, data_mime))
}

fn is_inline_text_mime(mime: &str) -> bool {
    mime.starts_with("text/")
        || matches!(
            mime,
            "application/json" | "application/xml" | "image/svg+xml"
        )
}

pub async fn run_local_agent_loop(
    state: &Arc<AppState>,
    model: &str,
    user_prompt: &str,
    max_steps: usize,
) -> Result<AgentLoopResult, String> {
    run_local_agent_loop_with_attachments(state, model, user_prompt, max_steps, None, Vec::new())
        .await
}

pub async fn run_local_agent_loop_for_account(
    state: &Arc<AppState>,
    model: &str,
    user_prompt: &str,
    max_steps: usize,
    account_id: Option<String>,
) -> Result<AgentLoopResult, String> {
    run_local_agent_loop_with_attachments(
        state,
        model,
        user_prompt,
        max_steps,
        account_id,
        Vec::new(),
    )
    .await
}

pub async fn run_local_agent_loop_with_attachments(
    state: &Arc<AppState>,
    model: &str,
    user_prompt: &str,
    max_steps: usize,
    account_id: Option<String>,
    attachments: Vec<AgentAttachmentInput>,
) -> Result<AgentLoopResult, String> {
    if attachments.len() > MAX_AGENT_ATTACHMENTS {
        return Err(format!(
            "too many attachments: {} (max {})",
            attachments.len(),
            MAX_AGENT_ATTACHMENTS
        ));
    }

    let effective_prompt = if user_prompt.trim().is_empty() && !attachments.is_empty() {
        "Analisis dan bantu proses file yang dilampirkan."
    } else {
        user_prompt
    };

    let mut uploaded_file_refs: Vec<String> = Vec::new();
    let mut attachment_summaries: Vec<AgentAttachmentSummary> = Vec::new();
    let mut attachment_context_blocks: Vec<String> = Vec::new();

    if !attachments.is_empty() {
        let upload_dir = state.base_dir.join("uploads").join("agent");
        tokio::fs::create_dir_all(&upload_dir)
            .await
            .map_err(|e| format!("failed to prepare uploads dir: {e}"))?;

        for att in attachments {
            let (bytes, data_mime) = decode_attachment_base64(&att.data_base64)?;
            let safe_name = sanitize_attachment_filename(&att.name);
            let fallback_mime = att
                .mime_type
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .or(data_mime.as_deref())
                .unwrap_or("application/octet-stream");
            let mime = detect_file_mime(&bytes, Some(&safe_name), fallback_mime);
            let size_bytes = bytes.len();

            let short_id = &Uuid::new_v4().simple().to_string()[..8];
            let disk_name = format!("{short_id}_{safe_name}");
            let local_path = upload_dir.join(&disk_name);
            tokio::fs::write(&local_path, &bytes)
                .await
                .map_err(|e| format!("failed to save attachment '{}': {e}", safe_name))?;
            let rel_path = format!("uploads/agent/{disk_name}");

            let inline_preview = if is_inline_text_mime(&mime) && bytes.len() <= MAX_INLINE_TEXT_PREVIEW_BYTES {
                std::str::from_utf8(&bytes).ok().map(str::to_owned)
            } else {
                None
            };

            let uploaded_to_model = match state
                .web_client
                .upload_file(account_id.as_deref(), bytes, &mime, Some(&safe_name))
                .await
            {
                Ok(file_ref) => {
                    uploaded_file_refs.push(file_ref);
                    true
                }
                Err(_) => false,
            };

            let mut note = format!(
                "- `{safe_name}` ({mime}, {size_bytes} bytes) | local_path: `{rel_path}` | attached_to_gemini: {uploaded_to_model}"
            );
            if let Some(txt) = inline_preview {
                note.push_str("\n  ```text\n");
                note.push_str(&txt);
                note.push_str("\n  ```");
            }
            attachment_context_blocks.push(note);
            attachment_summaries.push(AgentAttachmentSummary {
                name: safe_name,
                mime_type: mime,
                size_bytes,
                local_path: rel_path,
                uploaded_to_model,
            });
        }
    }

    let mut activated_skill = None;
    let mut extra_skill_body = String::new();

    // Detect leading `/skill-name` command
    let trimmed = effective_prompt.trim();
    if let Some(rest) = trimmed.strip_prefix('/') {
        let skill_name = rest.split_whitespace().next().unwrap_or("");
        if !skill_name.is_empty()
            && let Ok(db_g) = state.db.lock()
            && let Ok(loaded) = SkillIndex::load(&db_g, skill_name, 16_384)
        {
            activated_skill = Some(loaded.name.clone());
            extra_skill_body = format!("\n\n# Activated Skill: {}\n{}\n", loaded.name, loaded.body);
        }
    }

    let cfg = state.config.read().expect("cfg").clone();
    let rules = load_workspace_rules(&state.base_dir, 4_096, 8_192);
    let mut sys_text = String::from(
        "You are Gemini Omni, an autonomous local PC assistant.\n\
Core rules: first-principles & evidence-first; minimal complete diffs; verify before claiming; keep output concise; use tool_search/skill_search on demand.",
    );
    let mut rules_budget = 2_400usize;
    for r in rules {
        if let Some(c) = r.content {
            let brief = condense_rule_markdown(&c, 600.min(rules_budget));
            if !brief.is_empty() && brief.len() <= rules_budget {
                rules_budget -= brief.len();
                sys_text.push_str("\n\n");
                sys_text.push_str(&brief);
            }
        }
    }
    let plugin_rule_dirs: Vec<PathBuf> = cfg
        .skills
        .enabled_plugin_rules
        .iter()
        .map(PathBuf::from)
        .collect();
    if !plugin_rule_dirs.is_empty() && rules_budget > 120 {
        for r in load_plugin_rules(&plugin_rule_dirs, 6_000, 12_000) {
            if let Some(c) = r.content {
                let brief = condense_rule_markdown(&c, 450.min(rules_budget));
                if !brief.is_empty() && brief.len() <= rules_budget {
                    rules_budget -= brief.len();
                    sys_text.push_str("\n\n");
                    sys_text.push_str(&brief);
                }
            }
        }
    }
    if !extra_skill_body.is_empty() {
        sys_text.push_str(&extra_skill_body);
    }

    let core_tools = [
        "get_system_info",
        "read_file",
        "write_file",
        "edit_file",
        "list_directory",
        "run_command",
        "skill_search",
        "skill_load",
        "tool_search",
        "ctx_query",
    ];
    let all_specs: Vec<_> = state
        .registry
        .list_all()
        .into_iter()
        .filter(|s| state.registry.effective_policy(&s.name, &cfg) != PolicyAction::Deny)
        .collect();
    let selected =
        ToolSearchIndex::select_active_tools(&all_specs, &core_tools, effective_prompt, 4);
    let tool_defs: Vec<ToolDef> = selected
        .into_iter()
        .map(|s| {
            let short_desc = if s.description.chars().count() > 120 {
                format!("{}...", s.description.chars().take(117).collect::<String>())
            } else {
                s.description
            };
            ToolDef {
                name: s.name,
                description: short_desc,
                parameters: s.input_schema.unwrap_or_else(|| json!({"type": "object"})),
            }
        })
        .collect();

    let user_content = if attachment_context_blocks.is_empty() {
        effective_prompt.to_owned()
    } else {
        format!(
            "{effective_prompt}\n\n[Attached Files (saved locally in workspace; inspect with read_file/run_command if needed)]:\n{}",
            attachment_context_blocks.join("\n")
        )
    };

    let mut messages = vec![
        json!({"role": "system", "content": sys_text}),
        json!({"role": "user", "content": user_content}),
    ];
    let mut traces = Vec::new();
    let mut last_telemetry: Option<ResolvedTelemetry> = None;
    let cap = max_steps.clamp(1, 20);

    for step in 1..=cap {
        let (prompt, _) = messages_to_prompt(&messages, Some(&tool_defs), None);
        let router = state.router.read().expect("router lock").clone();
        let (raw_reply, step_tel) = router
            .generate_with_telemetry_and_files(
                model,
                &prompt,
                uploaded_file_refs.clone(),
                account_id.clone(),
            )
            .await
            .map_err(|e| e.to_string())?;
        if step_tel.is_some() {
            last_telemetry = step_tel;
        }

        let (clean_reply, calls) = parse_tool_calls(&raw_reply);
        if calls.is_empty() {
            let final_reply = if clean_reply.is_empty() {
                omni_gemini::clean_text(&raw_reply, true)
            } else {
                omni_gemini::clean_text(&clean_reply, true)
            };
            return Ok(AgentLoopResult {
                reply: final_reply,
                steps: traces,
                activated_skill,
                model_telemetry: last_telemetry,
                attachments: attachment_summaries,
            });
        }

        messages.push(json!({
            "role": "assistant",
            "content": clean_reply,
            "tool_calls": calls.iter().map(|c| json!({
                "id": c.id,
                "type": "function",
                "function": {"name": c.name, "arguments": c.arguments.to_string()}
            })).collect::<Vec<_>>()
        }));

        for call in calls {
            let res = state
                .executor
                .execute(&call.name, &call.arguments, None)
                .await;
            let _ = state.sse_tx.send(json!({
                "type": "agent_step",
                "step": step,
                "tool": call.name,
                "ok": res.ok,
            }));
            traces.push(AgentStepTrace {
                step,
                tool: call.name.clone(),
                ok: res.ok,
                output_preview: res.output.chars().take(200).collect(),
            });
            messages.push(json!({
                "role": "tool",
                "tool_call_id": call.id,
                "name": call.name,
                "content": res.output,
            }));
        }
    }

    Ok(AgentLoopResult {
        reply: "Reached max agent loop steps.".to_owned(),
        steps: traces,
        activated_skill,
        model_telemetry: last_telemetry,
        attachments: attachment_summaries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sanitize_attachment_filename() {
        assert_eq!(sanitize_attachment_filename("../../secret/deck final.pptx"), "deck_final.pptx");
        assert_eq!(sanitize_attachment_filename("C:\\Users\\demo\\laporan 2026.pdf"), "laporan_2026.pdf");
        assert_eq!(sanitize_attachment_filename("..."), "attachment.bin");
    }

    #[test]
    fn test_decode_attachment_base64_plain_and_data_url() {
        let (raw, mime) = decode_attachment_base64("SGVsbG8=").unwrap();
        assert_eq!(raw, b"Hello");
        assert_eq!(mime, None);

        let (raw2, mime2) =
            decode_attachment_base64("data:application/pdf;base64,JVBERi0xLjc=").unwrap();
        assert_eq!(raw2, b"%PDF-1.7");
        assert_eq!(mime2.as_deref(), Some("application/pdf"));

        assert!(decode_attachment_base64("").is_err());
        assert!(decode_attachment_base64("!!!not-base64!!!").is_err());
    }
}
