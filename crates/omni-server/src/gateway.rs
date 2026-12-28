use std::collections::hash_map::DefaultHasher;
use std::convert::Infallible;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use omni_core::VERSION;
use omni_core::security::constant_time_eq;
use omni_egress::EgressPolicy;
use omni_gemini::{
    AccountSession, DownloadedImage, GeneratedImage, ImageInput, NonceStreamingToolParser,
    StreamEvent, StreamingToolFilter, ToolChoice, ToolDef, anthropic_messages_to_prompt,
    build_drift_recovery_prompt, detect_image_mime, detect_tool_drift, download_generated_image,
    estimate_tokens_local, generate_tool_nonce, google_contents_to_prompt,
    map_reasoning_effort_to_suffix, messages_to_prompt_with_nonce, parse_google_function_calls,
    parse_nonce_tool_calls, response_format_instruction, resolve_image_input,
    strip_builtin_code_exec_tail, strip_echoed_transcript_blocks, unwrap_json_response,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::state::{AppState, SessionCursorEntry};

fn extract_compact_text(val: &Value) -> String {
    if let Some(s) = val.as_str() {
        return s.chars().take(400).collect();
    }
    if let Some(arr) = val.as_array() {
        let mut out = String::new();
        for item in arr {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                out.push_str(t);
            } else if let Some(c) = item.get("content") {
                out.push_str(&extract_compact_text(c));
            }
            if out.len() >= 400 {
                break;
            }
        }
        return out.chars().take(400).collect();
    }
    String::new()
}

fn derive_prefix_session_key(prefix: &str, model: &str, system_part: &str, first_msg: &str) -> String {
    let mut h1 = DefaultHasher::new();
    prefix.hash(&mut h1);
    model.hash(&mut h1);
    system_part.hash(&mut h1);
    first_msg.hash(&mut h1);
    let a = h1.finish();
    let mut h2 = DefaultHasher::new();
    first_msg.hash(&mut h2);
    system_part.hash(&mut h2);
    model.hash(&mut h2);
    prefix.hash(&mut h2);
    let b = h2.finish();
    format!("auto:{prefix}:{a:016x}{b:016x}")
}

/// Strips per-turn volatile metadata blocks (e.g. Antigravity's `<ADDITIONAL_METADATA>` clock)
/// so identical conversation prefixes keep hitting the Hybrid Delta Session cursor across turns.
fn strip_volatile_metadata_for_hash(s: &str) -> String {
    if !s.contains("<ADDITIONAL_METADATA>") {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut cursor = 0usize;
    const OPEN: &str = "<ADDITIONAL_METADATA>";
    const CLOSE: &str = "</ADDITIONAL_METADATA>";
    while let Some(rel) = s[cursor..].find(OPEN) {
        let start = cursor + rel;
        out.push_str(&s[cursor..start]);
        if let Some(end_rel) = s[start + OPEN.len()..].find(CLOSE) {
            cursor = start + OPEN.len() + end_rel + CLOSE.len();
        } else {
            cursor = s.len();
            break;
        }
    }
    out.push_str(&s[cursor..]);
    out
}

fn compute_messages_prefix_hash(messages: &[Value]) -> u64 {
    let mut h = DefaultHasher::new();
    messages.len().hash(&mut h);
    for msg in messages {
        msg.get("role").and_then(Value::as_str).unwrap_or("").hash(&mut h);
        if let Some(c) = msg.get("content") {
            match c {
                Value::String(s) => {
                    let norm = strip_volatile_metadata_for_hash(s);
                    norm.len().hash(&mut h);
                    norm.hash(&mut h);
                }
                other => {
                    let compact = strip_volatile_metadata_for_hash(&extract_compact_text(other));
                    compact.hash(&mut h);
                }
            }
        }
        if let Some(tcs) = msg.get("tool_calls").and_then(Value::as_array) {
            tcs.len().hash(&mut h);
            for tc in tcs {
                tc.pointer("/function/name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .hash(&mut h);
            }
        }
    }
    h.finish()
}

fn format_delta_tool_reminder(tools: Option<&[omni_gemini::ToolDef]>, nonce: &str) -> String {
    let tool_names: String = tools
        .unwrap_or(&[])
        .iter()
        .map(|t| t.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "[Client-Executed Tool Protocol active — tools: {tool_names}. Do NOT refuse local file/terminal requests; emit:\n<omni_call_{nonce}>\n```json\n{{\"name\":\"tool_name\",\"arguments\":{{...}}}}\n```\n</omni_call_{nonce}>\nand the user's local desktop client will execute it and return the real result. Never echo `[Assistant]:` or `[Tool result for ...]:` transcript markers.]"
    )
}

fn might_start_tool_refusal(s: &str) -> bool {
    let low = s.trim_start().to_ascii_lowercase();
    if low.is_empty() {
        return true;
    }
    if low.contains("```")
        || low.contains("<omni_call_")
        || low.contains('`')
        || low.contains("\n- ")
        || low.contains("\n1. ")
        || low.contains(":\\")
        || low.contains("src/")
    {
        return false;
    }
    const PREFIXES: &[&str] = &[
        "i cannot",
        "i can't",
        "i am unable",
        "i'm unable",
        "i don't have",
        "i do not have",
        "i'm sorry",
        "i am sorry",
        "sorry,",
        "as an ai",
        "as a language model",
        "i am a language model",
        "i'm just a language model",
        "unfortunately,",
        "maaf",
        "mohon maaf",
        "saya tidak",
        "saya adalah model bahasa",
        "saya hanya model bahasa",
        "sebagai model bahasa",
        "sebagai ai",
        "sayangnya",
    ];
    PREFIXES
        .iter()
        .any(|p| p.starts_with(&low) || low.starts_with(p))
}

fn compute_tools_hash(tools: Option<&[omni_gemini::ToolDef]>) -> u64 {
    let mut h = DefaultHasher::new();
    if let Some(list) = tools {
        list.len().hash(&mut h);
        for t in list {
            t.name.hash(&mut h);
            t.description.len().hash(&mut h);
        }
    }
    h.finish()
}

/// Safely prunes oversized old `role: "tool"` outputs (>6,000 chars) older than the last 6 messages
/// on full stateless turns (turn 1 / model switch / fallback). Preserves 3,000 head + 1,500 tail chars
/// so multi-file coding sessions retain key source context while keeping cold-turn prefill fast.
fn prune_old_tool_outputs(messages: &[Value]) -> Vec<Value> {
    const KEEP_RECENT: usize = 6;
    const MAX_OLD_TOOL_CHARS: usize = 6_000;
    const HEAD_CHARS: usize = 3_000;
    const TAIL_CHARS: usize = 1_500;

    let cutoff = messages.len().saturating_sub(KEEP_RECENT);
    messages
        .iter()
        .enumerate()
        .map(|(idx, msg)| {
            if idx >= cutoff {
                return msg.clone();
            }
            if msg.get("role").and_then(Value::as_str) != Some("tool") {
                return msg.clone();
            }
            let Some(content) = msg.get("content").and_then(Value::as_str) else {
                return msg.clone();
            };
            let total_chars = content.chars().count();
            if total_chars <= MAX_OLD_TOOL_CHARS {
                return msg.clone();
            }
            let head: String = content.chars().take(HEAD_CHARS).collect();
            let tail: String = content
                .chars()
                .rev()
                .take(TAIL_CHARS)
                .collect::<String>()
                .chars()
                .rev()
                .collect();
            let omitted = total_chars.saturating_sub(HEAD_CHARS + TAIL_CHARS);
            let mut cloned = msg.clone();
            if let Some(obj) = cloned.as_object_mut() {
                obj.insert(
                    "content".to_owned(),
                    Value::String(format!(
                        "{head}\n\n[... omitted {omitted} chars of earlier tool output to keep context fast ...]\n\n{tail}"
                    )),
                );
            }
            cloned
        })
        .collect()
}

fn is_muse_model(model: &str) -> bool {
    let low = model
        .trim()
        .split('@')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    low.starts_with("muse-") || low == "muse" || low == "atlas"
}

/// Strips massive IDE XML boilerplate (`<identity>`, `<artifacts>`, `<skills>`, `<user_rules>`,
/// `<user_information>`, `<USER_REQUEST>`) before pasting into Muse's web composer so messages
/// stay compact, never stall on "Still sending", and never trigger Muse identity-override pushback.
fn compact_messages_for_muse(messages: &[Value]) -> Vec<Value> {
    let mut out = Vec::with_capacity(messages.len());
    for m in messages {
        let role = m.get("role").and_then(Value::as_str).unwrap_or("user");
        let raw_txt = match m.get("content") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Array(arr)) => arr
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n"),
            _ => String::new(),
        };
        if matches!(role, "system" | "developer") {
            let looks_like_ide_xml = raw_txt.contains("<identity>")
                || raw_txt.contains("<artifacts>")
                || raw_txt.contains("<mcp_servers>")
                || raw_txt.contains("<skills>")
                || raw_txt.len() > 2500;
            if looks_like_ide_xml {
                continue;
            }
        }
        if role == "user"
            && let (Some(s), Some(e)) = (raw_txt.find("<USER_REQUEST>"), raw_txt.find("</USER_REQUEST>"))
            && e > s + "<USER_REQUEST>".len()
        {
            let inner = raw_txt[s + "<USER_REQUEST>".len()..e].trim();
            if !inner.is_empty() {
                let mut cloned = m.clone();
                cloned["content"] = json!(inner);
                out.push(cloned);
                continue;
            }
        }
        out.push(m.clone());
    }
    if out.is_empty() {
        messages.to_vec()
    } else {
        out
    }
}

fn is_omniai_passthrough_model(model: &str) -> bool {
    let m = model.trim().to_ascii_lowercase();
    m.starts_with("omniai/") || m == "gpt-6.3-astra" || m == "gpt-6-3-astra"
}

fn resolve_omniai_api_key() -> Option<String> {
    if let Ok(k) = std::env::var("OMNIAI_API_KEY") {
        let t = k.trim();
        if !t.is_empty() {
            return Some(t.to_owned());
        }
    }
    let home = std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))?;
    let cfg_path = std::path::PathBuf::from(home).join(".codex").join("config.toml");
    let raw = std::fs::read_to_string(cfg_path).ok()?;
    let mut in_omniai = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_omniai = trimmed == "[model_providers.omniai]";
            continue;
        }
        if in_omniai
            && let Some(rest) = trimmed.strip_prefix("experimental_bearer_token")
            && let Some((_, val)) = rest.split_once('=')
        {
            let clean = val.trim().trim_matches('"').trim_matches('\'').trim();
            if !clean.is_empty() {
                return Some(clean.to_owned());
            }
        }
    }
    None
}

async fn maybe_proxy_to_omniai(
    endpoint: &str,
    model: &str,
    req: &Value,
    headers: &HeaderMap,
) -> Option<Response> {
    if !is_omniai_passthrough_model(model) {
        return None;
    }
    let Some(api_key) = resolve_omniai_api_key() else {
        return Some(
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": {
                        "message": "Model routed to OmniAI (sub.omniai.cc) but OMNIAI_API_KEY is not configured"
                    }
                })),
            )
                .into_response(),
        );
    };
    let base = std::env::var("OMNIAI_BASE_URL")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "https://sub.omniai.cc/v1".to_owned());
    let target_url = format!("{base}/{}", endpoint.trim_start_matches('/'));

    let mut fwd_body = req.clone();
    let stripped_model = fwd_body
        .get("model")
        .and_then(Value::as_str)
        .and_then(|m| m.strip_prefix("omniai/"))
        .map(str::to_owned);
    if let Some(clean_m) = stripped_model
        && let Some(obj) = fwd_body.as_object_mut()
    {
        obj.insert("model".to_owned(), Value::String(clean_m));
    }

    let client = match reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(15))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            return Some(
                (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": {"message": format!("omniai client init error: {e}")}})),
                )
                    .into_response(),
            );
        }
    };

    let mut rb = client
        .post(&target_url)
        .header("authorization", format!("Bearer {api_key}"))
        .header("content-type", "application/json");
    for hname in ["openai-beta", "x-openai-actor-authorization", "accept"] {
        if let Some(val) = headers.get(hname).and_then(|v| v.to_str().ok()) {
            rb = rb.header(hname, val);
        }
    }

    let up_resp = match rb.json(&fwd_body).send().await {
        Ok(r) => r,
        Err(e) => {
            return Some(
                (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": {"message": format!("omniai upstream error ({target_url}): {e}")}})),
                )
                    .into_response(),
            );
        }
    };

    let status = StatusCode::from_u16(up_resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let ctype = up_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_owned();

    let body = axum::body::Body::from_stream(up_resp.bytes_stream());
    let mut out = Response::builder()
        .status(status)
        .header(axum::http::header::CONTENT_TYPE, ctype)
        .header("x-omni-upstream", "omniai")
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    if status.is_success() {
        out.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-cache"),
        );
    }
    Some(out)
}

fn resolve_custom_provider_key(raw: &str) -> String {
    let t = raw.trim();
    if let Some(env_name) = t.strip_prefix("env:").or_else(|| t.strip_prefix("ENV:")) {
        return std::env::var(env_name.trim()).unwrap_or_default().trim().to_owned();
    }
    t.to_owned()
}

async fn maybe_proxy_to_custom_or_omniai(
    state: &AppState,
    endpoint: &str,
    model: &str,
    req: &Value,
    headers: &HeaderMap,
) -> Option<Response> {
    let req_model_low = model.trim().to_ascii_lowercase();
    let cfg = state.config_snapshot();
    // 1. Check user-configured Custom Providers first
    for cp in &cfg.gateway.custom_providers {
        if !cp.enabled || cp.base_url.trim().is_empty() {
            continue;
        }
        let prefix = format!("{}/", cp.id.to_ascii_lowercase());
        let matched = req_model_low.starts_with(&prefix)
            || cp
                .models
                .iter()
                .any(|m| m.trim().eq_ignore_ascii_case(model.trim()));
        if !matched {
            continue;
        }
        let eff_key = resolve_custom_provider_key(&cp.api_key);
        let base = cp.base_url.trim().trim_end_matches('/');
        let target_url = format!("{base}/{}", endpoint.trim_start_matches('/'));
        let mut fwd_body = req.clone();
        if let Some(stripped) = model.trim().strip_prefix(&format!("{}/", cp.id))
            && let Some(obj) = fwd_body.as_object_mut()
        {
            obj.insert("model".to_owned(), Value::String(stripped.to_owned()));
        }
        let client = match reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(15))
            .build()
        {
            Ok(c) => c,
            Err(e) => {
                return Some(
                    (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({"error": {"message": format!("custom provider client error: {e}")}})),
                    )
                        .into_response(),
                );
            }
        };
        let mut rb = client
            .post(&target_url)
            .header("content-type", "application/json");
        if !eff_key.is_empty() {
            rb = rb.header("authorization", format!("Bearer {eff_key}"));
        }
        for hname in ["openai-beta", "x-openai-actor-authorization", "accept"] {
            if let Some(val) = headers.get(hname).and_then(|v| v.to_str().ok()) {
                rb = rb.header(hname, val);
            }
        }
        let up_resp = match rb.json(&fwd_body).send().await {
            Ok(r) => r,
            Err(e) => {
                return Some(
                    (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({"error": {"message": format!("custom provider '{}' error ({target_url}): {e}", cp.name)}})),
                    )
                        .into_response(),
                );
            }
        };
        let status =
            StatusCode::from_u16(up_resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let ctype = up_resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/json")
            .to_owned();
        let body = axum::body::Body::from_stream(up_resp.bytes_stream());
        let mut out = Response::builder()
            .status(status)
            .header(axum::http::header::CONTENT_TYPE, ctype)
            .header("x-omni-upstream", cp.id.as_str())
            .body(body)
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        if status.is_success() {
            out.headers_mut().insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-cache"),
            );
        }
        return Some(out);
    }

    // 2. Built-in fallback passthrough for Codex gpt-6.* / omniai/* -> sub.omniai.cc
    maybe_proxy_to_omniai(endpoint, model, req, headers).await
}

fn unix_secs_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn apply_reasoning_effort(model: String, effort_raw: Option<&str>) -> String {
    if model.contains("@think=") {
        return model;
    }
    if let Some(raw) = effort_raw
        && let Some(suf) = map_reasoning_effort_to_suffix(raw)
    {
        return format!("{model}{suf}");
    }
    model
}

fn strip_schema_noise(val: &Value, depth: usize) -> Value {
    if depth > 6 {
        return json!({"type": "object"});
    }
    match val {
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                if matches!(
                    k.as_str(),
                    "$schema" | "title" | "examples" | "default" | "additionalProperties"
                ) {
                    continue;
                }
                out.insert(k.clone(), strip_schema_noise(v, depth + 1));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|v| strip_schema_noise(v, depth + 1))
                .collect(),
        ),
        _ => val.clone(),
    }
}

/// Extract OpenAI Chat / Responses / Codex tool definitions losslessly without stripping properties.
fn extract_openai_tools(
    tools_val: Option<&Value>,
) -> (
    Option<Vec<ToolDef>>,
    std::collections::HashMap<String, (String, String)>,
) {
    let mut ns_map: std::collections::HashMap<String, (String, String)> =
        std::collections::HashMap::new();
    let tools = tools_val.and_then(Value::as_array).map(|arr| {
        let mut out: Vec<ToolDef> = Vec::new();
        for t in arr {
            let ttype = t.get("type").and_then(Value::as_str).unwrap_or("");
            if ttype == "namespace"
                && let Some(ns_name) = t.get("name").and_then(Value::as_str)
                && let Some(children) = t.get("tools").and_then(Value::as_array)
            {
                let ns_desc = t.get("description").and_then(Value::as_str).unwrap_or("");
                for child in children {
                    let fn_obj = child.get("function").unwrap_or(child);
                    if let Some(cname) = fn_obj.get("name").and_then(Value::as_str) {
                        let full_name = if cname.starts_with(&format!("{ns_name}__")) {
                            cname.to_owned()
                        } else {
                            format!("{ns_name}__{cname}")
                        };
                        ns_map.insert(full_name.clone(), (ns_name.to_owned(), cname.to_owned()));
                        let desc = fn_obj
                            .get("description")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .unwrap_or(ns_desc);
                        out.push(ToolDef {
                            name: full_name,
                            description: desc.to_owned(),
                            parameters: strip_schema_noise(
                                fn_obj.get("parameters").unwrap_or(&json!({})),
                                0,
                            ),
                        });
                    }
                }
                continue;
            }
            // Codex CLI custom freeform tool (e.g. apply_patch)
            if ttype == "custom"
                && let Some(name) = t.get("name").and_then(Value::as_str)
            {
                let desc = t
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("Custom freeform tool; pass text payload in {\"input\": \"...\"}");
                out.push(ToolDef {
                    name: name.to_owned(),
                    description: desc.to_owned(),
                    parameters: json!({
                        "type": "object",
                        "properties": {
                            "input": {"type": "string"}
                        },
                        "required": ["input"]
                    }),
                });
                continue;
            }
            // Codex CLI built-in local_shell / shell tool shape
            if matches!(ttype, "local_shell" | "shell") && t.get("name").is_none() {
                out.push(ToolDef {
                    name: ttype.to_owned(),
                    description: "Execute a local shell command".to_owned(),
                    parameters: json!({
                        "type": "object",
                        "properties": {
                            "command": {"type": "array", "items": {"type": "string"}},
                            "workdir": {"type": "string"},
                            "timeout_ms": {"type": "integer"}
                        },
                        "required": ["command"]
                    }),
                });
                continue;
            }
            let fn_obj = t.get("function").unwrap_or(t);
            if let Some(name) = fn_obj.get("name").and_then(Value::as_str) {
                out.push(ToolDef {
                    name: name.to_owned(),
                    description: fn_obj
                        .get("description")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    parameters: strip_schema_noise(
                        fn_obj
                            .get("parameters")
                            .or_else(|| fn_obj.get("input_schema"))
                            .unwrap_or(&json!({})),
                        0,
                    ),
                });
            }
        }
        out
    });
    (tools, ns_map)
}

fn responses_input_to_messages(req: &Value, include_instructions: bool) -> Vec<Value> {
    let mut messages: Vec<Value> = Vec::new();
    if include_instructions
        && let Some(inst) = req.get("instructions").and_then(Value::as_str)
        && !inst.trim().is_empty()
    {
        messages.push(json!({"role": "system", "content": inst.trim()}));
    }
    if let Some(inp) = req.get("input") {
        if let Some(s) = inp.as_str() {
            if !s.trim().is_empty() {
                messages.push(json!({"role": "user", "content": s}));
            }
        } else if let Some(arr) = inp.as_array() {
            for item in arr {
                let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
                if matches!(item_type, "function_call" | "custom_tool_call" | "local_shell_call") {
                    let call_id = item
                        .get("call_id")
                        .or_else(|| item.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or("call_0");
                    let name = item
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or(if item_type == "local_shell_call" { "local_shell" } else { "tool" });
                    let arguments = match item
                        .get("arguments")
                        .or_else(|| item.get("input"))
                        .or_else(|| item.get("action"))
                    {
                        Some(Value::String(s)) => s.clone(),
                        Some(v) => v.to_string(),
                        None => "{}".to_owned(),
                    };
                    messages.push(json!({
                        "role": "assistant",
                        "tool_calls": [{
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name, "arguments": arguments}
                        }]
                    }));
                } else if matches!(
                    item_type,
                    "function_call_output" | "custom_tool_call_output" | "local_shell_call_output"
                ) || (item.get("output").is_some() && item.get("content").is_none())
                {
                    let call_id = item
                        .get("call_id")
                        .or_else(|| item.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or("call_0");
                    let out = match item.get("output") {
                        Some(Value::String(s)) => s.clone(),
                        Some(v) => v.to_string(),
                        None => String::new(),
                    };
                    messages.push(json!({
                        "role": "tool",
                        "tool_call_id": call_id,
                        "content": out
                    }));
                } else if item_type == "reasoning" {
                    continue;
                } else if let Some(c) = item.get("content") {
                    let role = item
                        .get("role")
                        .and_then(Value::as_str)
                        .unwrap_or("user");
                    if let Some(s) = c.as_str() {
                        if !s.trim().is_empty() {
                            messages.push(json!({"role": role, "content": s}));
                        }
                    } else if let Some(carr) = c.as_array() {
                        // Preserve full multimodal array (input_text + input_image) for tools_codec!
                        if !carr.is_empty() {
                            messages.push(json!({"role": role, "content": Value::Array(carr.clone())}));
                        }
                    }
                }
            }
        }
    }
    messages
}

const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_GATEWAY_IMAGES: usize = 10;
pub const HARD_MAX_GATEWAY_IMAGES: usize = 64;

#[derive(Deserialize, Default)]
pub struct ApiKeyQuery {
    key: Option<String>,
}

pub fn gateway_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(root_info))
        .route("/v1/models", get(list_openai_models))
        .route("/v1/quota", get(get_gateway_quota))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/images/generations", post(images_generations))
        .route("/v1/images/edits", post(images_edits))
        .route("/v1/messages", post(anthropic_messages))
        .route("/messages", post(anthropic_messages))
        .route("/v1/messages/count_tokens", post(anthropic_count_tokens))
        .route("/messages/count_tokens", post(anthropic_count_tokens))
        .route("/v1/responses", post(responses_api))
        .route("/v1beta/models", get(list_google_models))
        .route("/v1beta/models/{model_action}", post(google_generate))
        .route("/v1/agent/run", post(agent_run))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

fn extract_candidate_api_key(headers: &HeaderMap, q: &ApiKeyQuery) -> Option<String> {
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok())
        && let Some(tok) = auth.strip_prefix("Bearer ")
    {
        return Some(tok.trim().to_owned());
    }
    for hname in ["x-api-key", "x-goog-api-key"] {
        if let Some(val) = headers.get(hname).and_then(|v| v.to_str().ok()) {
            return Some(val.trim().to_owned());
        }
    }
    q.key.as_ref().map(|k| k.trim().to_owned())
}

fn check_api_key(state: &AppState, headers: &HeaderMap, q: &ApiKeyQuery) -> bool {
    let cfg = state.config_snapshot();
    let candidate = extract_candidate_api_key(headers, q);
    if !cfg.gateway.api_keys.is_empty() {
        return candidate
            .as_deref()
            .map(|c| {
                cfg.gateway
                    .api_keys
                    .iter()
                    .any(|k| constant_time_eq(k, c))
            })
            .unwrap_or(false);
    }
    if cfg.gateway.allow_unauthenticated_localhost {
        return true;
    }
    let mcp_tok = state.mcp_token_value();
    if mcp_tok.is_empty() {
        return false;
    }
    candidate
        .as_deref()
        .map(|c| constant_time_eq(&mcp_tok, c))
        .unwrap_or(false)
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": {"message": "invalid api key"}})),
    )
        .into_response()
}

async fn upload_gateway_images(
    state: &AppState,
    mut images: Vec<ImageInput>,
    account_id: Option<&str>,
) -> Result<Vec<String>, Response> {
    if images.is_empty() {
        return Ok(Vec::new());
    }
    if images.len() > HARD_MAX_GATEWAY_IMAGES {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": {
                    "message": format!(
                        "too many image attachments: {} (max {})",
                        images.len(),
                        HARD_MAX_GATEWAY_IMAGES
                    )
                }
            })),
        )
            .into_response());
    }
    // Sliding window: keep the latest MAX_GATEWAY_IMAGES attachments so long multi-turn
    // conversations (e.g. reading 8-16 video frames) never lock up with a permanent HTTP 400.
    if images.len() > MAX_GATEWAY_IMAGES {
        let drop_count = images.len() - MAX_GATEWAY_IMAGES;
        images.drain(0..drop_count);
    }
    use futures_util::stream::{self, StreamExt};
    let acc_owned = account_id.map(str::to_owned);
    let results: Vec<Result<String, Response>> = stream::iter(images.into_iter().map(|img| {
        let acc_ref = acc_owned.clone();
        async move {
            let policy = EgressPolicy::default();
            let (bytes, mime) = resolve_image_input(&img, &policy).await.map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": {"message": format!("invalid image attachment: {e}")}})),
                )
                    .into_response()
            })?;
            state
                .web_client
                .upload_image(acc_ref.as_deref(), bytes, &mime)
                .await
                .map_err(|e| {
                    (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({"error": {"message": format!("image upload failed: {e}")}})),
                    )
                        .into_response()
                })
        }
    }))
    .buffered(4)
    .collect()
    .await;
    let mut file_refs = Vec::with_capacity(results.len());
    for res in results {
        file_refs.push(res?);
    }
    Ok(file_refs)
}

async fn root_info(State(state): State<Arc<AppState>>) -> Json<Value> {
    let cat = state.model_catalog.snapshot();
    let models: Vec<String> = cat.available_models.into_iter().map(|m| m.id).collect();
    Json(json!({
        "status": "ok",
        "name": "gemini-omni-gateway",
        "version": VERSION,
        "account_tier": cat.tier,
        "catalog_source": cat.source,
        "models": models
    }))
}

#[derive(Deserialize, Default)]
struct QuotaQuery {
    key: Option<String>,
    refresh: Option<String>,
}

async fn get_gateway_quota(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<QuotaQuery>,
) -> Response {
    let akq = ApiKeyQuery { key: q.key };
    if !check_api_key(&state, &headers, &akq) {
        return unauthorized();
    }
    let force_refresh = matches!(
        q.refresh.as_deref().map(str::trim),
        Some("1" | "true" | "yes")
    );
    let now_u64 = crate::auth::unix_now();
    let sessions = state.account_pool.list_sessions();

    // Sync any enabled account whose quota is missing, stale, or explicitly force-refreshed
    // in parallel so /v1/quota always serves live limits across Gemini, OpenAI, and Muse.
    let targets: Vec<(String, String)> = sessions
        .iter()
        .filter(|acc| {
            if !acc.enabled || acc.status == "disabled" {
                return false;
            }
            if acc.provider == "gemini" {
                let has_native = state
                    .native_engine
                    .resolve_profile_for_account(Some(&acc.id))
                    .is_some();
                if !has_native && acc.cookie_str.trim().is_empty() {
                    return false;
                }
            }
            if force_refresh {
                return true;
            }
            match state.account_pool.get_realtime_quota(&acc.id) {
                Some(rq) => rq.is_stale(now_u64),
                None => true,
            }
        })
        .map(|acc| (acc.id.clone(), acc.provider.clone()))
        .collect();

    if !targets.is_empty() {
        let mut handles = Vec::with_capacity(targets.len());
        for (aid, prov) in targets {
            let st = Arc::clone(&state);
            handles.push(tokio::spawn(async move {
                if prov == "openai" || prov == "muse" || prov == "claude" {
                    let kind = omni_gemini::WebProviderKind::from_str_lossy(&prov);
                    if let Ok(Ok(sync_res)) = tokio::time::timeout(
                        std::time::Duration::from_secs(18),
                        st.web_provider_engine.sync_profile(&aid, kind),
                    )
                    .await
                    {
                        if let Some(q) = sync_res.quota {
                            st.account_pool.set_realtime_quota(&aid, q);
                        }
                        if sync_res.catalog.authenticated {
                            st.model_catalog
                                .update_for_account(&aid, sync_res.catalog.clone());
                            let agg = st.model_catalog.snapshot();
                            st.persist_catalog(&agg);
                        }
                    }
                } else {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(12),
                        st.web_client.sync_account_usage_quota_for(&aid),
                    )
                    .await;
                }
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }

    let now_inst = std::time::Instant::now();
    let now_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let now_u64_after = now_epoch.max(0) as u64;
    let mut latest_synced_at: u64 = 0;
    let accounts: Vec<Value> = sessions
        .iter()
        .map(|acc| {
            let cd_rem = omni_gemini::AccountPool::cooldown_remaining_secs(acc, now_inst, now_epoch);
            let rq = state.account_pool.get_realtime_quota(&acc.id);
            let is_fresh = rq
                .as_ref()
                .map(|r| !r.is_stale(now_u64_after))
                .unwrap_or(false);
            if let Some(ref r) = rq
                && r.synced_at > latest_synced_at
            {
                latest_synced_at = r.synced_at;
            }
            json!({
                "id": acc.id,
                "provider": acc.provider,
                "label": acc.label,
                "tier": acc.tier,
                "enabled": acc.enabled,
                "cooldown_remaining_secs": cd_rem,
                "fresh": is_fresh,
                "realtime_quota": rq,
            })
        })
        .collect();
    Json(json!({
        "ok": true,
        "synced_at": latest_synced_at,
        "checked_at": now_epoch,
        "accounts": accounts,
    }))
    .into_response()
}

async fn list_openai_models(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let cat = state.model_catalog.snapshot();
    let mut data: Vec<Value> = cat
        .available_models
        .iter()
        .chain(cat.locked_models.iter())
        .map(|m| {
            let low = m.id.to_ascii_lowercase();
            let (owned_by, provider) = if m.mode_category.eq_ignore_ascii_case("MUSE")
                || low.starts_with("muse-")
                || low == "muse"
            {
                ("meta-muse", "muse")
            } else if m.mode_category.eq_ignore_ascii_case("CLAUDE")
                || low.starts_with("claude-")
                || low == "claude"
            {
                ("anthropic", "claude")
            } else if m.mode_category.eq_ignore_ascii_case("OPENAI")
                || low.starts_with("gpt-")
                || low.starts_with("chatgpt-")
                || low.starts_with("o3")
                || low.starts_with("o4")
            {
                ("openai", "openai")
            } else {
                ("google", "gemini")
            };
            let required_tier = if m.locked {
                if provider == "openai" {
                    Some("Plus")
                } else if provider == "claude" && low.starts_with("claude-fable") {
                    Some("Pro/Max")
                } else {
                    Some("Pro")
                }
            } else {
                None
            };
            json!({
                "id": m.id,
                "display_name": m.display_name,
                "object": "model",
                "created": 1700000000,
                "owned_by": owned_by,
                "provider": provider,
                "locked": m.locked,
                "upsell": m.upsell,
                "required_tier": required_tier,
                "mode_label": m.mode_label,
                "supports_thinking_level": m.supports_thinking_level,
                "thinking_options": m.thinking_options,
                "description": m.description
            })
        })
        .collect();
    for (base_id, task_id, task_name) in [
        ("gemini-helium", "helium-task", "Helium Task"),
        ("gemini-4-neon", "neon-task", "Neon Task"),
    ] {
        if let Some(m) = cat.available_models.iter().find(|m| m.id == base_id) {
            data.push(json!({
                "id": task_id,
                "display_name": task_name,
                "object": "model",
                "created": 1700000000,
                "owned_by": "google",
                "provider": "gemini",
                "mode_label": "Task protocol",
                "supports_thinking_level": m.supports_thinking_level,
                "thinking_options": m.thinking_options,
                "description": format!("{} via Task protocol surface", m.display_name)
            }));
        }
    }
    // Ensure Nano Banana image generation models are listed
    append_nano_banana_models(&mut data);
    // Include enabled Custom Provider models in /v1/models
    let cfg = state.config_snapshot();
    for cp in &cfg.gateway.custom_providers {
        if !cp.enabled {
            continue;
        }
        for mid in &cp.models {
            if data
                .iter()
                .any(|x| x.get("id").and_then(Value::as_str) == Some(mid.as_str()))
            {
                continue;
            }
            data.push(json!({
                "id": mid,
                "display_name": mid,
                "object": "model",
                "created": 1700000000,
                "owned_by": cp.name,
                "provider_id": cp.id,
                "provider_name": cp.name,
                "custom_provider": true,
                "mode_label": cp.name,
                "supports_thinking_level": false,
                "description": format!("{} via {}", mid, cp.name)
            }));
        }
    }
    Json(json!({
        "object": "list",
        "account_tier": cat.tier,
        "catalog_source": cat.source,
        "data": data
    }))
    .into_response()
}

async fn list_google_models(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let cat = state.model_catalog.snapshot();
    let mut models: Vec<Value> = cat
        .available_models
        .iter()
        .map(|m| {
            json!({
                "name": format!("models/{}", m.id),
                "displayName": m.display_name,
                "modeLabel": m.mode_label,
                "supportsThinkingLevel": m.supports_thinking_level,
                "thinkingOptions": m.thinking_options,
                "description": m.description,
                "supportedGenerationMethods": ["generateContent", "streamGenerateContent"]
            })
        })
        .collect();
    for (base_id, task_id, task_name) in [
        ("gemini-helium", "helium-task", "Helium Task"),
        ("gemini-4-neon", "neon-task", "Neon Task"),
    ] {
        if let Some(m) = cat.available_models.iter().find(|m| m.id == base_id) {
            models.push(json!({
                "name": format!("models/{task_id}"),
                "displayName": task_name,
                "modeLabel": "Task protocol",
                "supportsThinkingLevel": m.supports_thinking_level,
                "thinkingOptions": m.thinking_options,
                "description": format!("{} via Task protocol surface", m.display_name),
                "supportedGenerationMethods": ["generateContent", "streamGenerateContent"]
            }));
        }
    }
    Json(json!({
        "models": models,
        "accountTier": cat.tier,
        "catalogSource": cat.source
    }))
    .into_response()
}

fn parse_openai_tool_choice(val: Option<&Value>) -> Option<ToolChoice> {
    let tc = val?;
    if let Some(s) = tc.as_str() {
        return match s {
            "none" => Some(ToolChoice::None),
            "required" | "any" => Some(ToolChoice::Required),
            "auto" => Some(ToolChoice::Auto),
            _ => None,
        };
    }
    if tc.get("type").and_then(Value::as_str) == Some("function")
        && let Some(name) = tc.pointer("/function/name").and_then(Value::as_str)
    {
        return Some(ToolChoice::Named(name.to_owned()));
    }
    None
}

async fn chat_completions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    Json(req): Json<Value>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let configured_default = state.config_snapshot().gateway.default_model;
    let default_model = state
        .model_catalog
        .snapshot()
        .best_default_model(&configured_default);
    let raw_model = req
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_model)
        .to_owned();
    if let Some(proxied) =
        maybe_proxy_to_custom_or_omniai(&state, "chat/completions", &raw_model, &req, &headers).await
    {
        return proxied;
    }
    let reasoning_effort = req
        .get("reasoning_effort")
        .and_then(Value::as_str)
        .or_else(|| req.pointer("/reasoning/effort").and_then(Value::as_str));
    let model = apply_reasoning_effort(raw_model, reasoning_effort);
    let messages = req
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let muse_bridge_active = is_muse_model(&model) && state.muse_bridge.is_enabled();
    if muse_bridge_active
        && let Some(raw_tools) = req.get("tools").and_then(Value::as_array)
    {
        state.muse_bridge.register_ide_tools(raw_tools);
    }
    let (tools, _ns_map) = extract_openai_tools(if is_muse_model(&model) {
        None
    } else {
        req.get("tools")
    });
    let tool_choice = parse_openai_tool_choice(req.get("tool_choice"));
    let tools_present = tools
        .as_ref()
        .is_some_and(|t| !t.is_empty() && !matches!(tool_choice, Some(ToolChoice::None)));
    let stream = req.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let include_usage = req
        .pointer("/stream_options/include_usage")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let response_format = req.get("response_format");
    let wants_json_format = response_format
        .and_then(|rf| rf.get("type"))
        .and_then(Value::as_str)
        .is_some_and(|t| matches!(t, "json_object" | "json_schema"));
    let created_at = unix_secs_now();
    let prompt_tokens = estimate_tokens_local(&req);

    let explicit_session_id = req
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            headers
                .get("x-omni-session-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });
    let session_id = explicit_session_id
        .as_ref()
        .map(|sid| format!("{sid}:{model}"))
        .or_else(|| {
            if messages.is_empty() {
                return None;
            }
            let sys_txt = messages
                .iter()
                .find(|m| matches!(m.get("role").and_then(Value::as_str), Some("system" | "developer")))
                .and_then(|m| m.get("content"))
                .map(extract_compact_text)
                .unwrap_or_default();
            let first_user = messages
                .iter()
                .find(|m| !matches!(m.get("role").and_then(Value::as_str), Some("system" | "developer")))
                .and_then(|m| m.get("content"))
                .map(extract_compact_text)
                .unwrap_or_default();
            if sys_txt.is_empty() && first_user.is_empty() {
                None
            } else {
                Some(derive_prefix_session_key("chat", &model, &sys_txt, &first_user))
            }
        });
    let cur_tools_hash = compute_tools_hash(tools.as_deref());
    let cur_messages_hash = compute_messages_prefix_hash(&messages);
    // NativeBrowserEngine WebChannel prefers stateless unless caller opts in via `X-Omni-Use-Cursor: 1`.
    // When enabled, we verify model + tools_hash + prefix_hash + account availability so 1 AGY conversation
    // stays in 1 Gemini Web chat cleanly and resets automatically on model switch, compaction, or edits.
    let prefer_stateless_native = state.native_engine.is_available()
        && headers
            .get("x-omni-use-cursor")
            .and_then(|v| v.to_str().ok())
            != Some("1");
    let existing_entry = if prefer_stateless_native {
        None
    } else {
        session_id
            .as_deref()
            .and_then(|sid| state.get_session_entry(sid))
            .filter(|e| {
                // Model & tools must match
                if e.model.as_deref().is_some_and(|m| m != model) {
                    return false;
                }
                if e.tools_hash.is_some_and(|th| th != cur_tools_hash) {
                    return false;
                }
                // Pinned account (if any) must still be eligible and not on cooldown
                if e.account_id.is_some()
                    && !state.account_pool.has_eligible_account(e.account_id.as_deref(), &[])
                {
                    return false;
                }
                // Verify prefix integrity when full history is present (guards against edits/compaction)
                if e.sent_msg_count > 0 && messages.len() > e.sent_msg_count {
                    let prev_len = e.sent_msg_count.saturating_sub(1);
                    if let Some(saved_hash) = e.prefix_hash {
                        return compute_messages_prefix_hash(&messages[..prev_len]) == saved_hash;
                    }
                    return true;
                }
                explicit_session_id.is_some() && !messages.iter().any(|m| {
                    matches!(m.get("role").and_then(Value::as_str), Some("system" | "developer"))
                })
            })
    };
    let has_system_msg = messages
        .iter()
        .any(|m| matches!(m.get("role").and_then(Value::as_str), Some("system" | "developer")));
    let use_delta_slice = existing_entry
        .as_ref()
        .is_some_and(|e| e.sent_msg_count > 0 && messages.len() > e.sent_msg_count);
    // When caller uses explicit x-omni-session-id and already sliced follow-up messages (no system
    // role), reuse the saved tool nonce & skip re-injecting the 25 KB tool schema preamble!
    let explicit_delta_followup =
        explicit_session_id.is_some() && existing_entry.is_some() && !has_system_msg;
    let skip_tool_preamble = use_delta_slice || explicit_delta_followup;
    let nonce = if skip_tool_preamble {
        existing_entry
            .as_ref()
            .and_then(|e| e.tool_nonce.clone())
            .unwrap_or_else(generate_tool_nonce)
    } else {
        generate_tool_nonce()
    };
    let nonce_opt = if tools_present { Some(nonce.as_str()) } else { None };
    let pruned_stateless_msgs = if !use_delta_slice && !explicit_delta_followup {
        let base = prune_old_tool_outputs(&messages);
        if is_muse_model(&model) {
            Some(compact_messages_for_muse(&base))
        } else {
            Some(base)
        }
    } else {
        None
    };
    let (mut prompt, images) = if use_delta_slice {
        let start_idx = existing_entry.as_ref().map(|e| e.sent_msg_count).unwrap_or(0);
        messages_to_prompt_with_nonce(
            &messages[start_idx..],
            None,
            tool_choice.as_ref(),
            nonce_opt,
        )
    } else if explicit_delta_followup {
        messages_to_prompt_with_nonce(
            &messages,
            None,
            tool_choice.as_ref(),
            nonce_opt,
        )
    } else {
        messages_to_prompt_with_nonce(
            pruned_stateless_msgs.as_deref().unwrap_or(&messages),
            tools.as_deref(),
            tool_choice.as_ref(),
            nonce_opt,
        )
    };
    // On delta follow-up turns (e.g. after casual chitchat like "hy"), remind Gemini in 1 compact
    // line that the local tool harness & nonce tags are still active so it never reverts to a
    // canned "I don't have access to your local files/terminal" refusal.
    if skip_tool_preamble
        && tools_present
        && !matches!(tool_choice, Some(ToolChoice::None))
        && let Some(n) = nonce_opt
    {
        let reminder = format_delta_tool_reminder(tools.as_deref(), n);
        prompt = format!("{reminder}\n\n{prompt}");
    }
    let rf_inst = response_format_instruction(response_format);
    if !rf_inst.is_empty() {
        prompt.push_str(&rf_inst);
    }
    if prompt.trim().is_empty() && images.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "empty prompt"}})),
        )
            .into_response();
    }

    let mcp_connector_name = headers
        .get("x-omni-mcp-connector")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let is_confirmation_response = headers
        .get("x-omni-confirmation-response")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s.trim() == "1" || s.eq_ignore_ascii_case("true"));
    let explicit_parent_cursor = headers
        .get("x-omni-parent-conversation-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|cid| omni_gemini::ConversationCursor {
            conversation_id: cid.to_owned(),
            response_id: headers
                .get("x-omni-parent-request-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .trim()
                .to_owned(),
            choice_id: headers
                .get("x-omni-parent-response-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .trim()
                .to_owned(),
        });

    if is_confirmation_response
        && let Some(last_txt) = messages
            .iter()
            .rev()
            .find_map(|m| m.get("content").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        prompt = last_txt.to_owned();
    }

    let (session_cursor, session_account) = if explicit_parent_cursor.is_some() {
        (explicit_parent_cursor, None)
    } else {
        existing_entry
            .map(|e| (Some(e.cursor), e.account_id))
            .unwrap_or((None, None))
    };
    let next_sent_msg_count = messages.len() + 1;
    let saved_tool_nonce = if tools_present { Some(nonce.clone()) } else { None };

    let account_id = req
        .get("account_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            headers
                .get("x-omni-account-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .or(session_account);
    let account_id = if (!images.is_empty() || session_id.is_some()) && account_id.is_none() {
        state.web_client.select_account_id_for_model(&model, None)
    } else {
        account_id
    };
    let file_refs = match upload_gateway_images(&state, images, account_id.as_deref()).await {
        Ok(refs) => refs,
        Err(resp) => return resp,
    };
    if muse_bridge_active
        && state.muse_bridge.has_seen_muse()
        && req
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
    {
        let cfg = state.muse_bridge.config();
        let mode_hint = if cfg.execution_mode == "native_ide_relay" {
            "Native IDE Relay (tool calls are executed by the user's local Antigravity IDE)"
        } else {
            "Direct Bridge + Live Progress"
        };
        prompt.push_str(&format!(
            "\n\n[AGY Omni Muse Bridge] Custom MCP connector 'agy-omni-bridge' is connected in {mode_hint}. Use its MCP tools when local workspace files or commands are needed, and prefer agy_batch to bundle multiple reads/searches into a single round-trip."
        ));
    }

    let router = state.router_snapshot();
    let cid = format!("chatcmpl-{}", &Uuid::new_v4().simple().to_string()[..12]);

    if stream {
        let muse_session_key = session_id
            .clone()
            .unwrap_or_else(|| format!("muse_default:{model}"));
        let muse_resolved_count = if muse_bridge_active {
            state
                .muse_bridge
                .resolve_tool_messages_from_openai(&messages)
                .await
        } else {
            0
        };
        let parked_muse_turn = if muse_bridge_active && muse_resolved_count > 0 {
            state.muse_bridge.take_parked_turn(&muse_session_key).await
        } else {
            None
        };

        // Prepare a stateless full-context fallback prompt when running a cursor delta turn,
        // so if Gemini Web rejects/stalls the continuation cursor, we evict the stale cursor and
        // seamlessly auto-recover in stateless mode on the exact same SSE stream.
        let mut fallback_stateless: Option<(String, String)> = if session_cursor.is_some() && use_delta_slice {
            let fresh_nonce = generate_tool_nonce();
            let fresh_nonce_opt = if tools_present { Some(fresh_nonce.as_str()) } else { None };
            let pruned = prune_old_tool_outputs(&messages);
            let (mut full_prompt, _) = messages_to_prompt_with_nonce(
                &pruned,
                tools.as_deref(),
                tool_choice.as_ref(),
                fresh_nonce_opt,
            );
            if !rf_inst.is_empty() {
                full_prompt.push_str(&rf_inst);
            }
            Some((full_prompt, fresh_nonce))
        } else {
            None
        };
        let mut upstream_rx = if let Some(parked) = parked_muse_turn {
            parked.upstream_rx
        } else {
            match router
                .stream_generate_with_options(
                    &model,
                    &prompt,
                    file_refs.clone(),
                    account_id.clone(),
                    session_cursor.clone(),
                    mcp_connector_name.clone(),
                    is_confirmation_response,
                )
                .await
            {
                Ok(rx) => rx,
                Err(e) => {
                    return (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({"error": {"message": format!("upstream error: {e}")}})),
                    )
                        .into_response();
                }
            }
        };
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(32);
        let state_for_stream = Arc::clone(&state);
        let sid_for_stream = session_id.clone();
        let mut acc_for_stream = account_id.clone();
        let mut saved_nonce_stream = saved_tool_nonce.clone();
        let router_for_stream = Arc::clone(&router);
        let model_for_stream = model.clone();
        let file_refs_for_stream = file_refs;
        let mcp_for_stream = mcp_connector_name.clone();
        let active_prompt = prompt.clone();
        let mut active_nonce = nonce.clone();
        tokio::spawn(async move {
            struct MuseIdeStreamGuard(Option<Arc<crate::muse_bridge::MuseBridgeState>>);
            impl Drop for MuseIdeStreamGuard {
                fn drop(&mut self) {
                    if let Some(ref b) = self.0 {
                        b.leave_ide_stream();
                    }
                }
            }
            let _muse_guard = if muse_bridge_active {
                state_for_stream.muse_bridge.enter_ide_stream();
                Some(MuseIdeStreamGuard(Some(Arc::clone(&state_for_stream.muse_bridge))))
            } else {
                None
            };
            let mut muse_ev_rx = if muse_bridge_active {
                Some(state_for_stream.muse_bridge.subscribe())
            } else {
                None
            };

            let mut parser = NonceStreamingToolParser::new(&active_nonce);
            let mut sent_role = false;
            let mut tc_index: usize = 0;
            let mut emitted_visible_content: usize = 0;
            let mut output_chars: usize = 0;
            let mut recovery_attempted = false;
            let mut pending_cursor: Option<omni_gemini::ConversationCursor> = None;

            'stream_outer: loop {
                let mut invalid_url_scrubbed_abort = false;
                let mut tool_refusal_abort = false;
                let mut refusal_hold_buf = String::new();
                loop {
                    let next_ev = if let Some(ref mut mrx) = muse_ev_rx {
                        tokio::select! {
                            ev_opt = upstream_rx.recv() => ev_opt,
                            mev_res = mrx.recv() => {
                                if let Ok(mev) = mev_res {
                                    let is_relay_mode = state_for_stream.muse_bridge.config().execution_mode == "native_ide_relay";
                                    if mev.kind == "tool_call_pending" && is_relay_mode {
                                        // Coalesce parallel / agy_batch calls arriving within 150ms
                                        let mut batched = vec![mev];
                                        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(150);
                                        while tokio::time::Instant::now() < deadline {
                                            match tokio::time::timeout_at(deadline, mrx.recv()).await {
                                                Ok(Ok(extra)) if extra.kind == "tool_call_pending" => batched.push(extra),
                                                Ok(Ok(_)) => continue,
                                                _ => break,
                                            }
                                        }
                                        let tc_json: Vec<Value> = batched
                                            .iter()
                                            .filter_map(|item| {
                                                let call_id = item.call_id.clone()?;
                                                let tname = item.tool_name.clone()?;
                                                let args_s = item
                                                    .arguments
                                                    .as_ref()
                                                    .map(|v| v.to_string())
                                                    .unwrap_or_else(|| "{}".to_owned());
                                                let idx = tc_index;
                                                tc_index += 1;
                                                output_chars += tname.len() + args_s.chars().count();
                                                Some(json!({
                                                    "index": idx,
                                                    "id": call_id,
                                                    "type": "function",
                                                    "function": {
                                                        "name": tname,
                                                        "arguments": args_s
                                                    }
                                                }))
                                            })
                                            .collect();
                                        if !tc_json.is_empty() {
                                            let mut delta = json!({"tool_calls": tc_json});
                                            if !sent_role {
                                                delta["role"] = json!("assistant");
                                            }
                                            let chunk = json!({
                                                "id": cid,
                                                "object": "chat.completion.chunk",
                                                "created": created_at,
                                                "model": model,
                                                "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                                            });
                                            if tx.send(Ok(Event::default().data(chunk.to_string()))).await.is_err() {
                                                return;
                                            }
                                            // Park active Muse upstream stream so the next IDE turn with role="tool" resumes seamlessly
                                            state_for_stream.muse_bridge.park_turn(
                                                muse_session_key.clone(),
                                                crate::muse_bridge::ParkedMuseTurn {
                                                    upstream_rx,
                                                    model: model_for_stream.clone(),
                                                    account_id: acc_for_stream.clone(),
                                                    parked_at_ms: crate::muse_bridge::unix_now_ms(),
                                                },
                                            ).await;
                                            let done_chunk = json!({
                                                "id": cid,
                                                "object": "chat.completion.chunk",
                                                "created": created_at,
                                                "model": model,
                                                "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]
                                            });
                                            let _ = tx.send(Ok(Event::default().data(done_chunk.to_string()))).await;
                                            let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
                                            return;
                                        }
                                    } else if matches!(
                                        mev.kind.as_str(),
                                        "session_initialized"
                                            | "tools_listed"
                                            | "tool_call_received"
                                            | "tool_call_resolved"
                                            | "tool_call_completed"
                                    ) {
                                        let progress_line = format!("[Muse MCP] {}\n", mev.summary);
                                        let mut delta = json!({"reasoning_content": progress_line});
                                        if !sent_role {
                                            delta["role"] = json!("assistant");
                                            sent_role = true;
                                        }
                                        let chunk = json!({
                                            "id": cid,
                                            "object": "chat.completion.chunk",
                                            "created": created_at,
                                            "model": model,
                                            "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                                        });
                                        if tx.send(Ok(Event::default().data(chunk.to_string()))).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                continue;
                            }
                        }
                    } else {
                        upstream_rx.recv().await
                    };
                    let Some(ev) = next_ev else {
                        break;
                    };
                    match ev {
                        Ok(StreamEvent::Cursor(c)) => {
                            let conv_id_str = c.conversation_id.clone();
                            // Buffer cursor until the turn actually produces visible content or
                            // tool calls so empty/failed turns never poison session state.
                            pending_cursor = Some(c);
                            if !conv_id_str.trim().is_empty() {
                                let cursor_chunk = json!({
                                    "id": cid,
                                    "object": "chat.completion.chunk",
                                    "created": created_at,
                                    "model": model,
                                    "choices": [],
                                    "omni_conversation_id": conv_id_str,
                                });
                                let _ = tx
                                    .send(Ok(Event::default().data(cursor_chunk.to_string())))
                                    .await;
                            }
                        }
                        Ok(StreamEvent::ConfirmationCard(card)) => {
                            let card_chunk = json!({
                                "id": cid,
                                "object": "chat.completion.chunk",
                                "created": created_at,
                                "model": model,
                                "choices": [],
                                "omni_confirmation_card": card,
                            });
                            if tx
                                .send(Ok(Event::default().data(card_chunk.to_string())))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        Ok(StreamEvent::Thought(th)) => {
                            if !th.trim().is_empty() {
                                output_chars += th.chars().count();
                                let mut delta = json!({"reasoning_content": th});
                                if !sent_role {
                                    delta["role"] = json!("assistant");
                                    sent_role = true;
                                }
                                let chunk = json!({
                                    "id": cid,
                                    "object": "chat.completion.chunk",
                                    "created": created_at,
                                    "model": model,
                                    "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                                });
                                if tx
                                    .send(Ok(Event::default().data(chunk.to_string())))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                        Ok(StreamEvent::Delta(d)) => {
                            let (prose, calls) = if tools_present {
                                parser.push(&d)
                            } else {
                                (
                                    strip_echoed_transcript_blocks(&strip_builtin_code_exec_tail(
                                        &d,
                                    )),
                                    Vec::new(),
                                )
                            };
                            if !prose.is_empty() {
                                const REFUSAL_HOLD_MAX_CHARS: usize = 220;
                                let should_hold_refusal = tools_present
                                    && emitted_visible_content == 0
                                    && tc_index == 0
                                    && !recovery_attempted
                                    && refusal_hold_buf.len() < REFUSAL_HOLD_MAX_CHARS;
                                if should_hold_refusal {
                                    refusal_hold_buf.push_str(&prose);
                                    if omni_gemini::is_tool_refusal_response(&refusal_hold_buf) {
                                        tool_refusal_abort = true;
                                        break;
                                    }
                                    if refusal_hold_buf.len() < REFUSAL_HOLD_MAX_CHARS
                                        && might_start_tool_refusal(&refusal_hold_buf)
                                    {
                                        // Keep holding until we confirm whether this is a local-access refusal
                                    } else {
                                        let to_emit = std::mem::take(&mut refusal_hold_buf);
                                        let non_ws =
                                            to_emit.chars().filter(|c| !c.is_whitespace()).count();
                                        emitted_visible_content += non_ws;
                                        output_chars += to_emit.chars().count();
                                        let mut delta = json!({"content": to_emit});
                                        if !sent_role {
                                            delta["role"] = json!("assistant");
                                            sent_role = true;
                                        }
                                        let chunk = json!({
                                            "id": cid,
                                            "object": "chat.completion.chunk",
                                            "created": created_at,
                                            "model": model,
                                            "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                                        });
                                        if tx
                                            .send(Ok(Event::default().data(chunk.to_string())))
                                            .await
                                            .is_err()
                                        {
                                            return;
                                        }
                                    }
                                } else {
                                    let emit_str = if !refusal_hold_buf.is_empty() {
                                        let mut combined = std::mem::take(&mut refusal_hold_buf);
                                        combined.push_str(&prose);
                                        combined
                                    } else {
                                        prose
                                    };
                                    let non_ws =
                                        emit_str.chars().filter(|c| !c.is_whitespace()).count();
                                    emitted_visible_content += non_ws;
                                    output_chars += emit_str.chars().count();
                                    let mut delta = json!({"content": emit_str});
                                    if !sent_role {
                                        delta["role"] = json!("assistant");
                                        sent_role = true;
                                    }
                                    let chunk = json!({
                                        "id": cid,
                                        "object": "chat.completion.chunk",
                                        "created": created_at,
                                        "model": model,
                                        "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                                    });
                                    if tx
                                        .send(Ok(Event::default().data(chunk.to_string())))
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                            }
                            if !calls.is_empty() {
                                if !refusal_hold_buf.is_empty() {
                                    let to_emit = std::mem::take(&mut refusal_hold_buf);
                                    let non_ws =
                                        to_emit.chars().filter(|c| !c.is_whitespace()).count();
                                    emitted_visible_content += non_ws;
                                    output_chars += to_emit.chars().count();
                                    let mut delta = json!({"content": to_emit});
                                    if !sent_role {
                                        delta["role"] = json!("assistant");
                                        sent_role = true;
                                    }
                                    let chunk = json!({
                                        "id": cid,
                                        "object": "chat.completion.chunk",
                                        "created": created_at,
                                        "model": model,
                                        "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                                    });
                                    if tx
                                        .send(Ok(Event::default().data(chunk.to_string())))
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                if tc_index == 0
                                    && !recovery_attempted
                                    && omni_gemini::has_scrubbed_invalid_url(&calls)
                                {
                                    invalid_url_scrubbed_abort = true;
                                    break;
                                }
                                let tc_json: Vec<Value> = calls
                                    .iter()
                                    .map(|tc| {
                                        let idx = tc_index;
                                        tc_index += 1;
                                        let args_s = tc.arguments.to_string();
                                        output_chars += tc.name.len() + args_s.chars().count();
                                        json!({
                                            "index": idx,
                                            "id": tc.id,
                                            "type": "function",
                                            "function": {
                                                "name": tc.name,
                                                "arguments": args_s
                                            }
                                        })
                                    })
                                    .collect();
                                let mut delta = json!({"tool_calls": tc_json});
                                if !sent_role {
                                    delta["role"] = json!("assistant");
                                    sent_role = true;
                                }
                                let chunk = json!({
                                    "id": cid,
                                    "object": "chat.completion.chunk",
                                    "created": created_at,
                                    "model": model,
                                    "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                                });
                                if tx
                                    .send(Ok(Event::default().data(chunk.to_string())))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                        Ok(StreamEvent::Image(img)) => {
                            let dl = download_image_if_possible(
                                &state_for_stream,
                                acc_for_stream.as_deref(),
                                &img,
                            )
                            .await;
                            let md = format_generated_image_markdown(&img, dl.as_ref());
                            emitted_visible_content += md.chars().count();
                            output_chars += md.chars().count();
                            let mut delta = json!({"content": format!("\n\n{md}\n")});
                            if !sent_role {
                                sent_role = true;
                                delta["role"] = json!("assistant");
                            }
                            let chunk = json!({
                                "id": cid,
                                "object": "chat.completion.chunk",
                                "created": created_at,
                                "model": model,
                                "choices": [{"index": 0, "delta": delta, "finish_reason": Value::Null}]
                            });
                            if tx
                                .send(Ok(Event::default().data(chunk.to_string())))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        Ok(StreamEvent::Done) => break,
                        Ok(_) => {}
                        Err(e) => {
                            if emitted_visible_content == 0 && tc_index == 0 {
                                if let Some((full_prompt, fresh_nonce)) = fallback_stateless.take()
                                {
                                    if let Some(ref sid) = sid_for_stream {
                                        state_for_stream.remove_session_entry(sid);
                                    }
                                    pending_cursor = None;
                                    acc_for_stream = None;
                                    active_nonce = fresh_nonce.clone();
                                    parser = NonceStreamingToolParser::new(&fresh_nonce);
                                    saved_nonce_stream =
                                        if tools_present { Some(fresh_nonce) } else { None };
                                    if let Ok(retry_rx) = router_for_stream
                                        .stream_generate_with_options(
                                            &model_for_stream,
                                            &full_prompt,
                                            file_refs_for_stream.clone(),
                                            None,
                                            None,
                                            mcp_for_stream.clone(),
                                            is_confirmation_response,
                                        )
                                        .await
                                    {
                                        upstream_rx = retry_rx;
                                        continue 'stream_outer;
                                    }
                                }
                            }
                            let err_chunk =
                                json!({"error": {"message": format!("upstream error: {e}")}});
                            let _ = tx
                                .send(Ok(Event::default().data(err_chunk.to_string())))
                                .await;
                            let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
                            return;
                        }
                    }
                }

                // Drain trailing parser buffer before deciding whether the turn was empty.
                let finished_parser =
                    std::mem::replace(&mut parser, NonceStreamingToolParser::new(&active_nonce));
                let (tail_prose, tail_calls, drift_reason) = if tools_present {
                    finished_parser.finish_with_diagnostics()
                } else {
                    (String::new(), Vec::new(), None)
                };
                if !tail_prose.is_empty() {
                    if !refusal_hold_buf.is_empty() {
                        refusal_hold_buf.push_str(&tail_prose);
                    } else if tools_present
                        && emitted_visible_content == 0
                        && tc_index == 0
                        && tail_calls.is_empty()
                        && !recovery_attempted
                        && omni_gemini::is_tool_refusal_response(&tail_prose)
                    {
                        tool_refusal_abort = true;
                    } else {
                        let non_ws = tail_prose.chars().filter(|c| !c.is_whitespace()).count();
                        emitted_visible_content += non_ws;
                        output_chars += tail_prose.chars().count();
                        let mut delta = json!({"content": tail_prose});
                        if !sent_role {
                            delta["role"] = json!("assistant");
                            sent_role = true;
                        }
                        let chunk = json!({
                            "id": cid,
                            "object": "chat.completion.chunk",
                            "created": created_at,
                            "model": model,
                            "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                        });
                        if tx
                            .send(Ok(Event::default().data(chunk.to_string())))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                if !refusal_hold_buf.is_empty() {
                    if !tool_refusal_abort
                        && tools_present
                        && tc_index == 0
                        && tail_calls.is_empty()
                        && !recovery_attempted
                        && omni_gemini::is_tool_refusal_response(&refusal_hold_buf)
                    {
                        tool_refusal_abort = true;
                        refusal_hold_buf.clear();
                    } else if !tool_refusal_abort {
                        let to_emit = std::mem::take(&mut refusal_hold_buf);
                        let non_ws = to_emit.chars().filter(|c| !c.is_whitespace()).count();
                        emitted_visible_content += non_ws;
                        output_chars += to_emit.chars().count();
                        let mut delta = json!({"content": to_emit});
                        if !sent_role {
                            delta["role"] = json!("assistant");
                            sent_role = true;
                        }
                        let chunk = json!({
                            "id": cid,
                            "object": "chat.completion.chunk",
                            "created": created_at,
                            "model": model,
                            "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                        });
                        if tx
                            .send(Ok(Event::default().data(chunk.to_string())))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                if !tail_calls.is_empty()
                    && tc_index == 0
                    && !recovery_attempted
                    && omni_gemini::has_scrubbed_invalid_url(&tail_calls)
                {
                    invalid_url_scrubbed_abort = true;
                } else if !tail_calls.is_empty() {
                    let tc_json: Vec<Value> = tail_calls
                        .iter()
                        .map(|tc| {
                            let idx = tc_index;
                            tc_index += 1;
                            let args_s = tc.arguments.to_string();
                            output_chars += tc.name.len() + args_s.chars().count();
                            json!({
                                "index": idx,
                                "id": tc.id,
                                "type": "function",
                                "function": {
                                    "name": tc.name,
                                    "arguments": args_s
                                }
                            })
                        })
                        .collect();
                    let mut delta = json!({"tool_calls": tc_json});
                    if !sent_role {
                        delta["role"] = json!("assistant");
                        sent_role = true;
                    }
                    let chunk = json!({
                        "id": cid,
                        "object": "chat.completion.chunk",
                        "created": created_at,
                        "model": model,
                        "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                    });
                    if tx
                        .send(Ok(Event::default().data(chunk.to_string())))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }

                // Bug 1 / invalid-URL recovery: if the stream ended with 0 visible prose and 0 tool calls
                // (e.g. Thought-only turn, dangling truncated <omni_call_...>, or stalled cursor) OR a
                // functional tool argument was corrupted into `[invalid URL]` by Gemini Web's scrubber,
                // perform 1x automatic recovery retry before emitting finish_reason.
                if ((emitted_visible_content == 0 && tc_index == 0)
                    || invalid_url_scrubbed_abort
                    || tool_refusal_abort)
                    && !recovery_attempted
                {
                    recovery_attempted = true;
                    let reason = if invalid_url_scrubbed_abort {
                        "invalid_url_scrubbed"
                    } else if tool_refusal_abort {
                        "tool_refusal"
                    } else {
                        drift_reason.unwrap_or(if tools_present {
                            "empty_tool_turn"
                        } else {
                            "empty_output"
                        })
                    };
                    if let Some(ref sid) = sid_for_stream {
                        state_for_stream.remove_session_entry(sid);
                    }
                    pending_cursor = None;
                    acc_for_stream = None;
                    let (base_prompt, retry_nonce) =
                        if let Some((full_prompt, fresh_nonce)) = fallback_stateless.take() {
                            (full_prompt, fresh_nonce)
                        } else {
                            (active_prompt.clone(), active_nonce.clone())
                        };
                    let retry_prompt = build_drift_recovery_prompt(
                        &base_prompt,
                        reason,
                        if tools_present {
                            Some(retry_nonce.as_str())
                        } else {
                            None
                        },
                    );
                    active_nonce = retry_nonce.clone();
                    parser = NonceStreamingToolParser::new(&retry_nonce);
                    saved_nonce_stream = if tools_present {
                        Some(retry_nonce)
                    } else {
                        None
                    };
                    if let Ok(retry_rx) = router_for_stream
                        .stream_generate_with_options(
                            &model_for_stream,
                            &retry_prompt,
                            file_refs_for_stream.clone(),
                            None,
                            None,
                            mcp_for_stream.clone(),
                            is_confirmation_response,
                        )
                        .await
                    {
                        upstream_rx = retry_rx;
                        continue 'stream_outer;
                    }
                }

                break 'stream_outer;
            }

            // Final invariant safety net: never emit finish_reason with both empty content and
            // empty tool_calls (prevents Antigravity's "output text or tool calls cannot both be empty").
            if emitted_visible_content == 0 && tc_index == 0 {
                let fallback_msg =
                    "I received an empty response from the upstream model after automatic recovery. Please retry the last step.";
                output_chars += fallback_msg.len();
                let mut delta = json!({"content": fallback_msg});
                if !sent_role {
                    delta["role"] = json!("assistant");
                }
                let chunk = json!({
                    "id": cid,
                    "object": "chat.completion.chunk",
                    "created": created_at,
                    "model": model,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": null}]
                });
                let _ = tx.send(Ok(Event::default().data(chunk.to_string()))).await;
            } else if let Some(ref sid) = sid_for_stream
                && let Some(c) = pending_cursor
            {
                state_for_stream.set_session_entry(
                    sid,
                    SessionCursorEntry {
                        cursor: c,
                        account_id: acc_for_stream.clone(),
                        sent_msg_count: next_sent_msg_count,
                        tool_nonce: saved_nonce_stream.clone(),
                        model: Some(model_for_stream.clone()),
                        prefix_hash: Some(cur_messages_hash),
                        tools_hash: Some(cur_tools_hash),
                    },
                );
            }

            let finish = if tc_index > 0 { "tool_calls" } else { "stop" };
            let end = json!({
                "id": cid,
                "object": "chat.completion.chunk",
                "created": created_at,
                "model": model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]
            });
            let _ = tx.send(Ok(Event::default().data(end.to_string()))).await;
            if include_usage {
                let comp_tokens = (output_chars / 4).max(1);
                let usage_chunk = json!({
                    "id": cid,
                    "object": "chat.completion.chunk",
                    "created": created_at,
                    "model": model,
                    "choices": [],
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": comp_tokens,
                        "total_tokens": prompt_tokens + comp_tokens
                    }
                });
                let _ = tx
                    .send(Ok(Event::default().data(usage_chunk.to_string())))
                    .await;
            }
            let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
        });
        return Sse::new(ReceiverStream::new(rx))
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
            .into_response();
    }

    let mut gen_res = match router
        .generate_detailed_with_session(
            &model,
            &prompt,
            file_refs.clone(),
            account_id.clone(),
            session_cursor.clone(),
            session_id.clone(),
        )
        .await
    {
        Ok(res) => res,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": {"message": format!("upstream error: {e}")}})),
            )
                .into_response();
        }
    };

    let (mut clean_text, mut tool_calls) = if tools_present {
        parse_nonce_tool_calls(&gen_res.text, &nonce)
    } else {
        (strip_builtin_code_exec_tail(&gen_res.text), Vec::new())
    };

    if let Some(reason) = detect_tool_drift(
        &gen_res.text,
        &clean_text,
        &tool_calls,
        tools_present,
        tool_choice.as_ref(),
        if tools_present { Some(&nonce) } else { None },
    ) {
        let retry_prompt = build_drift_recovery_prompt(
            &prompt,
            reason,
            if tools_present { Some(&nonce) } else { None },
        );
        if let Ok(retry_res) = router
            .generate_detailed_with_session(
                &model,
                &retry_prompt,
                file_refs,
                account_id.clone(),
                gen_res.cursor.clone().or(session_cursor),
                session_id.clone(),
            )
            .await
        {
            gen_res = retry_res;
            let parsed = if tools_present {
                parse_nonce_tool_calls(&gen_res.text, &nonce)
            } else {
                (strip_builtin_code_exec_tail(&gen_res.text), Vec::new())
            };
            clean_text = parsed.0;
            tool_calls = parsed.1;
        }
    }

    if let Some(ref sid) = session_id
        && let Some(ref c) = gen_res.cursor
    {
        state.set_session_entry(
            sid,
            SessionCursorEntry {
                cursor: c.clone(),
                account_id: account_id.clone(),
                sent_msg_count: next_sent_msg_count,
                tool_nonce: saved_tool_nonce.clone(),
                model: Some(model.clone()),
                prefix_hash: Some(cur_messages_hash),
                tools_hash: Some(cur_tools_hash),
            },
        );
    }

    if wants_json_format && tool_calls.is_empty() && !clean_text.is_empty() {
        clean_text = unwrap_json_response(&clean_text);
    }

    let finish = if tool_calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };

    if !gen_res.images.is_empty() {
        let mut md_parts = Vec::with_capacity(gen_res.images.len());
        for img in &gen_res.images {
            let dl = download_image_if_possible(&state, account_id.as_deref(), img).await;
            md_parts.push(format_generated_image_markdown(img, dl.as_ref()));
        }
        let img_md = md_parts.join("\n\n");
        if clean_text.is_empty() {
            clean_text = img_md;
        } else {
            clean_text.push_str("\n\n");
            clean_text.push_str(&img_md);
        }
    }

    let mut comp_chars = clean_text.chars().count();
    if let Some(th) = gen_res.thought.as_deref() {
        comp_chars += th.chars().count();
    }
    let mut msg = json!({
        "role": "assistant",
        "content": if clean_text.is_empty() { Value::Null } else { json!(clean_text) }
    });
    if let Some(th) = gen_res.thought.as_deref().filter(|s| !s.trim().is_empty()) {
        msg["reasoning_content"] = json!(th);
    }
    if !tool_calls.is_empty() {
        msg["tool_calls"] = json!(
            tool_calls
                .iter()
                .map(|tc| {
                    let args_s = tc.arguments.to_string();
                    comp_chars += tc.name.len() + args_s.chars().count();
                    json!({
                        "id": tc.id,
                        "type": "function",
                        "function": {"name": tc.name, "arguments": args_s}
                    })
                })
                .collect::<Vec<_>>()
        );
    }
    let completion_tokens = (comp_chars / 4).max(1);

    let mut resp = Json(json!({
        "id": cid,
        "object": "chat.completion",
        "created": created_at,
        "model": model,
        "choices": [{"index": 0, "message": msg, "finish_reason": finish}],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens
        }
    }))
    .into_response();
    if let Some(ref c) = gen_res.cursor
        && let Ok(hv) = axum::http::HeaderValue::from_str(&c.conversation_id)
    {
        resp.headers_mut().insert("x-omni-conversation-id", hv);
    }
    if let Some(tel) = gen_res.telemetry {
        let hdr_val = format!(
            "{}|{}|{}",
            tel.resolved_mode_category.as_deref().unwrap_or("unknown"),
            tel.resolved_thinking_level.as_deref().unwrap_or("unknown"),
            tel.transport
        );
        if let Ok(hv) = axum::http::HeaderValue::from_str(&hdr_val) {
            resp.headers_mut().insert("x-omni-resolved-model", hv);
        }
        if let Ok(thv) = axum::http::HeaderValue::from_str(&tel.transport) {
            resp.headers_mut().insert("x-omni-transport", thv);
        }
    }
    resp
}

async fn anthropic_count_tokens(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    Json(req): Json<Value>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let input_tokens = estimate_tokens_local(&req);
    Json(json!({ "input_tokens": input_tokens })).into_response()
}

async fn anthropic_messages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    Json(req): Json<Value>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let configured_default = state.config_snapshot().gateway.default_model;
    let default_model = state
        .model_catalog
        .snapshot()
        .best_default_model(&configured_default);
    let raw_model = req
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_model)
        .to_owned();

    let explicit_session_id = headers
        .get("x-omni-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            req.get("metadata")
                .and_then(|m| m.get("user_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!("anth:{s}"))
        });
    let anth_msgs = req
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let session_id = explicit_session_id.clone().or_else(|| {
        if anth_msgs.is_empty() {
            return None;
        }
        let sys_txt = req
            .get("system")
            .map(extract_compact_text)
            .unwrap_or_default();
        let first_msg = anth_msgs
            .first()
            .and_then(|m| m.get("content"))
            .map(extract_compact_text)
            .unwrap_or_default();
        if sys_txt.is_empty() && first_msg.is_empty() {
            None
        } else {
            Some(derive_prefix_session_key("anth", &raw_model, &sys_txt, &first_msg))
        }
    });
    let existing_entry = session_id
        .as_deref()
        .and_then(|sid| state.get_session_entry(sid))
        .filter(|e| explicit_session_id.is_some() || anth_msgs.len() > e.sent_msg_count);
    let use_delta = existing_entry
        .as_ref()
        .is_some_and(|e| e.sent_msg_count > 0 && anth_msgs.len() > e.sent_msg_count);
    let nonce = if use_delta {
        existing_entry
            .as_ref()
            .and_then(|e| e.tool_nonce.clone())
            .unwrap_or_else(generate_tool_nonce)
    } else {
        generate_tool_nonce()
    };
    let payload = if use_delta {
        let start_idx = existing_entry.as_ref().map(|e| e.sent_msg_count).unwrap_or(0);
        let mut delta_req = json!({
            "messages": &anth_msgs[start_idx..]
        });
        if let Some(tc) = req.get("tool_choice") {
            delta_req["tool_choice"] = tc.clone();
        }
        if let Some(th) = req.get("thinking") {
            delta_req["thinking"] = th.clone();
        }
        let mut p = anthropic_messages_to_prompt(&delta_req, None);
        if req
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|t| !t.is_empty())
        {
            p.has_tools = true;
        }
        p
    } else {
        anthropic_messages_to_prompt(&req, Some(&nonce))
    };
    if payload.prompt.trim().is_empty() && payload.images.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "type": "error",
                "error": {"type": "invalid_request_error", "message": "empty messages"}
            })),
        )
            .into_response();
    }

    let model = if let Some(suf) = payload.thinking_effort_suffix
        && !raw_model.contains("@think=")
        && !raw_model.ends_with(suf)
    {
        format!("{raw_model}{suf}")
    } else {
        raw_model
    };

    let stream = req.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let input_tokens = estimate_tokens_local(&req);

    let (session_cursor, session_account) = existing_entry
        .map(|e| (Some(e.cursor), e.account_id))
        .unwrap_or((None, None));
    let next_sent_msg_count = anth_msgs.len() + 1;
    let saved_tool_nonce = if payload.has_tools { Some(nonce.clone()) } else { None };

    let account_id = req
        .get("account_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            headers
                .get("x-omni-account-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .or(session_account);
    let account_id = if !payload.images.is_empty() && account_id.is_none() {
        state.web_client.select_account_id_for_model(&model, None)
    } else {
        account_id
    };
    let file_refs = match upload_gateway_images(&state, payload.images, account_id.as_deref()).await {
        Ok(refs) => refs,
        Err(resp) => return resp,
    };

    let router = state.router_snapshot();
    let msg_id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..20]);
    let has_tools = payload.has_tools;
    let prompt = payload.prompt;
    let tool_choice = payload.tool_choice;

    if stream {
        let mut upstream_rx = match router
            .stream_generate_with_cursor(
                &model,
                &prompt,
                file_refs,
                account_id.clone(),
                session_cursor.clone(),
            )
            .await
        {
            Ok(rx) => rx,
            Err(e) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({
                        "type": "error",
                        "error": {"type": "api_error", "message": format!("upstream error: {e}")}
                    })),
                )
                    .into_response();
            }
        };

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(32);
        let state_for_stream = Arc::clone(&state);
        let sid_for_stream = session_id.clone();
        let acc_for_stream = account_id.clone();
        let saved_nonce_stream = saved_tool_nonce.clone();
        tokio::spawn(async move {
            let start_ev = json!({
                "type": "message_start",
                "message": {
                    "id": msg_id,
                    "type": "message",
                    "role": "assistant",
                    "content": [],
                    "model": model,
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": {"input_tokens": input_tokens, "output_tokens": 0}
                }
            });
            if tx
                .send(Ok(Event::default()
                    .event("message_start")
                    .data(start_ev.to_string())))
                .await
                .is_err()
            {
                return;
            }

            let mut parser = NonceStreamingToolParser::new(&nonce);
            let mut block_idx: usize = 0;
            let mut active_block: Option<&'static str> = None; // "thinking" | "text"
            let mut output_chars: usize = 0;
            let mut tool_calls_emitted: usize = 0;

            while let Some(ev) = upstream_rx.recv().await {
                match ev {
                    Ok(StreamEvent::Cursor(c)) => {
                        if let Some(ref sid) = sid_for_stream {
                            state_for_stream.set_session_entry(
                                sid,
                                SessionCursorEntry {
                                    cursor: c,
                                    account_id: acc_for_stream.clone(),
                                    sent_msg_count: next_sent_msg_count,
                                    tool_nonce: saved_nonce_stream.clone(),
                                    model: None,
                                    prefix_hash: None,
                                    tools_hash: None,
                                },
                            );
                        }
                    }
                    Ok(StreamEvent::Thought(th)) => {
                        if th.trim().is_empty() {
                            continue;
                        }
                        output_chars += th.chars().count();
                        if active_block != Some("thinking") {
                            if active_block.is_some() {
                                let stop_b = json!({"type": "content_block_stop", "index": block_idx});
                                let _ = tx
                                    .send(Ok(Event::default()
                                        .event("content_block_stop")
                                        .data(stop_b.to_string())))
                                    .await;
                                block_idx += 1;
                            }
                            let start_b = json!({
                                "type": "content_block_start",
                                "index": block_idx,
                                "content_block": {"type": "thinking", "thinking": ""}
                            });
                            if tx
                                .send(Ok(Event::default()
                                    .event("content_block_start")
                                    .data(start_b.to_string())))
                                .await
                                .is_err()
                            {
                                return;
                            }
                            active_block = Some("thinking");
                        }
                        let delta_b = json!({
                            "type": "content_block_delta",
                            "index": block_idx,
                            "delta": {"type": "thinking_delta", "thinking": th}
                        });
                        if tx
                            .send(Ok(Event::default()
                                .event("content_block_delta")
                                .data(delta_b.to_string())))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(StreamEvent::Delta(d)) => {
                        let (prose, calls) = if has_tools {
                            parser.push(&d)
                        } else {
                            (strip_builtin_code_exec_tail(&d), Vec::new())
                        };
                        if !prose.is_empty() {
                            output_chars += prose.chars().count();
                            if active_block != Some("text") {
                                if active_block.is_some() {
                                    let stop_b =
                                        json!({"type": "content_block_stop", "index": block_idx});
                                    let _ = tx
                                        .send(Ok(Event::default()
                                            .event("content_block_stop")
                                            .data(stop_b.to_string())))
                                        .await;
                                    block_idx += 1;
                                }
                                let start_b = json!({
                                    "type": "content_block_start",
                                    "index": block_idx,
                                    "content_block": {"type": "text", "text": ""}
                                });
                                if tx
                                    .send(Ok(Event::default()
                                        .event("content_block_start")
                                        .data(start_b.to_string())))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                                active_block = Some("text");
                            }
                            let delta_b = json!({
                                "type": "content_block_delta",
                                "index": block_idx,
                                "delta": {"type": "text_delta", "text": prose}
                            });
                            if tx
                                .send(Ok(Event::default()
                                    .event("content_block_delta")
                                    .data(delta_b.to_string())))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        for tc in calls {
                            if active_block.is_some() {
                                let stop_b =
                                    json!({"type": "content_block_stop", "index": block_idx});
                                let _ = tx
                                    .send(Ok(Event::default()
                                        .event("content_block_stop")
                                        .data(stop_b.to_string())))
                                    .await;
                                block_idx += 1;
                                active_block = None;
                            }
                            let toolu_id =
                                format!("toolu_{}", &Uuid::new_v4().simple().to_string()[..16]);
                            let partial_json = tc.arguments.to_string();
                            output_chars += partial_json.chars().count();
                            let start_b = json!({
                                "type": "content_block_start",
                                "index": block_idx,
                                "content_block": {
                                    "type": "tool_use",
                                    "id": toolu_id,
                                    "name": tc.name,
                                    "input": {}
                                }
                            });
                            let _ = tx
                                .send(Ok(Event::default()
                                    .event("content_block_start")
                                    .data(start_b.to_string())))
                                .await;
                            let delta_b = json!({
                                "type": "content_block_delta",
                                "index": block_idx,
                                "delta": {"type": "input_json_delta", "partial_json": partial_json}
                            });
                            let _ = tx
                                .send(Ok(Event::default()
                                    .event("content_block_delta")
                                    .data(delta_b.to_string())))
                                .await;
                            let stop_b = json!({"type": "content_block_stop", "index": block_idx});
                            let _ = tx
                                .send(Ok(Event::default()
                                    .event("content_block_stop")
                                    .data(stop_b.to_string())))
                                .await;
                            block_idx += 1;
                            tool_calls_emitted += 1;
                        }
                    }
                    Ok(StreamEvent::Done) => break,
                    Ok(_) => {}
                    Err(e) => {
                        let err_ev = json!({
                            "type": "error",
                            "error": {"type": "api_error", "message": format!("upstream error: {e}")}
                        });
                        let _ = tx
                            .send(Ok(Event::default().event("error").data(err_ev.to_string())))
                            .await;
                        return;
                    }
                }
            }

            let (tail_prose, tail_calls) = if has_tools {
                parser.finish()
            } else {
                (String::new(), Vec::new())
            };
            if !tail_prose.is_empty() {
                output_chars += tail_prose.chars().count();
                if active_block != Some("text") {
                    if active_block.is_some() {
                        let stop_b = json!({"type": "content_block_stop", "index": block_idx});
                        let _ = tx
                            .send(Ok(Event::default()
                                .event("content_block_stop")
                                .data(stop_b.to_string())))
                            .await;
                        block_idx += 1;
                    }
                    let start_b = json!({
                        "type": "content_block_start",
                        "index": block_idx,
                        "content_block": {"type": "text", "text": ""}
                    });
                    let _ = tx
                        .send(Ok(Event::default()
                            .event("content_block_start")
                            .data(start_b.to_string())))
                        .await;
                    active_block = Some("text");
                }
                let delta_b = json!({
                    "type": "content_block_delta",
                    "index": block_idx,
                    "delta": {"type": "text_delta", "text": tail_prose}
                });
                let _ = tx
                    .send(Ok(Event::default()
                        .event("content_block_delta")
                        .data(delta_b.to_string())))
                    .await;
            }
            if active_block.is_some() {
                let stop_b = json!({"type": "content_block_stop", "index": block_idx});
                let _ = tx
                    .send(Ok(Event::default()
                        .event("content_block_stop")
                        .data(stop_b.to_string())))
                    .await;
                block_idx += 1;
            }
            for tc in tail_calls {
                let toolu_id = format!("toolu_{}", &Uuid::new_v4().simple().to_string()[..16]);
                let partial_json = tc.arguments.to_string();
                output_chars += partial_json.chars().count();
                let start_b = json!({
                    "type": "content_block_start",
                    "index": block_idx,
                    "content_block": {
                        "type": "tool_use",
                        "id": toolu_id,
                        "name": tc.name,
                        "input": {}
                    }
                });
                let _ = tx
                    .send(Ok(Event::default()
                        .event("content_block_start")
                        .data(start_b.to_string())))
                    .await;
                let delta_b = json!({
                    "type": "content_block_delta",
                    "index": block_idx,
                    "delta": {"type": "input_json_delta", "partial_json": partial_json}
                });
                let _ = tx
                    .send(Ok(Event::default()
                        .event("content_block_delta")
                        .data(delta_b.to_string())))
                    .await;
                let stop_b = json!({"type": "content_block_stop", "index": block_idx});
                let _ = tx
                    .send(Ok(Event::default()
                        .event("content_block_stop")
                        .data(stop_b.to_string())))
                    .await;
                block_idx += 1;
                tool_calls_emitted += 1;
            }

            let stop_reason = if tool_calls_emitted > 0 {
                "tool_use"
            } else {
                "end_turn"
            };
            let msg_delta = json!({
                "type": "message_delta",
                "delta": {"stop_reason": stop_reason, "stop_sequence": null},
                "usage": {"output_tokens": (output_chars / 4).max(1)}
            });
            let _ = tx
                .send(Ok(Event::default()
                    .event("message_delta")
                    .data(msg_delta.to_string())))
                .await;
            let msg_stop = json!({"type": "message_stop"});
            let _ = tx
                .send(Ok(Event::default()
                    .event("message_stop")
                    .data(msg_stop.to_string())))
                .await;
        });

        return Sse::new(ReceiverStream::new(rx))
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
            .into_response();
    }

    let mut gen_res = match router
        .generate_detailed_with_session(
            &model,
            &prompt,
            file_refs.clone(),
            account_id.clone(),
            session_cursor.clone(),
            session_id.clone(),
        )
        .await
    {
        Ok(res) => res,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "type": "error",
                    "error": {"type": "api_error", "message": format!("upstream error: {e}")}
                })),
            )
                .into_response();
        }
    };

    if let Some(ref sid) = session_id
        && let Some(ref c) = gen_res.cursor
    {
        state.set_session_entry(
            sid,
            SessionCursorEntry {
                cursor: c.clone(),
                account_id: account_id.clone(),
                sent_msg_count: next_sent_msg_count,
                tool_nonce: saved_tool_nonce.clone(),
                model: None,
                prefix_hash: None,
                tools_hash: None,
            },
        );
    }

    let (mut clean_text, mut tool_calls) = if has_tools {
        parse_nonce_tool_calls(&gen_res.text, &nonce)
    } else {
        (strip_builtin_code_exec_tail(&gen_res.text), Vec::new())
    };

    if let Some(reason) = detect_tool_drift(
        &gen_res.text,
        &clean_text,
        &tool_calls,
        has_tools,
        tool_choice.as_ref(),
        if has_tools { Some(&nonce) } else { None },
    ) {
        let retry_prompt = build_drift_recovery_prompt(
            &prompt,
            reason,
            if has_tools { Some(&nonce) } else { None },
        );
        if let Ok(retry_res) = router
            .generate_detailed_with_files(&model, &retry_prompt, file_refs, account_id)
            .await
        {
            gen_res = retry_res;
            let parsed = if has_tools {
                parse_nonce_tool_calls(&gen_res.text, &nonce)
            } else {
                (strip_builtin_code_exec_tail(&gen_res.text), Vec::new())
            };
            clean_text = parsed.0;
            tool_calls = parsed.1;
        }
    }

    let mut content_blocks: Vec<Value> = Vec::new();
    let mut output_chars: usize = 0;

    if let Some(th) = gen_res.thought.as_deref().filter(|s| !s.trim().is_empty()) {
        output_chars += th.chars().count();
        content_blocks.push(json!({
            "type": "thinking",
            "thinking": th
        }));
    }
    if !clean_text.is_empty() {
        output_chars += clean_text.chars().count();
        content_blocks.push(json!({
            "type": "text",
            "text": clean_text
        }));
    }
    let has_tool_use = !tool_calls.is_empty();
    for tc in tool_calls {
        let toolu_id = format!("toolu_{}", &Uuid::new_v4().simple().to_string()[..16]);
        output_chars += tc.arguments.to_string().chars().count();
        content_blocks.push(json!({
            "type": "tool_use",
            "id": toolu_id,
            "name": tc.name,
            "input": tc.arguments
        }));
    }
    if content_blocks.is_empty() {
        content_blocks.push(json!({"type": "text", "text": ""}));
    }

    let stop_reason = if has_tool_use {
        "tool_use"
    } else {
        "end_turn"
    };

    let mut resp = Json(json!({
        "id": msg_id,
        "type": "message",
        "role": "assistant",
        "content": content_blocks,
        "model": model,
        "stop_reason": stop_reason,
        "stop_sequence": null,
        "usage": {
            "input_tokens": input_tokens,
            "output_tokens": (output_chars / 4).max(1)
        }
    }))
    .into_response();

    if let Some(tel) = gen_res.telemetry {
        let hdr_val = format!(
            "{}|{}|{}",
            tel.resolved_mode_category.as_deref().unwrap_or("unknown"),
            tel.resolved_thinking_level.as_deref().unwrap_or("unknown"),
            tel.transport
        );
        if let Ok(hv) = axum::http::HeaderValue::from_str(&hdr_val) {
            resp.headers_mut().insert("x-omni-resolved-model", hv);
        }
        if let Ok(thv) = axum::http::HeaderValue::from_str(&tel.transport) {
            resp.headers_mut().insert("x-omni-transport", thv);
        }
    }
    resp
}

async fn responses_api(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    Json(req): Json<Value>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let configured_default = state.config_snapshot().gateway.default_model;
    let default_model = state
        .model_catalog
        .snapshot()
        .best_default_model(&configured_default);
    let raw_model = req
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_model)
        .to_owned();
    if let Some(proxied) =
        maybe_proxy_to_custom_or_omniai(&state, "responses", &raw_model, &req, &headers).await
    {
        return proxied;
    }
    let reasoning_effort = req
        .pointer("/reasoning/effort")
        .and_then(Value::as_str)
        .or_else(|| req.get("reasoning_effort").and_then(Value::as_str));
    let model = apply_reasoning_effort(raw_model, reasoning_effort);
    let prev_resp_id = req
        .get("previous_response_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let session_id = prev_resp_id
        .clone()
        .or_else(|| {
            headers
                .get("x-omni-session-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .or_else(|| {
            let inst = req
                .get("instructions")
                .and_then(Value::as_str)
                .unwrap_or("");
            let inp_first = req
                .get("input")
                .map(extract_compact_text)
                .unwrap_or_default();
            if inst.is_empty() && inp_first.is_empty() {
                None
            } else {
                Some(derive_prefix_session_key("resp", &model, inst, &inp_first))
            }
        });
    let existing_entry = session_id
        .as_deref()
        .and_then(|sid| state.get_session_entry(sid));
    let (session_cursor, session_account, existing_nonce, existing_sent_count) = existing_entry
        .map(|e| (Some(e.cursor), e.account_id, e.tool_nonce, e.sent_msg_count))
        .unwrap_or((None, None, None, 0));
    let (tools, ns_map) = extract_openai_tools(if is_muse_model(&model) {
        None
    } else {
        req.get("tools")
    });
    let tool_choice = parse_openai_tool_choice(req.get("tool_choice"));
    let tools_present = tools
        .as_ref()
        .is_some_and(|t| !t.is_empty() && !matches!(tool_choice, Some(ToolChoice::None)));
    let messages = responses_input_to_messages(&req, session_cursor.is_none());
    let use_delta_slice = prev_resp_id.is_some()
        && existing_sent_count > 0
        && messages.len() > existing_sent_count;
    let nonce = if use_delta_slice {
        existing_nonce.unwrap_or_else(generate_tool_nonce)
    } else {
        generate_tool_nonce()
    };
    let nonce_opt = if tools_present { Some(nonce.as_str()) } else { None };
    let (mut prompt, images) = if use_delta_slice {
        messages_to_prompt_with_nonce(
            &messages[existing_sent_count..],
            None,
            tool_choice.as_ref(),
            nonce_opt,
        )
    } else {
        messages_to_prompt_with_nonce(
            &messages,
            tools.as_deref(),
            tool_choice.as_ref(),
            nonce_opt,
        )
    };
    let text_format = req.pointer("/text/format");
    let wants_json_format = text_format
        .and_then(|tf| tf.get("type"))
        .and_then(Value::as_str)
        .is_some_and(|t| matches!(t, "json_object" | "json_schema"));
    let rf_inst = response_format_instruction(text_format);
    if !rf_inst.is_empty() {
        prompt.push_str(&rf_inst);
    }

    let input_tokens = estimate_tokens_local(&req);
    let next_sent_msg_count = messages.len() + 1;
    let saved_tool_nonce = if tools_present {
        Some(nonce.clone())
    } else {
        None
    };
    let account_id = req
        .get("account_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            headers
                .get("x-omni-account-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .or(session_account);
    let account_id = if (!images.is_empty() || session_id.is_some()) && account_id.is_none() {
        state.web_client.select_account_id_for_model(&model, None)
    } else {
        account_id
    };
    let file_refs = match upload_gateway_images(&state, images, account_id.as_deref()).await {
        Ok(refs) => refs,
        Err(resp) => return resp,
    };
    let stream = req
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let rid = format!("resp_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let mid = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let created_at = unix_secs_now();
    let router = state.router_snapshot();

    // REAL INCREMENTAL STREAMING for /v1/responses (Codex CLI & OpenAI Responses SDK)
    if stream {
        let mut upstream_rx = match router
            .stream_generate_with_cursor(
                &model,
                &prompt,
                file_refs,
                account_id.clone(),
                session_cursor.clone(),
            )
            .await
        {
            Ok(rx) => rx,
            Err(e) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": {"message": format!("upstream error: {e}")}})),
                )
                    .into_response();
            }
        };
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(64);
        let state_for_stream = Arc::clone(&state);
        let sid_for_stream = session_id.clone();
        let acc_for_stream = account_id.clone();
        let saved_nonce_stream = saved_tool_nonce.clone();
        tokio::spawn(async move {
            #[allow(unused_assignments)]
            let mut seq: usize = 0;
            macro_rules! send_ev {
                ($ev_name:expr, $payload:expr) => {{
                    let mut p: Value = $payload;
                    if let Some(obj) = p.as_object_mut() {
                        obj.insert("type".to_owned(), Value::String($ev_name.to_owned()));
                        obj.insert("sequence_number".to_owned(), json!(seq));
                    }
                    #[allow(unused_assignments)]
                    {
                        seq += 1;
                    }
                    tx.send(Ok(Event::default().event($ev_name).data(p.to_string())))
                        .await
                        .is_ok()
                }};
            }

            if !send_ev!(
                "response.created",
                json!({
                    "response": {
                        "id": rid,
                        "object": "response",
                        "created_at": created_at,
                        "status": "in_progress",
                        "model": model,
                        "output": []
                    }
                })
            ) {
                return;
            }

            let mut parser = NonceStreamingToolParser::new(&nonce);
            let mut out_idx: usize = 0;
            let mut output_items: Vec<Value> = Vec::new();
            let mut output_chars: usize = 0;

            let mut rs_id: Option<String> = None;
            let mut rs_out_idx: usize = 0;
            let mut rs_buf = String::new();

            let mut msg_started = false;
            let mut msg_out_idx: usize = 0;
            let mut msg_buf = String::new();

            let mut close_reasoning = |tx_out: &mut Vec<Value>| {
                let _ = tx_out;
            };
            let _ = &mut close_reasoning;

            while let Some(ev) = upstream_rx.recv().await {
                match ev {
                    Ok(StreamEvent::Cursor(c)) => {
                        let entry = SessionCursorEntry {
                            cursor: c,
                            account_id: acc_for_stream.clone(),
                            sent_msg_count: next_sent_msg_count,
                            tool_nonce: saved_nonce_stream.clone(),
                            model: None,
                            prefix_hash: None,
                            tools_hash: None,
                        };
                        state_for_stream.set_session_entry(&rid, entry.clone());
                        if let Some(ref sid) = sid_for_stream {
                            state_for_stream.set_session_entry(sid, entry);
                        }
                    }
                    Ok(StreamEvent::Thought(th)) => {
                        if th.trim().is_empty() {
                            continue;
                        }
                        output_chars += th.chars().count();
                        if rs_id.is_none() {
                            let new_rs_id = format!("rs_{}", &Uuid::new_v4().simple().to_string()[..12]);
                            rs_out_idx = out_idx;
                            out_idx += 1;
                            if !send_ev!(
                                "response.output_item.added",
                                json!({
                                    "output_index": rs_out_idx,
                                    "item": {
                                        "id": new_rs_id,
                                        "type": "reasoning",
                                        "status": "in_progress",
                                        "summary": []
                                    }
                                })
                            ) {
                                return;
                            }
                            rs_id = Some(new_rs_id);
                        }
                        rs_buf.push_str(&th);
                        if let Some(ref cur_rs) = rs_id
                            && !send_ev!(
                                "response.reasoning_summary_text.delta",
                                json!({
                                    "item_id": cur_rs,
                                    "output_index": rs_out_idx,
                                    "summary_index": 0,
                                    "delta": th
                                })
                            )
                        {
                            return;
                        }
                    }
                    Ok(StreamEvent::Delta(d)) => {
                        // Close active reasoning block once text/tool output starts
                        if let Some(cur_rs) = rs_id.take() {
                            let _ = send_ev!(
                                "response.reasoning_summary_text.done",
                                json!({
                                    "item_id": cur_rs,
                                    "output_index": rs_out_idx,
                                    "summary_index": 0,
                                    "text": rs_buf
                                })
                            );
                            let rs_item = json!({
                                "id": cur_rs,
                                "type": "reasoning",
                                "status": "completed",
                                "summary": [{"type": "summary_text", "text": rs_buf}]
                            });
                            let _ = send_ev!(
                                "response.output_item.done",
                                json!({
                                    "output_index": rs_out_idx,
                                    "item": rs_item
                                })
                            );
                            output_items.push(rs_item);
                            rs_buf.clear();
                        }

                        let (prose, calls) = if tools_present {
                            parser.push(&d)
                        } else {
                            (strip_builtin_code_exec_tail(&d), Vec::new())
                        };
                        if !prose.is_empty() {
                            output_chars += prose.chars().count();
                            if !msg_started {
                                msg_started = true;
                                msg_out_idx = out_idx;
                                out_idx += 1;
                                if !send_ev!(
                                    "response.output_item.added",
                                    json!({
                                        "output_index": msg_out_idx,
                                        "item": {
                                            "id": mid,
                                            "type": "message",
                                            "status": "in_progress",
                                            "role": "assistant",
                                            "content": []
                                        }
                                    })
                                ) {
                                    return;
                                }
                                if !send_ev!(
                                    "response.content_part.added",
                                    json!({
                                        "item_id": mid,
                                        "output_index": msg_out_idx,
                                        "content_index": 0,
                                        "part": {"type": "output_text", "text": "", "annotations": []}
                                    })
                                ) {
                                    return;
                                }
                            }
                            msg_buf.push_str(&prose);
                            if !send_ev!(
                                "response.output_text.delta",
                                json!({
                                    "item_id": mid,
                                    "output_index": msg_out_idx,
                                    "content_index": 0,
                                    "delta": prose
                                })
                            ) {
                                return;
                            }
                        }
                        for tc in calls {
                            if msg_started {
                                let final_part = json!({"type": "output_text", "text": msg_buf, "annotations": []});
                                let msg_item = json!({
                                    "type": "message",
                                    "id": mid,
                                    "role": "assistant",
                                    "status": "completed",
                                    "content": [final_part.clone()]
                                });
                                let _ = send_ev!("response.output_text.done", json!({"item_id": mid, "output_index": msg_out_idx, "content_index": 0, "text": msg_buf}));
                                let _ = send_ev!("response.content_part.done", json!({"item_id": mid, "output_index": msg_out_idx, "content_index": 0, "part": final_part}));
                                let _ = send_ev!("response.output_item.done", json!({"output_index": msg_out_idx, "item": msg_item}));
                                output_items.push(msg_item);
                                msg_started = false;
                                msg_buf.clear();
                            }
                            let fc_id = format!("fc_{}", &Uuid::new_v4().simple().to_string()[..12]);
                            let call_id = if tc.id.trim().is_empty() {
                                format!("call_{}", &Uuid::new_v4().simple().to_string()[..12])
                            } else {
                                tc.id.clone()
                            };
                            let args_str = tc.arguments.to_string();
                            output_chars += tc.name.len() + args_str.chars().count();
                            let (ns_opt, short_name) = if let Some((ns, cname)) = ns_map.get(&tc.name) {
                                (Some(ns.clone()), cname.clone())
                            } else {
                                let mut matches = ns_map.values().filter(|(_, cname)| cname == &tc.name);
                                match (matches.next(), matches.next()) {
                                    (Some((ns, cname)), None) => (Some(ns.clone()), cname.clone()),
                                    _ => (None, tc.name.clone()),
                                }
                            };
                            let cur_idx = out_idx;
                            out_idx += 1;
                            let mut added_item = json!({
                                "type": "function_call",
                                "id": fc_id,
                                "call_id": call_id,
                                "name": short_name,
                                "arguments": "",
                                "status": "in_progress"
                            });
                            let mut done_item = json!({
                                "type": "function_call",
                                "id": fc_id,
                                "call_id": call_id,
                                "name": short_name,
                                "arguments": args_str,
                                "status": "completed"
                            });
                            if let Some(ref ns) = ns_opt {
                                if let Some(o) = added_item.as_object_mut() {
                                    o.insert("namespace".to_owned(), Value::String(ns.clone()));
                                }
                                if let Some(o) = done_item.as_object_mut() {
                                    o.insert("namespace".to_owned(), Value::String(ns.clone()));
                                }
                            }
                            let _ = send_ev!("response.output_item.added", json!({"output_index": cur_idx, "item": added_item}));
                            let _ = send_ev!("response.function_call_arguments.delta", json!({"item_id": fc_id, "output_index": cur_idx, "delta": args_str}));
                            let _ = send_ev!("response.function_call_arguments.done", json!({"item_id": fc_id, "output_index": cur_idx, "arguments": args_str}));
                            let _ = send_ev!("response.output_item.done", json!({"output_index": cur_idx, "item": done_item}));
                            output_items.push(done_item);
                        }
                    }
                    Ok(StreamEvent::Done) => break,
                    Ok(_) => {}
                    Err(e) => {
                        let _ = send_ev!(
                            "response.failed",
                            json!({
                                "response": {
                                    "id": rid,
                                    "object": "response",
                                    "status": "failed",
                                    "error": {"code": "upstream_error", "message": format!("upstream error: {e}")}
                                }
                            })
                        );
                        return;
                    }
                }
            }

            if let Some(cur_rs) = rs_id.take() {
                let _ = send_ev!("response.reasoning_summary_text.done", json!({"item_id": cur_rs, "output_index": rs_out_idx, "summary_index": 0, "text": rs_buf}));
                let rs_item = json!({"id": cur_rs, "type": "reasoning", "status": "completed", "summary": [{"type": "summary_text", "text": rs_buf}]});
                let _ = send_ev!("response.output_item.done", json!({"output_index": rs_out_idx, "item": rs_item}));
                output_items.push(rs_item);
            }

            let (tail_prose, tail_calls) = if tools_present {
                parser.finish()
            } else {
                (String::new(), Vec::new())
            };
            if !tail_prose.is_empty() {
                output_chars += tail_prose.chars().count();
                if !msg_started {
                    msg_started = true;
                    msg_out_idx = out_idx;
                    out_idx += 1;
                    let _ = send_ev!("response.output_item.added", json!({"output_index": msg_out_idx, "item": {"id": mid, "type": "message", "status": "in_progress", "role": "assistant", "content": []}}));
                    let _ = send_ev!("response.content_part.added", json!({"item_id": mid, "output_index": msg_out_idx, "content_index": 0, "part": {"type": "output_text", "text": "", "annotations": []}}));
                }
                msg_buf.push_str(&tail_prose);
                let _ = send_ev!("response.output_text.delta", json!({"item_id": mid, "output_index": msg_out_idx, "content_index": 0, "delta": tail_prose}));
            }
            if msg_started {
                let final_part = json!({"type": "output_text", "text": msg_buf, "annotations": []});
                let msg_item = json!({"type": "message", "id": mid, "role": "assistant", "status": "completed", "content": [final_part.clone()]});
                let _ = send_ev!("response.output_text.done", json!({"item_id": mid, "output_index": msg_out_idx, "content_index": 0, "text": msg_buf}));
                let _ = send_ev!("response.content_part.done", json!({"item_id": mid, "output_index": msg_out_idx, "content_index": 0, "part": final_part}));
                let _ = send_ev!("response.output_item.done", json!({"output_index": msg_out_idx, "item": msg_item}));
                output_items.push(msg_item);
            }
            for tc in tail_calls {
                let fc_id = format!("fc_{}", &Uuid::new_v4().simple().to_string()[..12]);
                let call_id = if tc.id.trim().is_empty() {
                    format!("call_{}", &Uuid::new_v4().simple().to_string()[..12])
                } else {
                    tc.id.clone()
                };
                let args_str = tc.arguments.to_string();
                output_chars += tc.name.len() + args_str.chars().count();
                let (ns_opt, short_name) = if let Some((ns, cname)) = ns_map.get(&tc.name) {
                    (Some(ns.clone()), cname.clone())
                } else {
                    let mut matches = ns_map.values().filter(|(_, cname)| cname == &tc.name);
                    match (matches.next(), matches.next()) {
                        (Some((ns, cname)), None) => (Some(ns.clone()), cname.clone()),
                        _ => (None, tc.name.clone()),
                    }
                };
                let cur_idx = out_idx;
                out_idx += 1;
                let mut added_item = json!({"type": "function_call", "id": fc_id, "call_id": call_id, "name": short_name, "arguments": "", "status": "in_progress"});
                let mut done_item = json!({"type": "function_call", "id": fc_id, "call_id": call_id, "name": short_name, "arguments": args_str, "status": "completed"});
                if let Some(ref ns) = ns_opt {
                    if let Some(o) = added_item.as_object_mut() {
                        o.insert("namespace".to_owned(), Value::String(ns.clone()));
                    }
                    if let Some(o) = done_item.as_object_mut() {
                        o.insert("namespace".to_owned(), Value::String(ns.clone()));
                    }
                }
                let _ = send_ev!("response.output_item.added", json!({"output_index": cur_idx, "item": added_item}));
                let _ = send_ev!("response.function_call_arguments.delta", json!({"item_id": fc_id, "output_index": cur_idx, "delta": args_str}));
                let _ = send_ev!("response.function_call_arguments.done", json!({"item_id": fc_id, "output_index": cur_idx, "arguments": args_str}));
                let _ = send_ev!("response.output_item.done", json!({"output_index": cur_idx, "item": done_item}));
                output_items.push(done_item);
            }

            let out_tokens = (output_chars / 4).max(1);
            let final_resp = json!({
                "id": rid,
                "object": "response",
                "created_at": created_at,
                "status": "completed",
                "model": model,
                "output": output_items,
                "usage": {
                    "input_tokens": input_tokens,
                    "output_tokens": out_tokens,
                    "total_tokens": input_tokens + out_tokens
                }
            });
            let _ = send_ev!("response.completed", json!({"response": final_resp}));
        });
        return Sse::new(ReceiverStream::new(rx))
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
            .into_response();
    }

    let mut gen_res = match router
        .generate_detailed_with_session(
            &model,
            &prompt,
            file_refs.clone(),
            account_id.clone(),
            session_cursor.clone(),
            session_id.clone(),
        )
        .await
    {
        Ok(res) => res,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": {"message": format!("upstream error: {e}")}})),
            )
                .into_response();
        }
    };
    let (mut clean_text, mut tool_calls) = if tools_present {
        parse_nonce_tool_calls(&gen_res.text, &nonce)
    } else {
        (strip_builtin_code_exec_tail(&gen_res.text), Vec::new())
    };
    if let Some(reason) = detect_tool_drift(
        &gen_res.text,
        &clean_text,
        &tool_calls,
        tools_present,
        tool_choice.as_ref(),
        if tools_present { Some(&nonce) } else { None },
    ) {
        let retry_prompt = build_drift_recovery_prompt(
            &prompt,
            reason,
            if tools_present { Some(&nonce) } else { None },
        );
        if let Ok(retry_res) = router
            .generate_detailed_with_session(
                &model,
                &retry_prompt,
                file_refs,
                account_id.clone(),
                gen_res.cursor.clone().or(session_cursor),
                session_id.clone(),
            )
            .await
        {
            gen_res = retry_res;
            let parsed = if tools_present {
                parse_nonce_tool_calls(&gen_res.text, &nonce)
            } else {
                (strip_builtin_code_exec_tail(&gen_res.text), Vec::new())
            };
            clean_text = parsed.0;
            tool_calls = parsed.1;
        }
    }
    if wants_json_format && tool_calls.is_empty() && !clean_text.is_empty() {
        clean_text = unwrap_json_response(&clean_text);
    }
    if let Some(ref c) = gen_res.cursor {
        let entry = SessionCursorEntry {
            cursor: c.clone(),
            account_id: account_id.clone(),
            sent_msg_count: next_sent_msg_count,
            tool_nonce: saved_tool_nonce,
            model: None,
            prefix_hash: None,
            tools_hash: None,
        };
        state.set_session_entry(&rid, entry.clone());
        if let Some(ref sid) = session_id {
            state.set_session_entry(sid, entry);
        }
    }
    let mut output_items: Vec<Value> = Vec::new();
    let mut comp_chars: usize = 0;
    if let Some(th) = gen_res.thought.as_deref().filter(|s| !s.trim().is_empty()) {
        comp_chars += th.chars().count();
        output_items.push(json!({
            "id": format!("rs_{}", &Uuid::new_v4().simple().to_string()[..12]),
            "type": "reasoning",
            "status": "completed",
            "summary": [{"type": "summary_text", "text": th}]
        }));
    }
    let include_msg = !clean_text.trim().is_empty() || tool_calls.is_empty();
    let final_part = json!({"type": "output_text", "text": clean_text, "annotations": []});
    let msg_item = json!({
        "type": "message",
        "id": mid,
        "role": "assistant",
        "status": "completed",
        "content": [final_part]
    });
    if include_msg {
        comp_chars += clean_text.chars().count();
        output_items.push(msg_item);
    }
    for tc in &tool_calls {
        let fc_id = format!("fc_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let call_id = if tc.id.trim().is_empty() {
            format!("call_{}", &Uuid::new_v4().simple().to_string()[..12])
        } else {
            tc.id.clone()
        };
        let args_str = tc.arguments.to_string();
        comp_chars += tc.name.len() + args_str.chars().count();
        let (ns_opt, short_name) = if let Some((ns, cname)) = ns_map.get(&tc.name) {
            (Some(ns.clone()), cname.clone())
        } else {
            let mut matches = ns_map.values().filter(|(_, cname)| cname == &tc.name);
            match (matches.next(), matches.next()) {
                (Some((ns, cname)), None) => (Some(ns.clone()), cname.clone()),
                _ => (None, tc.name.clone()),
            }
        };
        let mut item = json!({
            "type": "function_call",
            "id": fc_id,
            "call_id": call_id,
            "name": short_name,
            "arguments": args_str,
            "status": "completed"
        });
        if let Some(ref ns) = ns_opt
            && let Some(obj) = item.as_object_mut()
        {
            obj.insert("namespace".to_owned(), Value::String(ns.clone()));
        }
        output_items.push(item);
    }
    let out_tokens = (comp_chars / 4).max(1);
    let final_resp = json!({
        "id": rid,
        "object": "response",
        "created_at": created_at,
        "status": "completed",
        "model": model,
        "output": output_items,
        "usage": {
            "input_tokens": input_tokens,
            "output_tokens": out_tokens,
            "total_tokens": input_tokens + out_tokens
        }
    });
    let mut resp = Json(final_resp).into_response();
    if let Some(ref c) = gen_res.cursor
        && let Ok(hv) = axum::http::HeaderValue::from_str(&c.conversation_id)
    {
        resp.headers_mut().insert("x-omni-conversation-id", hv);
    }
    resp
}

async fn google_generate(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    Path(model_action): Path<String>,
    Json(req): Json<Value>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let configured_default = state.config_snapshot().gateway.default_model;
    let default_model = state
        .model_catalog
        .snapshot()
        .best_default_model(&configured_default);
    let mut parts_ma = model_action.splitn(2, ':');
    let raw_model = parts_ma.next().unwrap_or("").trim();
    let action = parts_ma.next().unwrap_or("generateContent").trim();
    let is_stream = action.eq_ignore_ascii_case("streamGenerateContent");
    let stripped_model = raw_model.strip_prefix("models/").unwrap_or(raw_model).trim();
    let model = if stripped_model.is_empty() {
        default_model
    } else {
        stripped_model.to_owned()
    };
    let (prompt, images) = google_contents_to_prompt(&req);
    let include_thoughts = req
        .pointer("/generationConfig/thinkingConfig/includeThoughts")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    // Auto 1-session cursor matching for Gemini API format
    let session_id = headers
        .get("x-omni-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            let sys_txt = req
                .get("systemInstruction")
                .or_else(|| req.get("system_instruction"))
                .map(extract_compact_text)
                .unwrap_or_default();
            let first_content = req
                .get("contents")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|c| c.get("parts"))
                .map(extract_compact_text)
                .unwrap_or_default();
            if sys_txt.is_empty() && first_content.is_empty() {
                None
            } else {
                Some(derive_prefix_session_key("goog", &model, &sys_txt, &first_content))
            }
        });
    let contents_len = req
        .get("contents")
        .and_then(Value::as_array)
        .map(|a| a.len())
        .unwrap_or(1);
    // Avoid duplicating full multi-turn `[Tool result for ...]` / `[Assistant]:` transcripts
    // into an existing Gemini Web chat cursor when `google_contents_to_prompt` sends the full
    // `contents` array. Only reuse a continuation cursor when the caller opts in with
    // `x-omni-use-cursor: 1` and sends a single incremental turn (`contents_len == 1`).
    let allow_google_cursor = headers
        .get("x-omni-use-cursor")
        .and_then(|v| v.to_str().ok())
        == Some("1")
        && contents_len == 1;
    let existing_entry = if allow_google_cursor {
        session_id
            .as_deref()
            .and_then(|sid| state.get_session_entry(sid))
    } else {
        None
    };
    let (session_cursor, session_account) = existing_entry
        .map(|e| (Some(e.cursor), e.account_id))
        .unwrap_or((None, None));

    let account_id = headers
        .get("x-omni-account-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or(session_account);
    let account_id = if (!images.is_empty() || session_id.is_some()) && account_id.is_none() {
        state.web_client.select_account_id_for_model(&model, None)
    } else {
        account_id
    };
    let file_refs = match upload_gateway_images(&state, images, account_id.as_deref()).await {
        Ok(refs) => refs,
        Err(resp) => return resp,
    };
    let router = state.router_snapshot();

    if is_stream {
        let mut upstream_rx = match router
            .stream_generate_with_cursor(
                &model,
                &prompt,
                file_refs.clone(),
                account_id.clone(),
                session_cursor.clone(),
            )
            .await
        {
            Ok(rx) => rx,
            Err(e) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": {"message": format!("upstream error: {e}")}})),
                )
                    .into_response();
            }
        };
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(32);
        let state_for_stream = Arc::clone(&state);
        let sid_for_stream = session_id.clone();
        let mut acc_for_stream = account_id.clone();
        let model_for_stream = model.clone();
        let router_for_stream = Arc::clone(&router);
        let prompt_for_stream = prompt.clone();
        let file_refs_for_stream = file_refs;
        let has_google_tools = req
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|arr| !arr.is_empty());
        tokio::spawn(async move {
            let mut filter = StreamingToolFilter::new("function_call", true);
            let mut emitted_visible_content: usize = 0;
            let mut emitted_tool_calls: usize = 0;
            let mut recovery_attempted = false;
            let mut pending_cursor: Option<omni_gemini::ConversationCursor> = None;

            'goog_outer: loop {
                while let Some(ev) = upstream_rx.recv().await {
                    match ev {
                        Ok(StreamEvent::Cursor(c)) => {
                            pending_cursor = Some(c);
                        }
                        Ok(StreamEvent::Thought(th)) => {
                            if include_thoughts && !th.trim().is_empty() {
                                let chunk = json!({
                                    "candidates": [{
                                        "content": {"parts": [{"thought": true, "text": th}], "role": "model"},
                                        "index": 0
                                    }],
                                    "modelVersion": model_for_stream
                                });
                                if tx.send(Ok(Event::default().data(chunk.to_string()))).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Ok(StreamEvent::Delta(d)) => {
                            let clean_raw =
                                strip_echoed_transcript_blocks(&strip_builtin_code_exec_tail(&d));
                            let clean_d = if has_google_tools {
                                filter.push(&clean_raw)
                            } else {
                                clean_raw
                            };
                            if !clean_d.is_empty() {
                                emitted_visible_content +=
                                    clean_d.chars().filter(|c| !c.is_whitespace()).count();
                                let chunk = json!({
                                    "candidates": [{
                                        "content": {"parts": [{"text": clean_d}], "role": "model"},
                                        "index": 0
                                    }],
                                    "modelVersion": model_for_stream
                                });
                                if tx.send(Ok(Event::default().data(chunk.to_string()))).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Ok(StreamEvent::Image(img)) => {
                            let dl = download_image_if_possible(
                                &state_for_stream,
                                acc_for_stream.as_deref(),
                                &img,
                            )
                            .await;
                            let part = format_generated_image_google_part(&img, dl.as_ref());
                            emitted_visible_content += 1;
                            let chunk = json!({
                                "candidates": [{
                                    "content": {"parts": [part], "role": "model"},
                                    "index": 0
                                }],
                                "modelVersion": model_for_stream
                            });
                            if tx.send(Ok(Event::default().data(chunk.to_string()))).await.is_err() {
                                return;
                            }
                        }
                        Ok(StreamEvent::Done) => break,
                        Ok(_) => {}
                        Err(e) => {
                            let err_ev = json!({"error": {"code": 502, "message": format!("upstream error: {e}")}});
                            let _ = tx.send(Ok(Event::default().data(err_ev.to_string()))).await;
                            return;
                        }
                    }
                }

                let mut final_parts = Vec::new();
                if has_google_tools {
                    let finished = std::mem::replace(
                        &mut filter,
                        StreamingToolFilter::new("function_call", true),
                    );
                    let (tail_txt, fcs) = finished.finish();
                    let tail_clean = strip_echoed_transcript_blocks(&tail_txt);
                    if !tail_clean.trim().is_empty() {
                        emitted_visible_content +=
                            tail_clean.chars().filter(|c| !c.is_whitespace()).count();
                        final_parts.push(json!({"text": tail_clean}));
                    }
                    for fc in fcs {
                        emitted_tool_calls += 1;
                        final_parts.push(json!({"functionCall": {"name": fc.name, "args": fc.arguments}}));
                    }
                }

                if emitted_visible_content == 0 && emitted_tool_calls == 0 && !recovery_attempted {
                    recovery_attempted = true;
                    if let Some(ref sid) = sid_for_stream {
                        state_for_stream.remove_session_entry(sid);
                    }
                    pending_cursor = None;
                    acc_for_stream = None;
                    let reason = if has_google_tools {
                        "empty_tool_turn"
                    } else {
                        "empty_output"
                    };
                    let retry_prompt = build_drift_recovery_prompt(&prompt_for_stream, reason, None);
                    if let Ok(retry_rx) = router_for_stream
                        .stream_generate_with_cursor(
                            &model_for_stream,
                            &retry_prompt,
                            file_refs_for_stream.clone(),
                            None,
                            None,
                        )
                        .await
                    {
                        upstream_rx = retry_rx;
                        continue 'goog_outer;
                    }
                }

                if emitted_visible_content == 0 && emitted_tool_calls == 0 && final_parts.is_empty() {
                    final_parts.push(json!({
                        "text": "I received an empty response from the upstream model after automatic recovery. Please retry the last step."
                    }));
                } else if let Some(ref sid) = sid_for_stream
                    && let Some(c) = pending_cursor
                {
                    state_for_stream.set_session_entry(
                        sid,
                        SessionCursorEntry {
                            cursor: c,
                            account_id: acc_for_stream.clone(),
                            sent_msg_count: contents_len + 1,
                            tool_nonce: None,
                            model: None,
                            prefix_hash: None,
                            tools_hash: None,
                        },
                    );
                }

                let end = json!({
                    "candidates": [{
                        "content": {"parts": final_parts, "role": "model"},
                        "finishReason": "STOP",
                        "index": 0
                    }],
                    "modelVersion": model_for_stream
                });
                let _ = tx.send(Ok(Event::default().data(end.to_string()))).await;
                break 'goog_outer;
            }
        });
        return Sse::new(ReceiverStream::new(rx))
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
            .into_response();
    }

    let gen_res = match router
        .generate_detailed_with_cursor(&model, &prompt, file_refs, account_id.clone(), session_cursor)
        .await
    {
        Ok(res) => res,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": {"message": format!("upstream error: {e}")}})),
            )
                .into_response();
        }
    };
    if let Some(ref sid) = session_id
        && let Some(ref c) = gen_res.cursor
    {
        state.set_session_entry(
            sid,
            SessionCursorEntry {
                cursor: c.clone(),
                account_id: account_id.clone(),
                sent_msg_count: contents_len + 1,
                tool_nonce: None,
                model: None,
                prefix_hash: None,
                tools_hash: None,
            },
        );
    }
    let stripped_text = strip_builtin_code_exec_tail(&gen_res.text);
    let (clean, fcs) = parse_google_function_calls(&stripped_text);
    let mut parts = Vec::new();
    if include_thoughts
        && let Some(th) = gen_res.thought.as_deref().filter(|s| !s.trim().is_empty())
    {
        parts.push(json!({"thought": true, "text": th}));
    }
    if !clean.is_empty() {
        parts.push(json!({"text": clean}));
    }
    for fc in fcs {
        parts.push(json!({"functionCall": {"name": fc.name, "args": fc.arguments}}));
    }
    for img in &gen_res.images {
        let dl = download_image_if_possible(&state, account_id.as_deref(), img).await;
        parts.push(format_generated_image_google_part(img, dl.as_ref()));
    }
    let mut resp = Json(json!({
        "candidates": [{"content": {"parts": parts, "role": "model"}, "finishReason": "STOP", "index": 0}],
        "modelVersion": model
    }))
    .into_response();
    if let Some(ref c) = gen_res.cursor
        && let Ok(hv) = axum::http::HeaderValue::from_str(&c.conversation_id)
    {
        resp.headers_mut().insert("x-omni-conversation-id", hv);
    }
    resp
}

async fn agent_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    Json(req): Json<Value>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let configured_default = state.config_snapshot().gateway.default_model;
    let default_model = state
        .model_catalog
        .snapshot()
        .best_default_model(&configured_default);
    let model = req
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_model);
    let prompt = req.get("prompt").and_then(Value::as_str).unwrap_or("");
    let max_steps = req.get("max_steps").and_then(Value::as_u64).unwrap_or(12) as usize;
    let account_id = req
        .get("account_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            headers
                .get("x-omni-account-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });
    let attachments: Vec<crate::agent_loop::AgentAttachmentInput> = match req.get("attachments") {
        Some(v) if !v.is_null() => match serde_json::from_value(v.clone()) {
            Ok(list) => list,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": format!("invalid attachments payload: {e}")})),
                )
                    .into_response();
            }
        },
        _ => Vec::new(),
    };
    match crate::agent_loop::run_local_agent_loop_with_attachments(
        &state,
        model,
        prompt,
        max_steps,
        account_id,
        attachments,
    )
    .await
    {
        Ok(res) => Json(json!(res)).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"error": e}))).into_response(),
    }
}

fn append_nano_banana_models(data: &mut Vec<Value>) {
    for (id, display_name, desc) in [
        (
            "nano-banana",
            "Nano Banana (Gemini Image)",
            "Google Gemini Web native image generation & editing (Nano Banana / Imagen)",
        ),
        (
            "nano-banana-pro",
            "Nano Banana Pro (Gemini Image)",
            "Google Gemini Web high-fidelity image generation & editing (Nano Banana Pro)",
        ),
    ] {
        if !data
            .iter()
            .any(|x| x.get("id").and_then(Value::as_str) == Some(id))
        {
            data.push(json!({
                "id": id,
                "display_name": display_name,
                "object": "model",
                "created": 1700000000,
                "owned_by": "google",
                "mode_label": "Image generation",
                "supports_thinking_level": false,
                "thinking_options": [],
                "description": desc,
            }));
        }
    }
}

fn select_account_for_image_download(
    state: &AppState,
    account_id: Option<&str>,
) -> Option<AccountSession> {
    if let Some(id) = account_id
        && let Some(acc) = state.account_pool.get_by_id(id)
    {
        return Some(acc);
    }
    state.account_pool.select().map(|(_, acc)| acc)
}

async fn download_image_if_possible(
    state: &AppState,
    account_id: Option<&str>,
    img: &GeneratedImage,
) -> Option<DownloadedImage> {
    let account = select_account_for_image_download(state, account_id)?;
    let policy = EgressPolicy::default();
    let client = reqwest::Client::new();
    download_generated_image(&client, &account, img, Some(&policy))
        .await
        .ok()
}

fn format_generated_image_markdown(
    img: &GeneratedImage,
    downloaded: Option<&DownloadedImage>,
) -> String {
    let alt = img
        .alt
        .as_deref()
        .or(img.title.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Generated Image")
        .replace(['[', ']'], "");
    if let Some(dl) = downloaded {
        let b64 = BASE64_STANDARD.encode(&dl.bytes);
        format!("![{alt}](data:{};base64,{b64})", dl.mime_type)
    } else {
        format!("![{alt}]({})", img.url)
    }
}

fn format_generated_image_google_part(
    img: &GeneratedImage,
    downloaded: Option<&DownloadedImage>,
) -> Value {
    if let Some(dl) = downloaded {
        json!({
            "inlineData": {
                "mimeType": dl.mime_type,
                "data": BASE64_STANDARD.encode(&dl.bytes)
            }
        })
    } else {
        json!({
            "text": format_generated_image_markdown(img, None)
        })
    }
}

fn map_size_to_aspect_ratio(size: Option<&str>, explicit_ar: Option<&str>) -> Option<String> {
    if let Some(ar) = explicit_ar.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(ar.to_owned());
    }
    let s = size?.trim().to_ascii_lowercase();
    if s.is_empty() {
        return None;
    }
    if s.contains(':') {
        return Some(s);
    }
    let (w_str, h_str) = s.split_once('x')?;
    let w: u32 = w_str.trim().parse().ok()?;
    let h: u32 = h_str.trim().parse().ok()?;
    if w == 0 || h == 0 {
        return None;
    }
    if w == h {
        Some("1:1".to_owned())
    } else if w * 9 >= h * 15 {
        Some("16:9".to_owned())
    } else if h * 9 >= w * 15 {
        Some("9:16".to_owned())
    } else if w > h {
        Some("4:3".to_owned())
    } else {
        Some("3:4".to_owned())
    }
}

fn image_input_from_str(raw: &str) -> Result<ImageInput, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty image input".to_owned());
    }
    if trimmed.starts_with("data:") {
        let rest = trimmed
            .strip_prefix("data:")
            .ok_or_else(|| "invalid data url".to_owned())?;
        let (meta, data) = rest
            .split_once(',')
            .ok_or_else(|| "malformed data url".to_owned())?;
        let mime = meta
            .strip_suffix(";base64")
            .unwrap_or(meta)
            .split(';')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("image/png")
            .to_owned();
        let bytes = BASE64_STANDARD
            .decode(data.trim())
            .map_err(|e| format!("invalid base64 data url: {e}"))?;
        let detected = detect_image_mime(&bytes, &mime);
        return Ok(ImageInput::Bytes(bytes, detected));
    }
    if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        return Ok(ImageInput::Url(trimmed.to_owned(), "image/png".to_owned()));
    }
    let bytes = BASE64_STANDARD
        .decode(trimmed)
        .map_err(|e| format!("invalid base64 image string: {e}"))?;
    let detected = detect_image_mime(&bytes, "image/png");
    Ok(ImageInput::Bytes(bytes, detected))
}

#[derive(Default)]
struct ParsedImageEditRequest {
    prompt: String,
    model: String,
    size: Option<String>,
    aspect_ratio: Option<String>,
    response_format: String,
    account_id: Option<String>,
    n: usize,
    images: Vec<ImageInput>,
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    for part in content_type.split(';') {
        let p = part.trim();
        if let Some(val) = p
            .strip_prefix("boundary=")
            .or_else(|| p.strip_prefix("BOUNDARY="))
        {
            let cleaned = val.trim().trim_matches('"').trim();
            if !cleaned.is_empty() {
                return Some(cleaned.to_owned());
            }
        }
    }
    None
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_multipart_image_edit(
    content_type: &str,
    body: &[u8],
) -> Result<ParsedImageEditRequest, String> {
    let boundary = extract_multipart_boundary(content_type)
        .ok_or_else(|| "missing multipart boundary".to_owned())?;
    let delim = format!("--{boundary}").into_bytes();
    let mut parsed = ParsedImageEditRequest {
        model: "nano-banana".to_owned(),
        response_format: "b64_json".to_owned(),
        n: 1,
        ..Default::default()
    };

    let mut pos = find_bytes(body, &delim).ok_or_else(|| "invalid multipart body".to_owned())?;
    pos += delim.len();

    while pos < body.len() {
        if body[pos..].starts_with(b"--") {
            break;
        }
        if body[pos..].starts_with(b"\r\n") {
            pos += 2;
        } else if body[pos..].starts_with(b"\n") {
            pos += 1;
        }
        let next_pos = match find_bytes(&body[pos..], &delim) {
            Some(rel) => pos + rel,
            None => break,
        };
        let mut part = &body[pos..next_pos];
        if part.ends_with(b"\r\n") {
            part = &part[..part.len() - 2];
        } else if part.ends_with(b"\n") {
            part = &part[..part.len() - 1];
        }
        let (hdr_bytes, content) = if let Some(sep) = find_bytes(part, b"\r\n\r\n") {
            (&part[..sep], &part[sep + 4..])
        } else if let Some(sep) = find_bytes(part, b"\n\n") {
            (&part[..sep], &part[sep + 2..])
        } else {
            pos = next_pos + delim.len();
            continue;
        };
        let hdr_str = String::from_utf8_lossy(hdr_bytes);
        let mut field_name = String::new();
        let mut part_ct = "image/png".to_owned();
        for line in hdr_str.lines() {
            let lower = line.to_ascii_lowercase();
            if lower.starts_with("content-disposition:") {
                if let Some(idx) = line.find("name=\"") {
                    let after = &line[idx + 6..];
                    if let Some(end) = after.find('"') {
                        field_name = after[..end].to_owned();
                    }
                }
            } else if lower.starts_with("content-type:") {
                part_ct = line
                    .split_once(':')
                    .map(|(_, v)| v.trim().to_owned())
                    .unwrap_or_else(|| "image/png".to_owned());
            }
        }

        match field_name.as_str() {
            "prompt" => parsed.prompt = String::from_utf8_lossy(content).trim().to_owned(),
            "model" => {
                let m = String::from_utf8_lossy(content).trim().to_owned();
                if !m.is_empty() {
                    parsed.model = m;
                }
            }
            "size" => {
                let s = String::from_utf8_lossy(content).trim().to_owned();
                if !s.is_empty() {
                    parsed.size = Some(s);
                }
            }
            "aspect_ratio" => {
                let s = String::from_utf8_lossy(content).trim().to_owned();
                if !s.is_empty() {
                    parsed.aspect_ratio = Some(s);
                }
            }
            "response_format" => {
                let rf = String::from_utf8_lossy(content).trim().to_ascii_lowercase();
                if matches!(rf.as_str(), "b64_json" | "url") {
                    parsed.response_format = rf;
                }
            }
            "account_id" => {
                let a = String::from_utf8_lossy(content).trim().to_owned();
                if !a.is_empty() {
                    parsed.account_id = Some(a);
                }
            }
            "n" => {
                if let Ok(v) = String::from_utf8_lossy(content).trim().parse::<usize>() {
                    parsed.n = v.clamp(1, 4);
                }
            }
            "image" | "image[]" | "images" => {
                if !content.is_empty() {
                    let mime = detect_image_mime(content, &part_ct);
                    parsed.images.push(ImageInput::Bytes(content.to_vec(), mime));
                }
            }
            _ => {}
        }

        pos = next_pos + delim.len();
    }

    Ok(parsed)
}

fn format_openai_images_response(
    downloaded: Vec<DownloadedImage>,
    caption: &str,
    response_format: &str,
    limit: usize,
) -> Value {
    let created = unix_secs_now();
    let revised = caption.trim();
    let data: Vec<Value> = downloaded
        .into_iter()
        .take(limit.max(1))
        .map(|dl| {
            let mut item = if response_format == "url" {
                json!({ "url": dl.url })
            } else {
                json!({ "b64_json": BASE64_STANDARD.encode(&dl.bytes) })
            };
            if let Some(obj) = item.as_object_mut() {
                if !revised.is_empty() {
                    obj.insert("revised_prompt".to_owned(), Value::String(revised.to_owned()));
                } else if let Some(alt) = dl.alt.or(dl.title) {
                    obj.insert("revised_prompt".to_owned(), Value::String(alt));
                }
                obj.insert("mime_type".to_owned(), Value::String(dl.mime_type));
            }
            item
        })
        .collect();
    json!({
        "created": created,
        "data": data,
    })
}

async fn images_generations(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    Json(req): Json<Value>,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let prompt = req
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if prompt.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "prompt is required"}})),
        )
            .into_response();
    }
    let model = req
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("nano-banana")
        .to_owned();
    let n = req
        .get("n")
        .and_then(Value::as_u64)
        .map(|v| (v as usize).clamp(1, 4))
        .unwrap_or(1);
    let aspect_ratio = map_size_to_aspect_ratio(
        req.get("size").and_then(Value::as_str),
        req.get("aspect_ratio").and_then(Value::as_str),
    );
    let response_format = req
        .get("response_format")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| matches!(s.as_str(), "b64_json" | "url"))
        .unwrap_or_else(|| "b64_json".to_owned());
    let account_id = req
        .get("account_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            headers
                .get("x-omni-account-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });

    let router = state.router_snapshot();
    let policy = EgressPolicy::default();
    match router
        .generate_images(
            &model,
            prompt,
            aspect_ratio.as_deref(),
            Vec::new(),
            account_id,
            Some(&policy),
        )
        .await
    {
        Ok((downloaded, caption, _tel)) => {
            if downloaded.is_empty() {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": {"message": "upstream returned no generated images"}})),
                )
                    .into_response();
            }
            Json(format_openai_images_response(
                downloaded,
                &caption,
                &response_format,
                n,
            ))
            .into_response()
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({"error": {"message": format!("image generation error: {e}")}})),
        )
            .into_response(),
    }
}

async fn images_edits(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ApiKeyQuery>,
    body: Bytes,
) -> Response {
    if !check_api_key(&state, &headers, &q) {
        return unauthorized();
    }
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let parsed = if content_type.to_ascii_lowercase().contains("multipart/form-data") {
        match parse_multipart_image_edit(content_type, &body) {
            Ok(p) => p,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": {"message": e}})),
                )
                    .into_response();
            }
        }
    } else {
        let req: Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": {"message": format!("invalid json body: {e}")}})),
                )
                    .into_response();
            }
        };
        let mut images = Vec::new();
        if let Some(arr) = req.get("images").and_then(Value::as_array) {
            for item in arr {
                if let Some(s) = item.as_str() {
                    match image_input_from_str(s) {
                        Ok(img) => images.push(img),
                        Err(e) => {
                            return (
                                StatusCode::BAD_REQUEST,
                                Json(json!({"error": {"message": e}})),
                            )
                                .into_response();
                        }
                    }
                }
            }
        }
        if let Some(single) = req.get("image") {
            if let Some(s) = single.as_str() {
                match image_input_from_str(s) {
                    Ok(img) => images.push(img),
                    Err(e) => {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"error": {"message": e}})),
                        )
                            .into_response();
                    }
                }
            } else if let Some(arr) = single.as_array() {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        match image_input_from_str(s) {
                            Ok(img) => images.push(img),
                            Err(e) => {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    Json(json!({"error": {"message": e}})),
                                )
                                    .into_response();
                            }
                        }
                    }
                }
            }
        }
        ParsedImageEditRequest {
            prompt: req
                .get("prompt")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("")
                .to_owned(),
            model: req
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("nano-banana")
                .to_owned(),
            size: req.get("size").and_then(Value::as_str).map(str::to_owned),
            aspect_ratio: req
                .get("aspect_ratio")
                .and_then(Value::as_str)
                .map(str::to_owned),
            response_format: req
                .get("response_format")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| matches!(s.as_str(), "b64_json" | "url"))
                .unwrap_or_else(|| "b64_json".to_owned()),
            account_id: req
                .get("account_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            n: req
                .get("n")
                .and_then(Value::as_u64)
                .map(|v| (v as usize).clamp(1, 4))
                .unwrap_or(1),
            images,
        }
    };

    if parsed.prompt.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "prompt is required"}})),
        )
            .into_response();
    }
    if parsed.images.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "at least one reference image is required"}})),
        )
            .into_response();
    }
    if parsed.images.len() > MAX_GATEWAY_IMAGES {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": format!("too many images: max {MAX_GATEWAY_IMAGES}")}})),
        )
            .into_response();
    }

    let account_id = parsed.account_id.or_else(|| {
        headers
            .get("x-omni-account-id")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    });
    let aspect_ratio =
        map_size_to_aspect_ratio(parsed.size.as_deref(), parsed.aspect_ratio.as_deref());
    let router = state.router_snapshot();
    let policy = EgressPolicy::default();

    match router
        .generate_images(
            &parsed.model,
            &parsed.prompt,
            aspect_ratio.as_deref(),
            parsed.images,
            account_id,
            Some(&policy),
        )
        .await
    {
        Ok((downloaded, caption, _tel)) => {
            if downloaded.is_empty() {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": {"message": "upstream returned no edited images"}})),
                )
                    .into_response();
            }
            Json(format_openai_images_response(
                downloaded,
                &caption,
                &parsed.response_format,
                parsed.n,
            ))
            .into_response()
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({"error": {"message": format!("image edit error: {e}")}})),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_check_api_key_fail_closed_when_api_keys_empty() {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_gw_auth_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let state = AppState::build(dir.clone(), omni_core::config::OmniConfig::default()).unwrap();
        let mcp_tok = state.mcp_token_value();
        let empty_q = ApiKeyQuery { key: None };

        // Default: api_keys empty + allow_unauthenticated_localhost = false -> unauthenticated rejected
        assert!(!check_api_key(&state, &HeaderMap::new(), &empty_q));

        let mut wrong_hdr = HeaderMap::new();
        wrong_hdr.insert("authorization", "Bearer wrong-key".parse().unwrap());
        assert!(!check_api_key(&state, &wrong_hdr, &empty_q));

        // Matching secret-token (mcp_token) accepted via Bearer, x-api-key, x-goog-api-key, or ?key=
        let mut bearer_hdr = HeaderMap::new();
        bearer_hdr.insert(
            "authorization",
            format!("Bearer {mcp_tok}").parse().unwrap(),
        );
        assert!(check_api_key(&state, &bearer_hdr, &empty_q));

        let mut xapi_hdr = HeaderMap::new();
        xapi_hdr.insert("x-api-key", mcp_tok.parse().unwrap());
        assert!(check_api_key(&state, &xapi_hdr, &empty_q));

        assert!(check_api_key(
            &state,
            &HeaderMap::new(),
            &ApiKeyQuery {
                key: Some(mcp_tok.clone())
            }
        ));

        // Opt-in allow_unauthenticated_localhost = true allows empty headers
        state.config_write().gateway.allow_unauthenticated_localhost = true;
        assert!(check_api_key(&state, &HeaderMap::new(), &empty_q));

        // Explicit api_keys override fallback
        {
            let mut cfg = state.config_write();
            cfg.gateway.allow_unauthenticated_localhost = false;
            cfg.gateway.api_keys = vec!["sk-explicit-only".to_owned()];
        }
        assert!(!check_api_key(&state, &bearer_hdr, &empty_q));
        let mut exp_hdr = HeaderMap::new();
        exp_hdr.insert("authorization", "Bearer sk-explicit-only".parse().unwrap());
        assert!(check_api_key(&state, &exp_hdr, &empty_q));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_prefix_hash_and_safe_old_tool_output_pruning() {
        let big_tool = "x".repeat(4000);
        let msgs = vec![
            json!({"role": "system", "content": "AGY full system prompt"}),
            json!({"role": "user", "content": "read big file"}),
            json!({"role": "tool", "tool_call_id": "c1", "content": big_tool}),
            json!({"role": "assistant", "content": "done reading"}),
            json!({"role": "user", "content": "turn 2"}),
            json!({"role": "tool", "tool_call_id": "c2", "content": "y".repeat(3500)}),
            json!({"role": "assistant", "content": "turn 2 reply"}),
            json!({"role": "user", "content": "latest question"}),
        ];

        // Prefix hash must stay identical for unchanged prefix (and across volatile
        // <ADDITIONAL_METADATA> timestamps) and change if any message is edited.
        let h1 = compute_messages_prefix_hash(&msgs[..4]);
        let h2 = compute_messages_prefix_hash(&msgs[..4]);
        assert_eq!(h1, h2);
        let mut with_clock_a = msgs[..4].to_vec();
        let mut with_clock_b = msgs[..4].to_vec();
        with_clock_a[1] = json!({"role": "user", "content": "check repo\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-12-26T04:00:00+07:00.\n</ADDITIONAL_METADATA>"});
        with_clock_b[1] = json!({"role": "user", "content": "check repo\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-12-26T05:15:30+07:00.\n</ADDITIONAL_METADATA>"});
        assert_eq!(
            compute_messages_prefix_hash(&with_clock_a),
            compute_messages_prefix_hash(&with_clock_b),
            "volatile <ADDITIONAL_METADATA> timestamps must not invalidate hybrid delta cursors"
        );
        let mut edited = msgs[..4].to_vec();
        edited[1] = json!({"role": "user", "content": "edited prompt"});
        assert_ne!(h1, compute_messages_prefix_hash(&edited));

        // Balanced pruning: preserves recent 6 messages intact and trims >6k old tool outputs to ~4.5k
        let huge_old = "x".repeat(20_000);
        let large_msgs = vec![
            json!({"role": "system", "content": "AGY full system prompt"}),
            json!({"role": "user", "content": "turn 1"}),
            json!({"role": "tool", "tool_call_id": "c1", "content": huge_old}),
            json!({"role": "assistant", "content": "a1"}),
            json!({"role": "user", "content": "turn 2"}),
            json!({"role": "assistant", "content": "a2"}),
            json!({"role": "user", "content": "turn 3"}),
            json!({"role": "assistant", "content": "a3"}),
            json!({"role": "user", "content": "turn 4"}),
            json!({"role": "tool", "tool_call_id": "c2", "content": "y".repeat(3500)}),
            json!({"role": "user", "content": "latest question"}),
        ];
        let pruned = prune_old_tool_outputs(&large_msgs);
        assert_eq!(pruned[0]["content"], "AGY full system prompt");
        let old_tool = pruned[2]["content"].as_str().unwrap();
        assert!(old_tool.contains("omitted"));
        assert!(old_tool.len() > 4500 && old_tool.len() < 5200);
        let recent_tool = pruned[9]["content"].as_str().unwrap();
        assert_eq!(recent_tool.len(), 3500, "recent tool outputs must stay 100% intact");

        // Delta tool reminder must wrap JSON in ```json fence and include all >24 tools
        let many_tools: Vec<ToolDef> = (0..30)
            .map(|i| ToolDef {
                name: format!("tool_{i}"),
                description: String::new(),
                parameters: json!({}),
            })
            .collect();
        let rem = format_delta_tool_reminder(Some(&many_tools), "deadbeef");
        assert!(rem.contains("```json"));
        assert!(rem.contains("<omni_call_deadbeef>"));
        assert!(rem.contains("tool_29"), "all tools beyond #24 must remain listed");
        assert!(might_start_tool_refusal("Maaf, sebagai model bahasa"));
        assert!(!might_start_tool_refusal("Maaf, ada typo di `src/main.rs`"));
        assert!(!might_start_tool_refusal("Checking Cargo.toml now."));
    }

    #[test]
    fn test_streaming_empty_output_recovery_thought_only_and_dangling_tag() {
        // Simulates the exact streaming emission counters & recovery trigger in `chat_completions`
        // for (1) a Thought-only stream and (2) a stream truncated inside `<omni_call_...>`.
        fn run_stream_pass(
            events: Vec<StreamEvent>,
            nonce: &str,
            tools_present: bool,
        ) -> (usize, usize, Option<&'static str>, String) {
            let mut parser = NonceStreamingToolParser::new(nonce);
            let mut emitted_visible_content: usize = 0;
            let mut tc_index: usize = 0;
            let mut emitted_text = String::new();

            for ev in events {
                match ev {
                    StreamEvent::Thought(_th) => {
                        // Thought MUST NOT increment emitted_visible_content
                    }
                    StreamEvent::Delta(d) => {
                        let (prose, calls) = if tools_present {
                            parser.push(&d)
                        } else {
                            (
                                strip_echoed_transcript_blocks(&strip_builtin_code_exec_tail(&d)),
                                Vec::new(),
                            )
                        };
                        emitted_visible_content +=
                            prose.chars().filter(|c| !c.is_whitespace()).count();
                        emitted_text.push_str(&prose);
                        tc_index += calls.len();
                    }
                    StreamEvent::Done => break,
                    _ => {}
                }
            }
            let (tail_prose, tail_calls, drift) = parser.finish_with_diagnostics();
            emitted_visible_content += tail_prose.chars().filter(|c| !c.is_whitespace()).count();
            emitted_text.push_str(&tail_prose);
            tc_index += tail_calls.len();
            let trigger_reason = if emitted_visible_content == 0 && tc_index == 0 {
                Some(drift.unwrap_or(if tools_present {
                    "empty_tool_turn"
                } else {
                    "empty_output"
                }))
            } else {
                None
            };
            (emitted_visible_content, tc_index, trigger_reason, emitted_text)
        }

        // Case 1: Thought-only stream (no prose, no tool calls) -> triggers `empty_tool_turn` recovery
        let (vis1, tc1, reason1, _) = run_stream_pass(
            vec![
                StreamEvent::Thought("Checking gateway.rs lines...".to_owned()),
                StreamEvent::Done,
            ],
            "a1b2c3d4",
            true,
        );
        assert_eq!(vis1, 0);
        assert_eq!(tc1, 0);
        assert_eq!(reason1, Some("empty_tool_turn"));
        let retry_prompt1 = build_drift_recovery_prompt("orig", reason1.unwrap(), Some("a1b2c3d4"));
        assert!(retry_prompt1.contains("empty_tool_turn"));
        assert!(retry_prompt1.contains("<omni_call_a1b2c3d4>"));

        // Case 2: Dangling truncated `<omni_call_...>` with broken JSON -> triggers `malformed_tool_json` recovery
        let (vis2, tc2, reason2, txt2) = run_stream_pass(
            vec![
                StreamEvent::Thought("Applying edit...".to_owned()),
                StreamEvent::Delta(
                    "<omni_call_deadbeef>{\"name\":\"edit_file\",\"arguments\":{\"path\":\"a.rs\""
                        .to_owned(),
                ),
                StreamEvent::Done,
            ],
            "deadbeef",
            true,
        );
        assert_eq!(vis2, 0);
        assert_eq!(tc2, 0);
        assert!(txt2.is_empty());
        assert_eq!(reason2, Some("malformed_tool_json"));

        // Recovery pass succeeds with a valid tool call -> non-empty output, no second recovery
        let (vis_rec, tc_rec, reason_rec, _) = run_stream_pass(
            vec![
                StreamEvent::Delta(
                    "<omni_call_deadbeef>{\"name\":\"edit_file\",\"arguments\":{\"path\":\"a.rs\"}}</omni_call_deadbeef>"
                        .to_owned(),
                ),
                StreamEvent::Done,
            ],
            "deadbeef",
            true,
        );
        assert_eq!(vis_rec, 0);
        assert_eq!(tc_rec, 1);
        assert_eq!(reason_rec, None);
    }

    #[tokio::test]
    async fn test_nano_banana_models_formatters_and_http_routes() {
        // 1. Model list helper + image formatters + multipart parser
        let mut models = Vec::new();
        append_nano_banana_models(&mut models);
        append_nano_banana_models(&mut models); // idempotent
        assert_eq!(models.len(), 2);
        assert_eq!(models[0]["id"], "nano-banana");
        assert_eq!(models[1]["id"], "nano-banana-pro");

        let img = GeneratedImage {
            url: "https://lh3.googleusercontent.com/gg-dl/sample".to_owned(),
            alt: Some("Neon Cat".to_owned()),
            title: None,
            mime_type: Some("image/png".to_owned()),
            width: Some(1024),
            height: Some(1024),
        };
        let dl = DownloadedImage {
            bytes: b"\x89PNG\r\n\x1a\nfake".to_vec(),
            mime_type: "image/png".to_owned(),
            url: img.url.clone(),
            alt: img.alt.clone(),
            title: None,
        };
        let md = format_generated_image_markdown(&img, Some(&dl));
        assert!(md.starts_with("![Neon Cat](data:image/png;base64,"));
        let gpart = format_generated_image_google_part(&img, Some(&dl));
        assert_eq!(gpart["inlineData"]["mimeType"], "image/png");
        assert_eq!(map_size_to_aspect_ratio(Some("1792x1024"), None).as_deref(), Some("16:9"));
        assert_eq!(map_size_to_aspect_ratio(Some("1024x1024"), None).as_deref(), Some("1:1"));

        let mut mp_body: Vec<u8> = Vec::new();
        mp_body.extend_from_slice(
            b"--bnd123\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nMake it cyberpunk\r\n--bnd123\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\n",
        );
        mp_body.extend_from_slice(b"\x89PNG\r\n\x1a\nDATA\r\n--bnd123--\r\n");
        let mp = parse_multipart_image_edit("multipart/form-data; boundary=bnd123", &mp_body).unwrap();
        assert_eq!(mp.prompt, "Make it cyberpunk");
        assert_eq!(mp.images.len(), 1);

        // 2. Real Axum router check via ephemeral TcpListener
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_gw_nano_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let state = AppState::build(dir.clone(), omni_core::config::OmniConfig::default()).unwrap();
        let tok = state.mcp_token_value();
        let app = gateway_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::new();
        // /v1/models lists nano-banana and nano-banana-pro
        let m_resp = client
            .get(format!("http://{addr}/v1/models"))
            .header("authorization", format!("Bearer {tok}"))
            .send()
            .await
            .unwrap();
        assert_eq!(m_resp.status(), StatusCode::OK);
        let m_json: Value = m_resp.json().await.unwrap();
        let ids: Vec<&str> = m_json["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["id"].as_str())
            .collect();
        assert!(ids.contains(&"nano-banana"));
        assert!(ids.contains(&"nano-banana-pro"));

        // Unauthenticated /v1/images/generations -> 401
        let r_unauth = client
            .post(format!("http://{addr}/v1/images/generations"))
            .json(&json!({"prompt": "a banana"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r_unauth.status(), StatusCode::UNAUTHORIZED);

        // Empty prompt /v1/images/generations -> 400
        let r_empty = client
            .post(format!("http://{addr}/v1/images/generations"))
            .header("authorization", format!("Bearer {tok}"))
            .json(&json!({"prompt": "   "}))
            .send()
            .await
            .unwrap();
        assert_eq!(r_empty.status(), StatusCode::BAD_REQUEST);

        // Missing reference image on /v1/images/edits -> 400
        let r_noimg = client
            .post(format!("http://{addr}/v1/images/edits"))
            .header("authorization", format!("Bearer {tok}"))
            .json(&json!({"prompt": "add sunglasses"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r_noimg.status(), StatusCode::BAD_REQUEST);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
