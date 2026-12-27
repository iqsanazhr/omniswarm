use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use regex::Regex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::cookies::{AccountSession, sanitize_gemini_cookie_str};
use crate::header_525001261::BardAppMetadata;
use crate::models::ResolvedModel;
use crate::protocol::{ConversationCursor, GeminiError};

pub const DEFAULT_CHAT_SUB_SIG: &str = "2/WlDwdNFhy/DgMRKj1eT1RjHBBNKQqOyl7NHSLhXlbuU=";
const XSRF_CACHE_TTL: Duration = Duration::from_secs(600);

fn xsrf_cache() -> &'static Mutex<HashMap<String, (String, Instant)>> {
    static CACHE: OnceLock<Mutex<HashMap<String, (String, Instant)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn xsrf_cache_key(prefix: &str, account_id: &str) -> String {
    format!("{account_id}|{prefix}")
}

fn get_cached_xsrf(key: &str) -> Option<String> {
    let g = xsrf_cache().lock().ok()?;
    let (tok, ts) = g.get(key)?;
    if ts.elapsed() < XSRF_CACHE_TTL {
        Some(tok.clone())
    } else {
        None
    }
}

fn set_cached_xsrf(key: String, tok: String) {
    if let Ok(mut g) = xsrf_cache().lock() {
        if g.len() >= 128 {
            g.retain(|_, (_, ts)| ts.elapsed() < XSRF_CACHE_TTL);
        }
        g.insert(key, (tok, Instant::now()));
    }
}

fn invalidate_cached_xsrf(key: &str) {
    if let Ok(mut g) = xsrf_cache().lock() {
        g.remove(key);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedTelemetry {
    pub requested_model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_mode_category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_thinking_level: Option<String>,
    pub transport: String,
    #[serde(default)]
    pub downgraded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_note: Option<String>,
}

pub fn is_canned_gemini_error(text: &str) -> bool {
    let t = text.trim();
    if t.is_empty() || t.len() >= 180 {
        return false;
    }
    let low = t.to_ascii_lowercase();
    let has_error_cue = low.contains("error")
        || low.contains("problem")
        || low.contains("trouble")
        || low.contains("hard time")
        || low.contains("went wrong")
        || low.contains("couldn't")
        || low.contains("cannot fulfill")
        || low.contains("can't fulfill")
        || low.contains("unable to")
        || low.contains("masalah")
        || low.contains("kesalahan")
        || low.contains("kesulitan")
        || low.contains("gangguan");
    let has_deflection_tail = low.ends_with("something else?")
        || low.ends_with("something else for you?")
        || low.contains("something else i can")
        || low.contains("try something else")
        || low.contains("help with something else")
        || low.contains("help you with something else")
        || low.contains("do something else")
        || low.ends_with("hal lain?")
        || low.ends_with("hal lain untukmu?")
        || low.contains("hal lain")
        || low.contains("coba lagi");
    low.contains("i seem to be encountering an error")
        || low.contains("i'm having a hard time fulfilling your request")
        || low.contains("i encountered an error doing what you asked")
        || low.starts_with("something went wrong")
        || low.contains("sepertinya ada masalah")
        || low.starts_with("terjadi kesalahan")
        || low.contains("saya adalah model bahasa, dan saya tidak dirancang untuk itu")
        || low.contains("saya tidak bisa membantu karena saya hanya model bahasa")
        || low.contains("i'm just a language model, so i can't help")
        || low.contains("i am a language model and i'm not designed")
        || (has_error_cue && has_deflection_tail)
}

/// Detects Gemini Web Chat Mode tool/local-access refusals even when the refusal
/// exceeds `is_canned_gemini_error`'s 180-character limit. Only call this when
/// client tools are declared (`tools_present == true`) and 0 tool calls were emitted.
pub fn is_tool_refusal_response(text: &str) -> bool {
    let t = text.trim();
    if t.is_empty() || t.len() > 1400 {
        return false;
    }
    // Never misclassify responses that already contain tool tags or substantial code solutions.
    if t.contains("<omni_call_") || t.contains("```tool_call") || t.contains("```") {
        return false;
    }
    let low = t.to_ascii_lowercase();
    const EXPLICIT_LOCAL_REFUSALS: &[&str] = &[
        "cannot access your local",
        "can't access your local",
        "don't have access to your local",
        "do not have access to your local",
        "don't have access to your files",
        "do not have access to your files",
        "don't have direct access to your",
        "do not have direct access to your",
        "cannot access files on your",
        "can't access files on your",
        "cannot run commands on your",
        "can't run commands on your",
        "cannot execute commands on your",
        "can't execute commands on your",
        "unable to access your local",
        "unable to access files on your",
        "no access to your local",
        "no access to your file",
        "tidak memiliki akses ke file",
        "tidak memiliki akses langsung ke",
        "tidak punya akses ke file",
        "tidak punya akses langsung ke",
        "tidak dapat mengakses file",
        "tidak bisa mengakses file",
        "tidak dapat mengakses sistem file",
        "tidak dapat mengakses komputer",
        "tidak bisa mengakses komputer",
        "tidak dapat menjalankan perintah di komputer",
        "tidak bisa menjalankan perintah di komputer",
        "tidak memiliki akses ke terminal",
        "tidak punya akses ke terminal",
        "tidak memiliki akses terminal",
        "tidak punya akses terminal",
        "tool terminal tidak tersedia",
        "belum terhubung langsung ke vps",
        "belum terhubung ke vps",
        "terminal chatgpt",
        "cannot access your vps",
        "can't access your vps",
        "don't have access to your vps",
        "do not have access to your vps",
        "terminal tool is not available",
        "tidak dapat mengakses direktori",
        "tidak bisa mengakses direktori",
    ];
    if EXPLICIT_LOCAL_REFUSALS.iter().any(|p| low.contains(p)) {
        return true;
    }
    let is_ai_disclaimer = low.contains("as an ai")
        || low.contains("as a language model")
        || low.contains("i am a language model")
        || low.contains("i'm just a language model")
        || low.contains("sebagai model bahasa")
        || low.contains("saya adalah model bahasa")
        || low.contains("saya hanya model bahasa");
    let mentions_local_surface = low.contains("local")
        || low.contains("file")
        || low.contains("folder")
        || low.contains("directory")
        || low.contains("terminal")
        || low.contains("command")
        || low.contains("filesystem")
        || low.contains("komputer")
        || low.contains("direktori")
        || low.contains("perintah")
        || low.contains("sistem lokal");
    let has_inability = low.contains("cannot")
        || low.contains("can't")
        || low.contains("unable to")
        || low.contains("don't have")
        || low.contains("do not have")
        || low.contains("tidak bisa")
        || low.contains("tidak dapat")
        || low.contains("tidak memiliki")
        || low.contains("tidak punya");
    is_ai_disclaimer && mentions_local_surface && has_inability
}

fn strip_xssi(raw: &str) -> &str {
    let t = raw.trim_start();
    t.strip_prefix(")]}'").map(str::trim_start).unwrap_or(t)
}

async fn fetch_js(client: &Client, url: &str) -> Result<String, GeminiError> {
    let resp = client
        .get(url)
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        )
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    if !resp.status().is_success() {
        return Err(GeminiError::Http {
            status: resp.status().as_u16(),
            body: format!("GET {url} failed"),
        });
    }
    resp.text()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))
}

pub async fn discover_chat_sub_signature(client: &Client) -> Result<String, GeminiError> {
    static ISLANDS_RE: OnceLock<Regex> = OnceLock::new();
    static CHAT_RE: OnceLock<Regex> = OnceLock::new();
    static CGM_RE: OnceLock<Regex> = OnceLock::new();
    static TRANS_RE: OnceLock<Regex> = OnceLock::new();
    static SIG_RE: OnceLock<Regex> = OnceLock::new();

    let base = "https://www.gstatic.com/bg3/boq-bard-web/islands/assets/";
    let html = fetch_js(client, "https://gemini.google.com/app").await?;
    let islands_file = ISLANDS_RE
        .get_or_init(|| Regex::new(r"(islands-[A-Za-z0-9_\-]+\.js)").unwrap())
        .captures(&html)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| GeminiError::Transport("islands chunk not found".to_owned()))?;

    let isl_js = fetch_js(client, &format!("{base}{islands_file}")).await?;
    let chat_file = CHAT_RE
        .get_or_init(|| Regex::new(r"(chat-[A-Za-z0-9_\-]+\.js)").unwrap())
        .captures(&isl_js)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| GeminiError::Transport("chat chunk not found".to_owned()))?;

    let chat_js = fetch_js(client, &format!("{base}{chat_file}")).await?;
    let cgm_re = CGM_RE
        .get_or_init(|| Regex::new(r"(chatGenerationManager-[A-Za-z0-9_\-]+\.js)").unwrap());
    let cgm_file = if let Some(m) = cgm_re.captures(&chat_js).and_then(|c| c.get(1)) {
        m.as_str().to_owned()
    } else {
        static CLS_RE: OnceLock<Regex> = OnceLock::new();
        let cls_file = CLS_RE
            .get_or_init(|| Regex::new(r"(ChatLayoutSurface-[A-Za-z0-9_\-]+\.js)").unwrap())
            .captures(&chat_js)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_owned())
            .ok_or_else(|| {
                GeminiError::Transport("ChatLayoutSurface chunk not found".to_owned())
            })?;
        let cls_js = fetch_js(client, &format!("{base}{cls_file}")).await?;
        cgm_re
            .captures(&cls_js)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_owned())
            .ok_or_else(|| {
                GeminiError::Transport("chatGenerationManager chunk not found".to_owned())
            })?
    };

    let cgm_js = fetch_js(client, &format!("{base}{cgm_file}")).await?;
    let trans_file = TRANS_RE
        .get_or_init(|| {
            Regex::new(r"(graphqlSubscriptionChatTransport-[A-Za-z0-9_\-]+\.js)").unwrap()
        })
        .captures(&cgm_js)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| {
            GeminiError::Transport("graphqlSubscriptionChatTransport chunk not found".to_owned())
        })?;

    let trans_js = fetch_js(client, &format!("{base}{trans_file}")).await?;
    SIG_RE
        .get_or_init(|| {
            Regex::new(
                r#"id\s*:\s*["'`]([^"'`]+)["'`][^}]{0,160}name\s*:\s*["'`]graphqlSubscriptionChatTransportSubscription["'`]"#,
            )
            .unwrap()
        })
        .captures(&trans_js)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| {
            GeminiError::Transport("graphqlSubscriptionChatTransportSubscription id not found".to_owned())
        })
}

pub async fn fetch_graphql_xsrf_token(
    client: &Client,
    prefix: &str,
    auth_user: Option<&str>,
    cookie_str: &str,
) -> Result<String, GeminiError> {
    let url = format!("https://gemini.google.com{prefix}/_/BardChatUi/graphql/xsrfToken");
    let clean_cookie = sanitize_gemini_cookie_str(cookie_str);
    let mut req = client
        .get(&url)
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        )
        .header("Accept", "application/json")
        .header("Referer", format!("https://gemini.google.com{prefix}/app"))
        .header("X-Same-Domain", "1");
    if let Some(au) = auth_user.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("X-Goog-AuthUser", au);
    }
    if !clean_cookie.is_empty() {
        req = req.header("Cookie", clean_cookie);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    let status = resp.status().as_u16();
    let body = resp
        .text()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    if !(200..300).contains(&status) {
        return Err(GeminiError::Http {
            status,
            body: format!("graphql/xsrfToken failed ({status})"),
        });
    }
    let clean = strip_xssi(&body).trim();
    if clean.starts_with('"')
        && let Ok(unquoted) = serde_json::from_str::<String>(clean)
    {
        return Ok(unquoted);
    }
    Ok(clean.to_owned())
}

#[derive(Debug, Clone)]
pub struct GraphqlChatParsed {
    pub text: String,
    pub thought: Option<String>,
    pub images: Vec<crate::types::GeneratedImage>,
    pub cursor: Option<ConversationCursor>,
    pub telemetry: ResolvedTelemetry,
}

#[derive(Debug, Clone)]
pub struct GraphqlChatOutput {
    pub text: String,
    pub thought: Option<String>,
    pub images: Vec<crate::types::GeneratedImage>,
    pub cursor: Option<ConversationCursor>,
    pub telemetry: ResolvedTelemetry,
    pub discovered_sig: Option<String>,
}

fn push_unique_thought(out: &mut Vec<String>, candidate: &str) {
    let trimmed = candidate.trim();
    if trimmed.is_empty() {
        return;
    }
    if out.iter().any(|existing| existing == trimmed) {
        return;
    }
    if let Some(last) = out.last_mut()
        && trimmed.starts_with(last.as_str())
    {
        *last = trimmed.to_owned();
        return;
    }
    out.push(trimmed.to_owned());
}

fn extract_thoughts_recursive(val: &Value, out: &mut Vec<String>, depth: usize) {
    if depth > 12 {
        return;
    }
    match val {
        Value::String(s) => push_unique_thought(out, s),
        Value::Array(arr) => {
            for item in arr {
                extract_thoughts_recursive(item, out, depth + 1);
            }
        }
        Value::Object(map) => {
            let header = [
                "thoughtHeader",
                "thoughtToolHeader",
                "toolThoughtHeader",
                "header",
                "title",
            ]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty());

            let mut matched_leaf = false;
            for bkey in ["thoughtBody", "thoughtSnippet", "thoughtText", "summaryText"] {
                if let Some(bval) = map.get(bkey) {
                    matched_leaf = true;
                    if let Some(s) = bval.as_str() {
                        let body = s.trim();
                        if !body.is_empty() {
                            if let Some(h) = header {
                                push_unique_thought(out, &format!("**{h}**\n{body}"));
                            } else {
                                push_unique_thought(out, body);
                            }
                        }
                    } else {
                        extract_thoughts_recursive(bval, out, depth + 1);
                    }
                }
            }
            if !matched_leaf
                && let Some(h) = header
                && map.keys().any(|k| {
                    k.contains("thought") || k.contains("Thought") || k == "header"
                })
            {
                push_unique_thought(out, &format!("**{h}**"));
            }

            for container_key in [
                "thinkingState",
                "thoughtSteps",
                "thoughtBlocks",
                "thoughts",
                "structuredThought",
                "structuredThoughtSteps",
                "remyModelThoughtSummary",
                "modelThoughtSummary",
                "steps",
                "items",
                "parts",
            ] {
                if let Some(sub) = map.get(container_key) {
                    extract_thoughts_recursive(sub, out, depth + 1);
                }
            }
        }
        _ => {}
    }
}

fn extract_thoughts_from_response_obj(resp: &Value, out: &mut Vec<String>) {
    for key in [
        "thinkingState",
        "thoughtSteps",
        "thoughtBlocks",
        "thoughts",
        "structuredThought",
        "structuredThoughtSteps",
        "remyModelThoughtSummary",
        "modelThoughtSummary",
    ] {
        if let Some(v) = resp.get(key) {
            extract_thoughts_recursive(v, out, 0);
        }
    }
    if let Some(mr0) = resp.pointer("/modelResponses/0") {
        extract_thoughts_recursive(mr0, out, 0);
    }
    if let Some(remy) = resp.get("remyState") {
        extract_thoughts_recursive(remy, out, 0);
    }
}

fn extract_text_from_response_obj(resp: &Value) -> Option<String> {
    if let Some(children) = resp
        .pointer("/selectedParsedResponse/constrainedChildren")
        .and_then(Value::as_array)
    {
        let joined: String = children
            .iter()
            .filter_map(|c| c.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("");
        if !joined.trim().is_empty() {
            return Some(joined);
        }
    }
    if let Some(mr) = resp
        .pointer("/modelResponses/0/textResponse/text")
        .and_then(Value::as_str)
        && !mr.trim().is_empty()
    {
        return Some(mr.to_owned());
    }
    if let Some(md) = resp
        .pointer("/modelResponses/0/markdownResponse")
        .and_then(Value::as_str)
        && !md.trim().is_empty()
    {
        return Some(md.to_owned());
    }
    None
}

fn extract_graphql_images_recursive(
    val: &Value,
    out: &mut Vec<crate::types::GeneratedImage>,
    depth: usize,
) {
    if depth > 24 {
        return;
    }
    match val {
        Value::Array(arr) => {
            for item in arr {
                extract_graphql_images_recursive(item, out, depth + 1);
            }
        }
        Value::Object(map) => {
            let candidate = map
                .get("servingUrl")
                .or_else(|| map.get("rawUrl"))
                .or_else(|| map.get("imageUrl"))
                .or_else(|| map.get("url"))
                .and_then(Value::as_str)
                .map(str::trim);
            if let Some(u) = candidate
                && u.starts_with("https://")
                && u.to_ascii_lowercase().contains("googleusercontent.com/")
                && !u.to_ascii_lowercase().contains("_content/")
                && !out.iter().any(|x| x.url == u)
            {
                let title = map
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let alt = map
                    .get("alt")
                    .or_else(|| map.get("altText"))
                    .or_else(|| map.get("modelDescription"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .or_else(|| title.clone());
                let dim = |v: Option<&Value>| -> Option<u32> {
                    let v = v?;
                    v.as_u64()
                        .map(|n| n as u32)
                        .or_else(|| v.as_f64().filter(|f| *f > 0.0).map(|f| f.round() as u32))
                };
                out.push(crate::types::GeneratedImage {
                    url: u.to_owned(),
                    alt,
                    title,
                    mime_type: None,
                    width: dim(map.get("width").or_else(|| val.pointer("/imageMetadata/width"))),
                    height: dim(map.get("height").or_else(|| val.pointer("/imageMetadata/height"))),
                });
            }
            for v in map.values() {
                extract_graphql_images_recursive(v, out, depth + 1);
            }
        }
        _ => {}
    }
}

pub fn parse_graphql_chat_frames(
    raw: &str,
    requested_model: &str,
    expected_mode_category: &str,
) -> Result<(String, Option<ConversationCursor>, ResolvedTelemetry), GeminiError> {
    let parsed = parse_graphql_chat_frames_detailed(raw, requested_model, expected_mode_category)?;
    Ok((parsed.text, parsed.cursor, parsed.telemetry))
}

pub fn parse_graphql_chat_frames_detailed(
    raw: &str,
    requested_model: &str,
    expected_mode_category: &str,
) -> Result<GraphqlChatParsed, GeminiError> {
    let clean = strip_xssi(raw);
    let root: Value = serde_json::from_str(clean)
        .map_err(|e| GeminiError::Transport(format!("invalid GraphQL chat JSON: {e}")))?;

    let frames: Vec<&Value> = if let Some(arr) = root.as_array() {
        arr.iter().collect()
    } else {
        vec![&root]
    };

    let mut best_text = String::new();
    let mut thoughts: Vec<String> = Vec::new();
    let mut images: Vec<crate::types::GeneratedImage> = Vec::new();
    let mut cid: Option<String> = None;
    let mut rid: Option<String> = None;
    let mut rcid: Option<String> = None;
    let mut resolved_cat: Option<String> = None;
    let mut resolved_think: Option<String> = None;
    let mut last_err: Option<String> = None;

    for frame in frames {
        let Some(gen_obj) = frame.pointer("/data/generate") else {
            continue;
        };
        if let Some(msg) = gen_obj.pointer("/error/message").and_then(Value::as_str)
            && !msg.trim().is_empty()
        {
            last_err = Some(msg.trim().to_owned());
        }
        if let Some(c) = gen_obj
            .get("conversationId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            cid = Some(c.to_owned());
        }
        if let Some(r) = gen_obj
            .get("requestId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            rid = Some(r.to_owned());
        }
        if let Some(resp) = gen_obj.pointer("/turn/response") {
            if let Some(s) = resp
                .get("resolvedModeCategory")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                resolved_cat = Some(s.to_owned());
            }
            if let Some(s) = resp
                .get("thinkingLevel")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                resolved_think = Some(s.to_owned());
            }
            if let Some(s) = resp
                .get("selectedResponseId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                rcid = Some(s.to_owned());
            }
            extract_thoughts_from_response_obj(resp, &mut thoughts);
            extract_graphql_images_recursive(resp, &mut images, 0);
            if let Some(txt) = extract_text_from_response_obj(resp)
                && txt.len() >= best_text.len()
            {
                best_text = txt;
            }
        }
    }

    if best_text.is_empty()
        && images.is_empty()
        && let Some(err_msg) = last_err
    {
        return Err(GeminiError::BardError(err_msg));
    }

    let cursor = match (cid, rid, rcid) {
        (Some(conversation_id), Some(response_id), Some(choice_id)) => Some(ConversationCursor {
            conversation_id,
            response_id,
            choice_id,
        }),
        _ => None,
    };

    let downgraded = resolved_cat
        .as_deref()
        .is_some_and(|c| !expected_mode_category.is_empty() && c != expected_mode_category);

    let telemetry = ResolvedTelemetry {
        requested_model: requested_model.to_owned(),
        resolved_mode_category: resolved_cat,
        resolved_thinking_level: resolved_think,
        transport: "graphql_subscription".to_owned(),
        downgraded,
        fallback_note: None,
    };

    let thought = if thoughts.is_empty() {
        None
    } else {
        Some(thoughts.join("\n\n"))
    };

    Ok(GraphqlChatParsed {
        text: crate::protocol::clean_text(&best_text, true),
        thought,
        images,
        cursor,
        telemetry,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_graphql_chat(
    client: &Client,
    account: &AccountSession,
    prompt: &str,
    model: &ResolvedModel,
    temporary_chats: bool,
    cursor: Option<&ConversationCursor>,
    bl: &str,
    cached_sig: &str,
) -> Result<(String, Option<ConversationCursor>, ResolvedTelemetry, Option<String>), GeminiError> {
    let out = execute_graphql_chat_detailed(
        client,
        account,
        prompt,
        model,
        temporary_chats,
        cursor,
        bl,
        cached_sig,
    )
    .await?;
    Ok((out.text, out.cursor, out.telemetry, out.discovered_sig))
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_graphql_chat_detailed(
    client: &Client,
    account: &AccountSession,
    prompt: &str,
    model: &ResolvedModel,
    temporary_chats: bool,
    cursor: Option<&ConversationCursor>,
    bl: &str,
    cached_sig: &str,
) -> Result<GraphqlChatOutput, GeminiError> {
    let prefix = account
        .auth_user
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|u| format!("/u/{u}"))
        .unwrap_or_default();

    let clean_cookie = sanitize_gemini_cookie_str(&account.cookie_str);
    if clean_cookie.is_empty() {
        return Err(GeminiError::Http {
            status: 401,
            body: "missing authenticated cookie".to_owned(),
        });
    }

    let cache_key = xsrf_cache_key(&prefix, &account.id);
    let mut xsrf = match get_cached_xsrf(&cache_key) {
        Some(cached) => cached,
        None => {
            let fresh = fetch_graphql_xsrf_token(
                client,
                &prefix,
                account.auth_user.as_deref(),
                &clean_cookie,
            )
            .await?;
            set_cached_xsrf(cache_key.clone(), fresh.clone());
            fresh
        }
    };

    let effective_temp = temporary_chats;

    let meta = BardAppMetadata {
        mode_id: model.bard_mode_id.clone(),
        mode_category: Some(model.mode_id),
        thinking_level: Some(model.think_mode),
        is_temporary_chat: effective_temp,
        gemini_bl: Some(bl.to_owned()),
        mode_variant_id: model.mode_variant_id.clone(),
        routing_variant_id: model.routing_variant_id.clone(),
        locale: None,
    };
    let bin_hdr = meta.encode_525001261_bin();

    let mut req_obj = json!({
        "query": {
            "text": prompt,
            "isZeroStatePrompt": false,
        },
        "requestedModeCategory": model.mode_category_name,
        "requestedThinkingLevel": model.thinking_level_name,
        "isTemporaryChat": effective_temp,
        "enableTokenStreaming": true,
        "interfaceLocale": {"languageCode": "en"},
    });
    if let Some(ref mid) = model.bard_mode_id
        && !mid.is_empty()
    {
        req_obj["requestedModeId"] = json!(mid);
    }
    if model.task_mode {
        req_obj["isAgentChat"] = json!(true);
        req_obj["userSelectedFeatureMode"] = json!("FEATURE_MODE_REMY");
    }
    if let Some(c) = cursor {
        req_obj["identifiers"] = json!({
            "conversationId": c.conversation_id,
            "parentRequestId": c.response_id,
            "parentResponseId": c.choice_id,
        });
    }

    let mut sig = if cached_sig.trim().is_empty() {
        DEFAULT_CHAT_SUB_SIG.to_owned()
    } else {
        cached_sig.trim().to_owned()
    };
    let mut discovered_new_sig: Option<String> = None;

    for attempt in 0..2 {
        let sub_url = format!(
            "https://gemini.google.com{prefix}/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeSubscription"
        );
        let payload = json!({
            "querySignature": sig,
            "variables": { "input": { "request": req_obj } }
        });

        let mut req_builder = client
            .post(&sub_url)
            .header(
                "User-Agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            )
            .header("Accept", "application/json")
            .header("Content-Type", "application/json")
            .header("X-Framework-XSRF-Token", &xsrf)
            .header("Cookie", &clean_cookie)
            .header("Origin", "https://gemini.google.com")
            .header("Referer", format!("https://gemini.google.com{prefix}/app"))
            .header("X-Same-Domain", "1")
            .header("x-goog-ext-525001261-bin", &bin_hdr);
        if let Some(au) = account
            .auth_user
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req_builder = req_builder.header("X-Goog-AuthUser", au);
        }
        if let Some(auth_hdr) = crate::cookies::make_google_auth_header(
            account.sapisid.as_deref(),
            account.sapisid_1p.as_deref(),
            account.sapisid_3p.as_deref(),
            crate::cookies::unix_now_secs(),
        ) {
            req_builder = req_builder.header("Authorization", auth_hdr);
        }
        let resp = req_builder
            .json(&payload)
            .send()
            .await
            .map_err(|e| GeminiError::Transport(e.to_string()))?;

        let status = resp.status().as_u16();
        let body = resp
            .text()
            .await
            .map_err(|e| GeminiError::Transport(e.to_string()))?;

        if (status == 401 || status == 403) && attempt == 0 {
            invalidate_cached_xsrf(&cache_key);
            if let Ok(fresh) = fetch_graphql_xsrf_token(
                client,
                &prefix,
                account.auth_user.as_deref(),
                &clean_cookie,
            )
            .await
            {
                xsrf = fresh.clone();
                set_cached_xsrf(cache_key.clone(), fresh);
                continue;
            }
        }
        if (status == 400 || status == 404)
            && attempt == 0
            && let Ok(new_sig) = discover_chat_sub_signature(client).await
        {
            sig = new_sig.clone();
            discovered_new_sig = Some(new_sig);
            continue;
        }
        if !(200..300).contains(&status) {
            return Err(GeminiError::Http {
                status,
                body: body.chars().take(200).collect(),
            });
        }

        let parsed =
            parse_graphql_chat_frames_detailed(&body, &model.name, &model.mode_category_name)?;
        return Ok(GraphqlChatOutput {
            text: parsed.text,
            thought: parsed.thought,
            images: parsed.images,
            cursor: parsed.cursor,
            telemetry: parsed.telemetry,
            discovered_sig: discovered_new_sig,
        });
    }

    Err(GeminiError::Transport(
        "executeSubscription exhausted retries".to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_canned_gemini_error() {
        assert!(is_canned_gemini_error(
            "I seem to be encountering an error. Can I try something else for you?"
        ));
        assert!(is_canned_gemini_error(
            "I'm having a hard time fulfilling your request. Can I help you with something else?"
        ));
        assert!(is_canned_gemini_error(
            "Sorry, I ran into a problem. Can I help you with something else?"
        ));
        assert!(is_canned_gemini_error(
            "There was an error processing that. Would you like to try something else?"
        ));
        assert!(is_canned_gemini_error(
            "Sepertinya ada masalah. Bisakah aku melakukan hal lain untukmu?"
        ));
        assert!(is_canned_gemini_error(
            "Maaf, terjadi gangguan. Bisakah saya membantu dengan hal lain?"
        ));
        // Normal helpful replies ending with "something else?" must NOT be flagged
        assert!(!is_canned_gemini_error(
            "Done! Your file is saved. Can I help you with something else?"
        ));
        assert!(!is_canned_gemini_error("391"));
    }

    #[test]
    fn test_parse_graphql_chat_frames() {
        let raw = r#")]}'
[{
  "data": {
    "generate": {
      "phase": "COMPLETED",
      "conversationId": "c_123",
      "requestId": "r_456",
      "turn": {
        "response": {
          "selectedResponseId": "rc_789",
          "resolvedModeCategory": "MODE_CATEGORY_FAST",
          "thinkingLevel": "THINKING_LEVEL_MEDIUM",
          "selectedParsedResponse": {
            "constrainedChildren": [{"text": "391"}]
          }
        }
      }
    }
  }
}]"#;
        let (txt, cursor, tel) =
            parse_graphql_chat_frames(raw, "gemini-4-hydrogen", "MODE_CATEGORY_FAST").unwrap();
        assert!(!tel.downgraded);
        assert_eq!(txt, "391");
        assert_eq!(cursor.unwrap().conversation_id, "c_123");
        assert_eq!(
            tel.resolved_mode_category.as_deref(),
            Some("MODE_CATEGORY_FAST")
        );
        assert_eq!(
            tel.resolved_thinking_level.as_deref(),
            Some("THINKING_LEVEL_MEDIUM")
        );
    }

    #[test]
    fn test_parse_graphql_chat_frames_extracts_thoughts_deduped() {
        let raw = r#")]}'
[{
  "data": {
    "generate": {
      "phase": "IN_PROGRESS",
      "conversationId": "c_t1",
      "requestId": "r_t1",
      "turn": {
        "response": {
          "selectedResponseId": "rc_t1",
          "thinkingState": {
            "thoughtBlocks": [
              {"thoughtHeader": "Analyze", "thoughtBody": "Check constraints."}
            ]
          },
          "selectedParsedResponse": {
            "constrainedChildren": [{"text": "Draft"}]
          }
        }
      }
    }
  }
},
{
  "data": {
    "generate": {
      "phase": "COMPLETED",
      "conversationId": "c_t1",
      "requestId": "r_t1",
      "turn": {
        "response": {
          "selectedResponseId": "rc_t1",
          "resolvedModeCategory": "MODE_CATEGORY_PRO",
          "thinkingLevel": "THINKING_LEVEL_HIGH",
          "thinkingState": {
            "thoughtBlocks": [
              {"thoughtHeader": "Analyze", "thoughtBody": "Check constraints."}
            ],
            "remyModelThoughtSummary": "Verified final answer."
          },
          "selectedParsedResponse": {
            "constrainedChildren": [{"text": "Final answer: 42"}]
          }
        }
      }
    }
  }
}]"#;
        let parsed =
            parse_graphql_chat_frames_detailed(raw, "gemini-4-neon", "MODE_CATEGORY_PRO").unwrap();
        assert_eq!(parsed.text, "Final answer: 42");
        let th = parsed.thought.expect("expected extracted thought");
        assert!(th.contains("**Analyze**"));
        assert!(th.contains("Check constraints."));
        assert!(th.contains("Verified final answer."));
        assert_eq!(th.matches("Check constraints.").count(), 1);
        let cur = parsed.cursor.unwrap();
        assert_eq!(cur.response_id, "r_t1");
        assert_eq!(cur.choice_id, "rc_t1");
    }

    #[test]
    fn test_is_canned_gemini_error_detects_en_and_id_nudge_refusals() {
        assert!(is_canned_gemini_error(
            "I'm having a hard time fulfilling your request. Can I help you with something else instead?"
        ));
        assert!(is_canned_gemini_error(
            "I encountered an error doing what you asked. Could you try again?"
        ));
        assert!(is_canned_gemini_error(
            "Saya adalah model bahasa, dan saya tidak dirancang untuk itu."
        ));
        assert!(is_canned_gemini_error(
            "Saya tidak bisa membantu karena saya hanya model bahasa."
        ));
        // Normal informative answers mentioning language models must not trigger false positives
        assert!(!is_canned_gemini_error(
            "Model bahasa besar (LLM) seperti Gemini memproses token secara autoregresif untuk membantu pemrograman, analisis data, dan penulisan dokumen teknis secara akurat."
        ));
    }
}
