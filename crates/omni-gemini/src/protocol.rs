use std::sync::OnceLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use url::form_urlencoded;
use uuid::Uuid;

use crate::models::ResolvedModel;
pub use crate::types::GeminiError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationCursor {
    pub conversation_id: String,
    pub response_id: String,
    pub choice_id: String,
}

/// Returns the strict loopback upstream origin if `GEMINI_OMNI_LOOPBACK_UPSTREAM` is set to
/// `http://127.0.0.1:<port>`, otherwise returns `None` (production default: `https://gemini.google.com`).
pub fn loopback_upstream_override() -> Option<String> {
    let raw = std::env::var("GEMINI_OMNI_LOOPBACK_UPSTREAM").ok()?;
    let trimmed = raw.trim().trim_end_matches('/');
    let rest = trimmed.strip_prefix("http://127.0.0.1:")?;
    if !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()) {
        return Some(trimmed.to_owned());
    }
    None
}

pub fn build_stream_generate_url(auth_user: Option<&str>, gemini_bl: &str, reqid: u64) -> String {
    let base = loopback_upstream_override()
        .unwrap_or_else(|| "https://gemini.google.com".to_owned());
    let prefix = match auth_user {
        Some(u) if !u.trim().is_empty() => format!("/u/{}", u.trim()),
        _ => String::new(),
    };
    format!(
        "{base}{prefix}/_/BardChatUi/data/assistant.lamda.BardFrontendService/StreamGenerate?bl={gemini_bl}&hl=en&_reqid={reqid}&rt=c"
    )
}

/// Builds the upstream URL for Gemini Web Task-tab models (`helium-task`, `neon-task`, `*-task`).
/// Supports overriding the endpoint via `GEMINI_OMNI_TASK_ENDPOINT` (e.g. a full URL template
/// containing `{bl}` and `{reqid}` or a `/_/BardChatUi/...` path) once a live Task-tab capture
/// is provided; otherwise cleanly falls back to the active `StreamGenerate` endpoint.
pub fn build_task_generate_url(auth_user: Option<&str>, gemini_bl: &str, reqid: u64) -> String {
    if let Ok(raw) = std::env::var("GEMINI_OMNI_TASK_ENDPOINT") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let expanded = trimmed
                .replace("{bl}", gemini_bl)
                .replace("{reqid}", &reqid.to_string());
            if expanded.starts_with("http://") || expanded.starts_with("https://") {
                return expanded;
            }
            let base = loopback_upstream_override()
                .unwrap_or_else(|| "https://gemini.google.com".to_owned());
            let prefix = match auth_user {
                Some(u) if !u.trim().is_empty() => format!("/u/{}", u.trim()),
                _ => String::new(),
            };
            let path = if expanded.starts_with('/') {
                expanded
            } else {
                format!("/{expanded}")
            };
            return format!("{base}{prefix}{path}");
        }
    }
    build_stream_generate_url(auth_user, gemini_bl, reqid)
}

/// Builds the form-encoded body for Task-tab models (`helium-task`, `neon-task`, `*-task`).
/// Applies any optional integer JSPB field overrides configured via `GEMINI_OMNI_TASK_EXTRA_FIELDS`
/// (JSON object mapping field index string -> integer, e.g. `{"79": 3}`) on top of the model's
/// `extra_fields` without affecting standard Chat-tab requests.
pub fn build_task_generate_body(
    prompt: &str,
    model: &ResolvedModel,
    file_refs: &[String],
    temporary_chats: bool,
    cursor: Option<&ConversationCursor>,
    xsrf_token: Option<&str>,
) -> String {
    if let Ok(raw) = std::env::var("GEMINI_OMNI_TASK_EXTRA_FIELDS")
        && let Ok(map) = serde_json::from_str::<std::collections::BTreeMap<String, i64>>(raw.trim())
        && !map.is_empty()
    {
        let mut patched = model.clone();
        for (k, v) in map {
            if let Ok(idx) = k.parse::<usize>() {
                patched.extra_fields.insert(idx, v);
            }
        }
        return build_stream_generate_body(
            prompt,
            &patched,
            file_refs,
            temporary_chats,
            cursor,
            xsrf_token,
        );
    }
    build_stream_generate_body(
        prompt,
        model,
        file_refs,
        temporary_chats,
        cursor,
        xsrf_token,
    )
}

pub fn build_stream_generate_body(
    prompt: &str,
    model: &ResolvedModel,
    file_refs: &[String],
    temporary_chats: bool,
    cursor: Option<&ConversationCursor>,
    xsrf_token: Option<&str>,
) -> String {
    let mut inner: Vec<serde_json::Value> = vec![serde_json::Value::Null; 102];

    if file_refs.is_empty() {
        inner[0] = serde_json::json!([prompt, 0, null, null, null, null, 0]);
    } else {
        let refs: Vec<serde_json::Value> = file_refs
            .iter()
            .map(|r| serde_json::json!([null, null, r]))
            .collect();
        inner[0] = serde_json::json!([prompt, 0, null, refs, null, null, 0]);
    }

    inner[1] = serde_json::json!(["en"]);
    inner[2] = match cursor {
        Some(c) => serde_json::json!([
            c.conversation_id,
            c.response_id,
            c.choice_id,
            null,
            null,
            null,
            null,
            null,
            null,
            ""
        ]),
        None => serde_json::json!(["", "", "", null, null, null, null, null, null, ""]),
    };
    inner[6] = serde_json::json!([0]);
    inner[7] = serde_json::json!(1);
    inner[10] = serde_json::json!(1);
    inner[11] = serde_json::json!(0);
    inner[17] = serde_json::json!([[model.think_mode]]);
    inner[18] = serde_json::json!(0);
    inner[27] = serde_json::json!(1);
    inner[30] = serde_json::json!([4]);
    if temporary_chats {
        inner[41] = serde_json::json!([1]);
        inner[45] = serde_json::json!(1);
    } else {
        inner[41] = serde_json::json!([2]);
    }
    inner[53] = serde_json::json!(0);
    inner[59] = serde_json::json!(Uuid::new_v4().to_string());
    inner[61] = serde_json::json!([]);
    inner[68] = serde_json::json!(1);
    inner[79] = serde_json::json!(model.mode_id);
    for (&k, &v) in &model.extra_fields {
        if k < inner.len() {
            inner[k] = serde_json::json!(v);
        }
    }

    let inner_str = serde_json::to_string(&inner).expect("serialize inner payload");
    let outer = serde_json::json!([null, inner_str]);
    let outer_str = serde_json::to_string(&outer).expect("serialize outer payload");

    let mut ser = form_urlencoded::Serializer::new(String::new());
    ser.append_pair("f.req", &outer_str);
    if let Some(at) = xsrf_token
        && !at.trim().is_empty()
    {
        ser.append_pair("at", at.trim());
    }
    ser.finish()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Percent-decodes `%XX` sequences into UTF-8 while preserving literal `+`
/// characters and leaving malformed `%` escapes untouched.
fn percent_decode_preserve_plus(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

/// Unwraps Google Search redirect/sanitization wrappers that Gemini Web injects
/// around internal Antigravity custom-protocol links (`sidecar://`, `file://`,
/// `conversation://`), while leaving normal Google Search URLs untouched.
pub fn unwrap_google_search_custom_urls(text: &str) -> String {
    static GOOGLE_CUSTOM_URL_RE: OnceLock<Regex> = OnceLock::new();
    let re = GOOGLE_CUSTOM_URL_RE.get_or_init(|| {
        Regex::new(
            r#"(?i)https?://(?:www\.)?google\.com/search\?q=((?:sidecar|file|conversation)(?::|%3A)(?://|%2F%2F)[^)\s"'`]+)"#,
        )
        .expect("valid google custom url regex")
    });
    re.replace_all(text, |caps: &regex::Captures| {
        percent_decode_preserve_plus(&caps[1])
    })
    .into_owned()
}

/// Holds back the trailing prefix of any in-progress Gemini Web internal XML/cite tag
/// (`<ElicitationsGroup ...>`, `<Elicitation .../>`, `<FollowUp .../>`, `<Steps>`, `<Step ...>`,
/// `[cite: ...]`) during streaming so half-written tags never leak into emitted SSE deltas.
fn internal_tag_safe_prefix_len(text: &str) -> usize {
    const INTERNAL_TAG_PREFIXES: &[&str] = &[
        "<elicitationsgroup",
        "</elicitationsgroup",
        "<elicitation",
        "</elicitation",
        "<followup",
        "</followup",
        "<steps",
        "</steps",
        "<step",
        "</step",
    ];

    let lower = text.to_ascii_lowercase();
    let mut safe_end = text.len();

    // 1. Hold back an entire unclosed `<ElicitationsGroup ...` block until `</ElicitationsGroup>` arrives.
    if let Some(open_pos) = lower.rfind("<elicitationsgroup") {
        let after_open = &lower[open_pos..];
        let is_word_boundary = after_open
            .as_bytes()
            .get("<elicitationsgroup".len())
            .is_none_or(|b| !b.is_ascii_alphanumeric());
        if is_word_boundary && !after_open.contains("</elicitationsgroup>") {
            safe_end = safe_end.min(open_pos);
        }
    }

    // 2. Hold back an unclosed `<...` internal tag or partial prefix (e.g. `<Elic`, `<FollowU`) at the tail.
    let scan_slice = &lower[..safe_end];
    if let Some(last_lt) = scan_slice.rfind('<') {
        let tail = &scan_slice[last_lt..];
        if !tail.contains('>') {
            let matches_internal = INTERNAL_TAG_PREFIXES.iter().any(|prefix| {
                if prefix.starts_with(tail) {
                    true
                } else if tail.starts_with(prefix) {
                    tail.as_bytes()
                        .get(prefix.len())
                        .is_none_or(|b| !b.is_ascii_alphanumeric())
                } else {
                    false
                }
            });
            if matches_internal {
                safe_end = safe_end.min(last_lt);
            }
        }
    }

    // 3. Hold back an unclosed `[cite: ...` suffix at the tail.
    let cite_slice = &lower[..safe_end];
    if let Some(last_lb) = cite_slice.rfind('[') {
        let tail = &cite_slice[last_lb..];
        if !tail.contains(']')
            && ("[cite:".starts_with(tail) || tail.starts_with("[cite:"))
        {
            safe_end = safe_end.min(last_lb);
        }
    }

    safe_end
}

/// Returns the safe UTF-8 byte boundary prefix length of `text` that can be
/// emitted during streaming without splitting an in-progress Google Search
/// wrapper around a `sidecar://`, `file://`, or `conversation://` URL, or an
/// in-progress Gemini Web internal tag (`<ElicitationsGroup>`, `<FollowUp>`, `[cite: ...]`).
pub fn safe_stream_prefix_len(text: &str) -> usize {
    let tag_limit = internal_tag_safe_prefix_len(text);
    let text = &text[..tag_limit];

    const GOOGLE_SEARCH_PREFIXES: &[&str] = &[
        "https://www.google.com/search?q=",
        "http://www.google.com/search?q=",
        "https://google.com/search?q=",
        "http://google.com/search?q=",
    ];
    const CUSTOM_SCHEME_PREFIXES: &[&str] = &[
        "sidecar://",
        "sidecar%3a%2f%2f",
        "sidecar%3a//",
        "sidecar:%2f%2f",
        "file://",
        "file%3a%2f%2f",
        "file%3a//",
        "file:%2f%2f",
        "conversation://",
        "conversation%3a%2f%2f",
        "conversation%3a//",
        "conversation:%2f%2f",
    ];
    const MAX_PREFIX_LEN: usize = 32; // "https://www.google.com/search?q=".len()

    let tail_start = text
        .char_indices()
        .rev()
        .find(|&(_, ch)| matches!(ch, ')' | '"' | '\'' | '`') || ch.is_whitespace())
        .map(|(idx, ch)| idx + ch.len_utf8())
        .unwrap_or(0);

    let tail = &text[tail_start..];
    if tail.is_empty() {
        return text.len();
    }

    // ASCII lowercasing preserves exact UTF-8 byte indices and char boundaries.
    let tail_lower = tail.to_ascii_lowercase();

    // 1. Check if `tail` already contains a complete Google Search prefix.
    let mut rightmost_match: Option<(usize, usize)> = None;
    for prefix in GOOGLE_SEARCH_PREFIXES {
        if let Some(pos) = tail_lower.rfind(prefix)
            && (pos == 0 || !tail_lower.as_bytes()[pos - 1].is_ascii_alphanumeric())
            && rightmost_match.is_none_or(|(best_pos, _)| pos > best_pos)
        {
            rightmost_match = Some((pos, prefix.len()));
        }
    }

    if let Some((pos, prefix_len)) = rightmost_match {
        let after_q = &tail_lower[pos + prefix_len..];
        if CUSTOM_SCHEME_PREFIXES
            .iter()
            .any(|p| p.starts_with(after_q) || after_q.starts_with(p))
        {
            return tail_start + pos;
        }
        return text.len();
    }

    // 2. Otherwise check if `tail` ends with a partial prefix of a Google Search URL.
    let scan_from = tail.len().saturating_sub(MAX_PREFIX_LEN);
    for (idx, _) in tail.char_indices() {
        if idx < scan_from {
            continue;
        }
        if idx > 0 && tail.as_bytes()[idx - 1].is_ascii_alphanumeric() {
            continue;
        }
        let sub = &tail_lower[idx..];
        if !sub.is_empty() && GOOGLE_SEARCH_PREFIXES.iter().any(|p| p.starts_with(sub)) {
            return tail_start + idx;
        }
    }

    text.len()
}

pub fn clean_text(text: &str, strip: bool) -> String {
    static CODE_REF_RE: OnceLock<Regex> = OnceLock::new();
    static CARD_RE: OnceLock<Regex> = OnceLock::new();
    static ELICIT_GROUP_RE: OnceLock<Regex> = OnceLock::new();
    static ELICIT_UNCLOSED_RE: OnceLock<Regex> = OnceLock::new();
    static ELICIT_TAG_RE: OnceLock<Regex> = OnceLock::new();
    static ELICIT_PARTIAL_TAIL_RE: OnceLock<Regex> = OnceLock::new();
    static STEP_OPEN_RE: OnceLock<Regex> = OnceLock::new();
    static STEPS_WRAP_RE: OnceLock<Regex> = OnceLock::new();
    static CITE_RE: OnceLock<Regex> = OnceLock::new();
    static FOLLOWUP_RE: OnceLock<Regex> = OnceLock::new();
    static MULTI_NL_RE: OnceLock<Regex> = OnceLock::new();

    let code_re = CODE_REF_RE.get_or_init(|| {
        Regex::new(r"(?s)```(?:python|javascript|text)\?code_(?:reference|stdout)&code_event_index=\d+\n.*?```\n?")
            .expect("valid code_ref regex")
    });
    let card_re = CARD_RE.get_or_init(|| {
        Regex::new(r"https?://googleusercontent\.com/(?:action_card|card|image_generation|youtube|map|[a-z0-9_]+)_content/[a-zA-Z0-9_-]+\n?")
            .expect("valid card_content regex")
    });
    let elicit_group_re = ELICIT_GROUP_RE.get_or_init(|| {
        Regex::new(r"(?is)<ElicitationsGroup\b[^>]*>.*?</ElicitationsGroup>\s*")
            .expect("valid elicitations group regex")
    });
    let elicit_unclosed_re = ELICIT_UNCLOSED_RE.get_or_init(|| {
        Regex::new(r"(?is)<ElicitationsGroup\b.*$")
            .expect("valid unclosed elicitations group regex")
    });
    let elicit_tag_re = ELICIT_TAG_RE.get_or_init(|| {
        Regex::new(r"(?i)</?Elicitations?(?:Group)?\b[^>]*/?>")
            .expect("valid elicitation tag regex")
    });
    let elicit_partial_tail_re = ELICIT_PARTIAL_TAIL_RE.get_or_init(|| {
        Regex::new(r"(?is)<(?:Elicitations?(?:Group)?|FollowUp)\b[^>]*$")
            .expect("valid partial elicitation/followup tail regex")
    });
    let step_open_re = STEP_OPEN_RE.get_or_init(|| {
        Regex::new(r#"(?i)<Step\b[^>]*\btitle="([^"]+)"[^>]*>"#)
            .expect("valid step open regex")
    });
    let steps_wrap_re = STEPS_WRAP_RE.get_or_init(|| {
        Regex::new(r"(?i)</?(?:Steps|Step)\b[^>]*>")
            .expect("valid steps wrapper regex")
    });
    let cite_re = CITE_RE.get_or_init(|| {
        Regex::new(r"\s*\[cite:\s*[\d.,\s]+\]")
            .expect("valid cite regex")
    });
    let followup_re = FOLLOWUP_RE.get_or_init(|| {
        Regex::new(r"(?is)\s*<FollowUp\b[^>]*/?>")
            .expect("valid followup regex")
    });
    let multi_nl_re = MULTI_NL_RE.get_or_init(|| {
        Regex::new(r"\n{3,}")
            .expect("valid multi newline regex")
    });

    let step1 = code_re.replace_all(text, "");
    let step2 = card_re.replace_all(&step1, "");
    let step3 = elicit_group_re.replace_all(&step2, "");
    let step3b = elicit_unclosed_re.replace_all(&step3, "");
    let step4 = elicit_tag_re.replace_all(&step3b, "");
    let step4b = elicit_partial_tail_re.replace_all(&step4, "");
    let step5 = step_open_re.replace_all(&step4b, "\n#### $1\n");
    let step6 = steps_wrap_re.replace_all(&step5, "");
    let step7 = cite_re.replace_all(&step6, "");
    let step7b = followup_re.replace_all(&step7, "");
    let step7c = unwrap_google_search_custom_urls(&step7b);
    if strip {
        let step8 = multi_nl_re.replace_all(&step7c, "\n\n");
        step8.trim().to_owned()
    } else {
        step7c
    }
}

fn bard_error_code(raw: &str) -> Option<String> {
    static BARD_ERR_RE: OnceLock<Regex> = OnceLock::new();
    let re = BARD_ERR_RE.get_or_init(|| Regex::new(r"BardErrorInfo\s*\[(\d+)\]").unwrap());
    re.captures(raw)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
}

#[derive(Debug, Default)]
pub struct WrbLineResult {
    pub texts: Vec<String>,
    pub thoughts: Vec<String>,
    pub images: Vec<crate::types::GeneratedImage>,
    pub cursor: Option<ConversationCursor>,
    pub resolved_mode_category: Option<i64>,
    pub resolved_thinking_level: Option<i64>,
    pub model_attribution: Option<String>,
    pub is_final: bool,
}

fn extract_wrb_generated_images(
    val: &serde_json::Value,
    out: &mut Vec<crate::types::GeneratedImage>,
    depth: usize,
) {
    if depth > 10 {
        return;
    }
    match val {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            let lower = trimmed.to_ascii_lowercase();
            if trimmed.starts_with("https://")
                && lower.contains("lh3.googleusercontent.com/")
                && !out.iter().any(|x| x.url == trimmed)
            {
                out.push(crate::types::GeneratedImage {
                    url: trimmed.to_owned(),
                    alt: None,
                    title: None,
                    mime_type: None,
                    width: None,
                    height: None,
                });
            }
        }
        serde_json::Value::Array(arr) => {
            // Standard Gemini StreamGenerate generated-image tuple: `[ [url, ...], [alt], ... ]`
            if let Some(first_url) = arr
                .first()
                .and_then(|v| v.as_array())
                .and_then(|a| a.first())
                .and_then(|v| v.as_str())
                .map(str::trim)
                && first_url.starts_with("https://")
                && first_url
                    .to_ascii_lowercase()
                    .contains("lh3.googleusercontent.com/")
            {
                if !out.iter().any(|x| x.url == first_url) {
                    let alt = arr
                        .get(1)
                        .and_then(|v| v.as_array())
                        .and_then(|a| a.first())
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    out.push(crate::types::GeneratedImage {
                        url: first_url.to_owned(),
                        alt: alt.clone(),
                        title: alt,
                        mime_type: None,
                        width: None,
                        height: None,
                    });
                }
                return;
            }
            for item in arr {
                extract_wrb_generated_images(item, out, depth + 1);
            }
        }
        serde_json::Value::Object(map) => {
            for v in map.values() {
                extract_wrb_generated_images(v, out, depth + 1);
            }
        }
        _ => {}
    }
}

fn extract_wrb_part_thoughts(p_arr: &[serde_json::Value], out: &mut Vec<String>) {
    let Some(slot37) = p_arr.get(37).and_then(|v| v.as_array()) else {
        return;
    };
    // slot37[0]: raw CoT thought string or array of thought strings (used by Neon/Thinking models)
    if let Some(first) = slot37.first() {
        if let Some(s) = first.as_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.to_owned());
            }
        } else if let Some(arr) = first.as_array() {
            for item in arr {
                if let Some(s) = item.as_str() {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        out.push(trimmed.to_owned());
                    }
                }
            }
        }
    }
    // slot37[1]: structured thought steps [[[], header, summary, ...], ...]
    if let Some(steps) = slot37.get(1).and_then(|v| v.as_array()) {
        for step in steps {
            if let Some(s_arr) = step.as_array() {
                let header = s_arr
                    .get(1)
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let body = s_arr
                    .get(2)
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                match (header, body) {
                    (Some(h), Some(b)) if h != b => out.push(format!("**{h}**: {b}")),
                    (Some(h), _) => out.push(format!("**{h}**")),
                    (None, Some(b)) => out.push(b.to_owned()),
                    (None, None) => {}
                }
            }
        }
    }
}

pub fn parse_wrb_line(line: &str) -> WrbLineResult {
    let mut out = WrbLineResult::default();
    if !line.contains("\"wrb.fr\"") {
        return out;
    }
    let Ok(arr) = serde_json::from_str::<serde_json::Value>(line.trim()) else {
        return out;
    };
    let Some(inner_str) = arr.get(0).and_then(|v| v.get(2)).and_then(|v| v.as_str()) else {
        return out;
    };
    let Ok(inner) = serde_json::from_str::<serde_json::Value>(inner_str) else {
        return out;
    };
    let Some(inner_arr) = inner.as_array() else {
        return out;
    };

    let cid = inner_arr
        .get(1)
        .and_then(|v| v.get(0))
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    let rid = inner_arr
        .get(1)
        .and_then(|v| v.get(1))
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    let mut rcid: Option<String> = None;
    let mut part_finished = false;

    if let Some(parts) = inner_arr.get(4).and_then(|v| v.as_array()) {
        for part in parts {
            if let Some(p_arr) = part.as_array() {
                if rcid.is_none() {
                    rcid = p_arr.first().and_then(|v| v.as_str()).map(str::to_owned);
                }
                if let Some(texts) = p_arr.get(1).and_then(|v| v.as_array()) {
                    for t in texts {
                        if let Some(s) = t.as_str()
                            && !s.is_empty()
                        {
                            out.texts.push(s.to_owned());
                        }
                    }
                }
                // p_arr[8] == [2] signals completed candidate generation (vs [1] while streaming)
                if p_arr
                    .get(8)
                    .and_then(|v| v.get(0))
                    .and_then(|v| v.as_i64())
                    == Some(2)
                {
                    part_finished = true;
                }
                extract_wrb_part_thoughts(p_arr, &mut out.thoughts);
                if let Some(slot12) = p_arr.get(12) {
                    extract_wrb_generated_images(slot12, &mut out.images, 0);
                }
            }
        }
    }

    // inner_arr[14] == true signals the generation turn is finalized (subsequent chunks are
    // only background title / follow-up elicitation metadata that add 1.5-4s of dead wait).
    let turn_finished = inner_arr.get(14).and_then(|v| v.as_bool()) == Some(true);
    out.is_final = turn_finished && (part_finished || !out.texts.is_empty() || !out.images.is_empty());
    out.model_attribution = inner_arr
        .get(42)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    out.resolved_mode_category = inner_arr.get(58).and_then(|v| v.as_i64());
    out.resolved_thinking_level = inner_arr.get(59).and_then(|v| v.as_i64());

    if let (Some(conversation_id), Some(response_id), Some(choice_id)) = (cid, rid, rcid) {
        out.cursor = Some(ConversationCursor {
            conversation_id,
            response_id,
            choice_id,
        });
    }

    out
}

pub fn extract_response_text(raw: &str) -> Result<String, GeminiError> {
    if let Some(code) = bard_error_code(raw) {
        return Err(GeminiError::BardError(code));
    }
    let mut longest = String::new();
    for line in raw.lines() {
        let parsed = parse_wrb_line(line);
        for t in parsed.texts {
            if t.len() > longest.len() {
                longest = t;
            }
        }
    }
    Ok(clean_text(&longest, true))
}

#[derive(Debug, Default)]
pub struct WrbDeltaBatch {
    pub text_deltas: Vec<String>,
    pub thought_deltas: Vec<String>,
    pub images: Vec<crate::types::GeneratedImage>,
    pub confirmation_card: Option<crate::types::ConfirmationCard>,
    pub is_final: bool,
}

#[derive(Debug, Default)]
pub struct WrbStreamParser {
    line_buf: String,
    emitted_raw: String,
    emitted_clean: String,
    emitted_thoughts: Vec<String>,
    emitted_image_urls: Vec<String>,
    pub last_cursor: Option<ConversationCursor>,
    pub resolved_mode_category: Option<i64>,
    pub resolved_thinking_level: Option<i64>,
    pub model_attribution: Option<String>,
    pub is_final: bool,
}

impl WrbStreamParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_chunk(&mut self, chunk: &str) -> Result<Vec<String>, GeminiError> {
        Ok(self.push_chunk_detailed(chunk)?.text_deltas)
    }

    pub fn push_chunk_detailed(&mut self, chunk: &str) -> Result<WrbDeltaBatch, GeminiError> {
        self.line_buf.push_str(chunk);
        if self.line_buf.contains("BardErrorInfo")
            && let Some(code) = bard_error_code(&self.line_buf)
        {
            return Err(GeminiError::BardError(code));
        }

        let mut batch = WrbDeltaBatch::default();
        while let Some(nl_idx) = self.line_buf.find('\n') {
            let line: String = self.line_buf.drain(..=nl_idx).collect();
            let parsed = parse_wrb_line(&line);
            if parsed.cursor.is_some() {
                self.last_cursor = parsed.cursor;
            }
            if parsed.resolved_mode_category.is_some() {
                self.resolved_mode_category = parsed.resolved_mode_category;
            }
            if parsed.resolved_thinking_level.is_some() {
                self.resolved_thinking_level = parsed.resolved_thinking_level;
            }
            if parsed.model_attribution.is_some() {
                self.model_attribution = parsed.model_attribution;
            }
            if parsed.is_final {
                self.is_final = true;
                batch.is_final = true;
            }
            for th in parsed.thoughts {
                if self.emitted_thoughts.iter().any(|e| e == &th) {
                    continue;
                }
                if let Some(last) = self.emitted_thoughts.last_mut()
                    && let Some(suffix) = th.strip_prefix(last.as_str())
                {
                    let trimmed = suffix.trim().to_owned();
                    *last = th;
                    if !trimmed.is_empty() {
                        batch.thought_deltas.push(trimmed);
                    }
                    continue;
                }
                self.emitted_thoughts.push(th.clone());
                batch.thought_deltas.push(th);
            }
            for img in parsed.images {
                if !self.emitted_image_urls.iter().any(|u| u == &img.url) {
                    self.emitted_image_urls.push(img.url.clone());
                    batch.images.push(img);
                }
            }
            for t in parsed.texts {
                if t != self.emitted_raw && !self.emitted_raw.starts_with(&t) {
                    self.emitted_raw = t;
                }
            }
            if !self.emitted_raw.is_empty() {
                self.emit_cleaned_delta(parsed.is_final, &mut batch.text_deltas);
            }
        }
        Ok(batch)
    }

    fn emit_cleaned_delta(&mut self, flush_all: bool, out: &mut Vec<String>) {
        let safe_end = if flush_all {
            self.emitted_raw.len()
        } else {
            safe_stream_prefix_len(&self.emitted_raw)
        };
        let cleaned = clean_text(&self.emitted_raw[..safe_end], false);
        if cleaned == self.emitted_clean || self.emitted_clean.starts_with(&cleaned) {
            return;
        }
        let delta = compute_incremental_delta(&self.emitted_clean, &cleaned);
        if !delta.is_empty() {
            out.push(delta);
        }
        self.emitted_clean = cleaned;
    }

    pub fn finish(&mut self) -> Result<Vec<String>, GeminiError> {
        Ok(self.finish_detailed()?.text_deltas)
    }

    pub fn finish_detailed(&mut self) -> Result<WrbDeltaBatch, GeminiError> {
        let mut batch = if !self.line_buf.is_empty() {
            self.line_buf.push('\n');
            self.push_chunk_detailed("")?
        } else {
            WrbDeltaBatch::default()
        };
        if !self.emitted_raw.is_empty() {
            self.emit_cleaned_delta(true, &mut batch.text_deltas);
        }
        Ok(batch)
    }
}

fn common_char_prefix_bytes(a: &str, b: &str) -> usize {
    let mut byte_idx = 0usize;
    for (ca, cb) in a.chars().zip(b.chars()) {
        if ca != cb {
            break;
        }
        byte_idx += ca.len_utf8();
    }
    byte_idx
}

fn tail_char_slice(s: &str, max_chars: usize) -> &str {
    let total = s.chars().count();
    if total <= max_chars {
        return s;
    }
    let start = s
        .char_indices()
        .nth(total - max_chars)
        .map(|(idx, _)| idx)
        .unwrap_or(0);
    &s[start..]
}

/// Computes the strictly new trailing delta between two cumulative streaming frames
/// (`previous` -> `current`) without re-emitting earlier text when Gemini Web slightly
/// revises whitespace, citations, or formatting near the start/middle of the buffer.
pub fn compute_incremental_delta(previous: &str, current: &str) -> String {
    if current.is_empty() || current == previous || previous.starts_with(current) {
        return String::new();
    }
    if previous.is_empty() {
        return current.to_owned();
    }
    if let Some(suffix) = current.strip_prefix(previous) {
        return suffix.to_owned();
    }

    // 1. Suffix-anchor matching: locate the tail of `previous` inside `current` so an
    // earlier edit (e.g. prepended newline or stripped `[cite: 1]`) never re-emits the
    // whole response from byte 0.
    let prev_chars = previous.chars().count();
    for &anchor_len in &[64usize, 32, 16] {
        if prev_chars >= anchor_len {
            let anchor = tail_char_slice(previous, anchor_len);
            if !anchor.trim().is_empty()
                && let Some(pos) = current.rfind(anchor)
            {
                let after = pos + anchor.len();
                return current[after..].to_owned();
            }
        }
    }

    // 2. Trimmed containment check for shorter buffers (e.g. leading whitespace tweak).
    let prev_trimmed = previous.trim();
    if prev_trimmed.chars().count() >= 8
        && let Some(pos) = current.rfind(prev_trimmed)
    {
        let after = pos + prev_trimmed.len();
        return current[after..].to_owned();
    }

    // 3. Longest common prefix fallback: avoid re-emitting the entire revised document
    // when `current` shrank or only changed earlier without adding new trailing length.
    let common = common_char_prefix_bytes(previous, current);
    if common == 0 && prev_chars >= 16 {
        let head = &previous[..previous
            .char_indices()
            .nth(16)
            .map(|(i, _)| i)
            .unwrap_or(previous.len())];
        if !head.trim().is_empty()
            && let Some(pos) = current.find(head)
        {
            let aligned = &current[pos..];
            let aligned_common = common_char_prefix_bytes(previous, aligned);
            return aligned[aligned_common..].to_owned();
        }
    }
    if current.len() <= previous.len() && common > 0 {
        return String::new();
    }
    current[common..].to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::resolve_model;

    #[test]
    fn test_payload_and_short_utf8_stream_parsing() {
        let model = resolve_model("gemini-3.6-flash", "gemini-3.6-flash").unwrap();
        let body = build_stream_generate_body("halo", &model, &[], true, None, Some("xsrf_1"));
        assert!(body.contains("f.req="));
        assert!(body.contains("at=xsrf_1"));

        // Short response (< 200 chars!) + Indonesian UTF-8 + cursor extraction
        let inner1 = serde_json::json!([
            null,
            ["c_123", "r_456"],
            null,
            null,
            [["rc_789", ["Halo 😊"]]]
        ])
        .to_string();
        let line1 = serde_json::json!([["wrb.fr", null, inner1]]).to_string();
        let inner2 = serde_json::json!([
            null,
            ["c_123", "r_456"],
            null,
            null,
            [["rc_789", ["Halo 😊 dunia!"]]]
        ])
        .to_string();
        let line2 = serde_json::json!([["wrb.fr", null, inner2]]).to_string();

        let mut parser = WrbStreamParser::new();
        let d1 = parser.push_chunk(&format!("{line1}\n")).unwrap();
        assert_eq!(d1, vec!["Halo 😊"]);
        let d2 = parser.push_chunk(&format!("{line2}\n")).unwrap();
        assert_eq!(d2, vec![" dunia!"]);
        assert_eq!(
            parser.last_cursor,
            Some(ConversationCursor {
                conversation_id: "c_123".to_owned(),
                response_id: "r_456".to_owned(),
                choice_id: "rc_789".to_owned(),
            })
        );
    }

    #[test]
    fn test_bard_error_detected() {
        let mut parser = WrbStreamParser::new();
        let err = parser.push_chunk("[[[\"e\",1,null,null,null,[\"BardErrorInfo [7]\"]]]]\n");
        assert!(matches!(err, Err(GeminiError::BardError(c)) if c == "7"));
    }

    #[test]
    fn test_clean_text_strips_gemini_internal_tags() {
        let raw = "Ringkasan PC [cite: 1, 2.3].\n\n<ElicitationsGroup message=\"Mau cek lagi?\">\n  <Elicitation label=\"Cek GPU\" query=\"cek gpu\"/>\n</ElicitationsGroup>\n\n\n";
        let cleaned = clean_text(raw, true);
        assert_eq!(cleaned, "Ringkasan PC.");
        assert!(!cleaned.contains("Elicitation"));
        assert!(!cleaned.contains("[cite:"));

        let with_steps = "<Steps><Step title=\"Langkah 1\">Jalankan build</Step></Steps>";
        let cleaned_steps = clean_text(with_steps, true);
        assert_eq!(cleaned_steps, "#### Langkah 1\nJalankan build");

        // Unclosed/truncated ElicitationsGroup at end of stream must also be stripped cleanly
        let truncated = "Berita chip AI.\n\n<ElicitationsGroup message=\"Topik mana?\">\n<Elicitation label=\"Detail\" query=\"detail";
        assert_eq!(clean_text(truncated, true), "Berita chip AI.");
    }

    #[test]
    fn test_streaming_holds_back_partial_elicitations_and_cite_tags() {
        let s1 = "Ringkasan berita.<Elic";
        assert_eq!(&s1[..safe_stream_prefix_len(s1)], "Ringkasan berita.");

        let s2 = "Ringkasan berita.\n\n<ElicitationsGroup message=\"Topik mana?\"><Elicitation label=\"A\" query=\"a\"";
        assert_eq!(&s2[..safe_stream_prefix_len(s2)], "Ringkasan berita.\n\n");

        let s3 = "Ringkasan berita [cite: 1, 2";
        assert_eq!(&s3[..safe_stream_prefix_len(s3)], "Ringkasan berita ");

        // Normal HTML/code `<` must not be held back
        let normal = "if a < b { return <div>ok</div>; }";
        assert_eq!(safe_stream_prefix_len(normal), normal.len());
    }

    #[test]
    fn test_wrb_thought_and_early_final_detection() {
        let mut inner_streaming: Vec<serde_json::Value> = vec![serde_json::Value::Null; 60];
        inner_streaming[1] = serde_json::json!(["c_n1", "r_n1"]);
        let mut p0_stream: Vec<serde_json::Value> = vec![serde_json::Value::Null; 38];
        p0_stream[0] = serde_json::json!("rc_n1");
        p0_stream[1] = serde_json::json!([""]);
        p0_stream[8] = serde_json::json!([1]);
        p0_stream[37] = serde_json::json!(["Thinking about Neon speed...", [[[], "Analyzing", "Checking latency"]]]);
        inner_streaming[4] = serde_json::json!([p0_stream]);
        inner_streaming[14] = serde_json::json!(false);
        inner_streaming[42] = serde_json::json!("4 Neon");
        inner_streaming[58] = serde_json::json!(3);
        inner_streaming[59] = serde_json::json!(1);

        let line1 = serde_json::json!([["wrb.fr", null, serde_json::to_string(&inner_streaming).unwrap()]]).to_string();

        let mut inner_final = inner_streaming.clone();
        let mut p0_final: Vec<serde_json::Value> = vec![serde_json::Value::Null; 38];
        p0_final[0] = serde_json::json!("rc_n1");
        p0_final[1] = serde_json::json!(["391"]);
        p0_final[8] = serde_json::json!([2]);
        p0_final[37] = serde_json::json!(["Thinking about Neon speed...", [[[], "Analyzing", "Checking latency"]]]);
        inner_final[4] = serde_json::json!([p0_final]);
        inner_final[14] = serde_json::json!(true);

        let line2 = serde_json::json!([["wrb.fr", null, serde_json::to_string(&inner_final).unwrap()]]).to_string();

        let mut parser = WrbStreamParser::new();
        let b1 = parser.push_chunk_detailed(&format!("{line1}\n")).unwrap();
        assert!(!b1.is_final);
        assert!(!b1.thought_deltas.is_empty());
        assert_eq!(parser.model_attribution.as_deref(), Some("4 Neon"));

        let b2 = parser.push_chunk_detailed(&format!("{line2}\n")).unwrap();
        assert!(b2.is_final);
        assert_eq!(b2.text_deltas, vec!["391"]);
        assert!(b2.thought_deltas.is_empty());
        assert_eq!(parser.resolved_mode_category, Some(3));
        assert_eq!(parser.resolved_thinking_level, Some(1));
    }

    #[test]
    fn test_unwrap_google_search_custom_urls_sidecar_file_conversation() {
        // Partially percent-encoded sidecar:// link inside Markdown
        let partially_encoded =
            "[Open the Swarm UI](https://www.google.com/search?q=sidecar://swarm/swarm_board/%3Fauto_open%3Dfalse)";
        assert_eq!(
            clean_text(partially_encoded, false),
            "[Open the Swarm UI](sidecar://swarm/swarm_board/?auto_open=false)"
        );

        // Fully percent-encoded sidecar:// link (including query & ampersand)
        let fully_encoded =
            "[Open the Swarm UI](https://www.google.com/search?q=sidecar%3A%2F%2Fswarm%2Fswarm_board%2F%3Fauto_open%3Dfalse%26tab%3D1)";
        assert_eq!(
            clean_text(fully_encoded, false),
            "[Open the Swarm UI](sidecar://swarm/swarm_board/?auto_open=false&tab=1)"
        );

        // file:/// link with fragment, spaces (%20), and literal '+' preserved
        let file_wrapped =
            "Lihat [file.rs](https://www.google.com/search?q=file:///C:/path/my%20dir/a+b/file.rs%23L10-L20) dan [enc](https://google.com/search?q=file%3A%2F%2F%2FC%3A%2Fpath%2Fto%2Ffile.rs%23L10-L20)";
        assert_eq!(
            clean_text(file_wrapped, false),
            "Lihat [file.rs](file:///C:/path/my dir/a+b/file.rs#L10-L20) dan [enc](file:///C:/path/to/file.rs#L10-L20)"
        );

        // conversation:// link
        let conv_wrapped =
            "[Prev chat](https://www.google.com/search?q=conversation://06fdf8e7-d936-4305-b024-b8a2ed37a254) / [Enc](http://www.google.com/search?q=conversation%3A%2F%2F06fdf8e7-d936-4305-b024-b8a2ed37a254)";
        assert_eq!(
            clean_text(conv_wrapped, false),
            "[Prev chat](conversation://06fdf8e7-d936-4305-b024-b8a2ed37a254) / [Enc](conversation://06fdf8e7-d936-4305-b024-b8a2ed37a254)"
        );

        // Normal Google Search links MUST remain completely untouched
        let normal_search =
            "Cari di [Google](https://www.google.com/search?q=rust+lang) atau https://www.google.com/search?q=sidecar+pattern";
        assert_eq!(clean_text(normal_search, false), normal_search);
    }

    #[test]
    fn test_wrb_stream_parser_chunk_split_mid_google_search_url() {
        let make_line = |txt: &str, is_final: bool| {
            let mut inner: Vec<serde_json::Value> = vec![serde_json::Value::Null; 15];
            inner[1] = serde_json::json!(["c_u1", "r_u1"]);
            inner[4] = serde_json::json!([["rc_u1", [txt]]]);
            inner[14] = serde_json::json!(is_final);
            format!(
                "{}\n",
                serde_json::json!([["wrb.fr", null, serde_json::to_string(&inner).unwrap()]])
            )
        };

        let mut parser = WrbStreamParser::new();
        let mut out = String::new();

        // Chunk 1 splits right inside https://www.goo
        let c1 = parser
            .push_chunk_detailed(&make_line(
                "Buka panel: [Open the Swarm UI](https://www.goo",
                false,
            ))
            .unwrap();
        for d in c1.text_deltas {
            out.push_str(&d);
        }
        assert_eq!(out, "Buka panel: [Open the Swarm UI](");

        // Chunk 2 splits mid-URL inside %3F percent-escape
        let c2 = parser
            .push_chunk_detailed(&make_line(
                "Buka panel: [Open the Swarm UI](https://www.google.com/search?q=sidecar://swarm/swarm_board/%3",
                false,
            ))
            .unwrap();
        for d in c2.text_deltas {
            out.push_str(&d);
        }
        assert_eq!(out, "Buka panel: [Open the Swarm UI](");

        // Chunk 3 completes the URL and closing paren
        let c3 = parser
            .push_chunk_detailed(&make_line(
                "Buka panel: [Open the Swarm UI](https://www.google.com/search?q=sidecar://swarm/swarm_board/%3Fauto_open%3Dfalse) sekarang.",
                true,
            ))
            .unwrap();
        for d in c3.text_deltas {
            out.push_str(&d);
        }
        assert_eq!(
            out,
            "Buka panel: [Open the Swarm UI](sidecar://swarm/swarm_board/?auto_open=false) sekarang."
        );
        assert!(!out.contains("google.com/search"));
    }

    #[test]
    fn test_wrb_stream_parser_bare_url_flushed_on_finish() {
        let make_line = |txt: &str| {
            let inner = serde_json::json!([
                null,
                ["c_u2", "r_u2"],
                null,
                null,
                [["rc_u2", [txt]]]
            ])
            .to_string();
            format!("{}\n", serde_json::json!([["wrb.fr", null, inner]]))
        };

        let mut parser = WrbStreamParser::new();
        let mut out = String::new();
        for d in parser
            .push_chunk(&make_line(
                "Link: https://www.google.com/search?q=conversation://abc-123",
            ))
            .unwrap()
        {
            out.push_str(&d);
        }
        assert_eq!(out, "Link: ");
        for d in parser.finish().unwrap() {
            out.push_str(&d);
        }
        assert_eq!(out, "Link: conversation://abc-123");
    }

    #[test]
    fn test_wrb_stream_parser_no_duplicate_on_leading_revision() {
        let make_line = |txt: &str, is_final: bool| {
            let mut inner: Vec<serde_json::Value> = vec![serde_json::Value::Null; 15];
            inner[1] = serde_json::json!(["c_dup", "r_dup"]);
            inner[4] = serde_json::json!([["rc_dup", [txt]]]);
            inner[14] = serde_json::json!(is_final);
            format!(
                "{}\n",
                serde_json::json!([["wrb.fr", null, serde_json::to_string(&inner).unwrap()]])
            )
        };

        let mut parser = WrbStreamParser::new();
        let mut out = String::new();

        // Frame 1 emits initial paragraph
        let b1 = parser
            .push_chunk_detailed(&make_line(
                "Now let's edit gateway.rs to insert the helper functions cleanly.",
                false,
            ))
            .unwrap();
        for d in b1.text_deltas {
            out.push_str(&d);
        }

        // Frame 2 prepends a newline / edits beginning and appends new sentence
        let b2 = parser
            .push_chunk_detailed(&make_line(
                "\nNow let's edit `gateway.rs` to insert the helper functions cleanly. Let's apply this edit now.",
                true,
            ))
            .unwrap();
        for d in b2.text_deltas {
            out.push_str(&d);
        }

        assert_eq!(
            out.matches("insert the helper functions cleanly.").count(),
            1,
            "cumulative frame revision near start must NOT re-emit already emitted text: {out}"
        );
        assert!(out.ends_with("Let's apply this edit now."));
    }

    #[test]
    fn test_wrb_stream_parser_extracts_generated_images_deduped() {
        let mut p0: Vec<serde_json::Value> = vec![serde_json::Value::Null; 13];
        p0[0] = serde_json::json!("rc_img1");
        p0[1] = serde_json::json!(["Generated image ready."]);
        p0[12] = serde_json::json!([
            null, null, null, null, null, null, null,
            [[[["https://lh3.googleusercontent.com/gg-dl/wrb_001"], ["Cyber Cat"]]]]
        ]);
        let mut inner: Vec<serde_json::Value> = vec![serde_json::Value::Null; 15];
        inner[1] = serde_json::json!(["c_img1", "r_img1"]);
        inner[4] = serde_json::json!([p0]);
        inner[14] = serde_json::json!(true);
        let line = format!(
            "{}\n",
            serde_json::json!([["wrb.fr", null, serde_json::to_string(&inner).unwrap()]])
        );

        let mut parser = WrbStreamParser::new();
        let b1 = parser.push_chunk_detailed(&line).unwrap();
        assert!(b1.is_final);
        assert_eq!(b1.images.len(), 1);
        assert_eq!(
            b1.images[0].url,
            "https://lh3.googleusercontent.com/gg-dl/wrb_001"
        );
        assert_eq!(b1.images[0].alt.as_deref(), Some("Cyber Cat"));

        let b2 = parser.push_chunk_detailed(&line).unwrap();
        assert!(b2.images.is_empty());
    }
}
