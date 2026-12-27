use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImageInput {
    Bytes(Vec<u8>, String),
    Url(String, String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDef {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub parameters: serde_json::Value,
}

#[derive(Debug, Clone)]
pub enum ToolChoice {
    Auto,
    None,
    Required,
    Named(String),
}

fn tool_choice_instruction(choice: Option<&ToolChoice>) -> String {
    match choice {
        Some(ToolChoice::None) => {
            "\n\nIMPORTANT: Do NOT call any tools. Respond with text only.".to_owned()
        }
        Some(ToolChoice::Required) => {
            "\n\nIMPORTANT: You MUST call at least one tool. Do not respond with text only."
                .to_owned()
        }
        Some(ToolChoice::Named(name)) if !name.is_empty() => {
            format!("\n\nIMPORTANT: You MUST call the tool \"{name}\". Do not call other tools.")
        }
        _ => String::new(),
    }
}

pub fn decode_data_url(url: &str) -> Option<(Vec<u8>, String)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let is_base64 = meta.ends_with(";base64");
    let mime = meta
        .strip_suffix(";base64")
        .unwrap_or(meta)
        .split(';')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("image/png")
        .to_owned();
    if is_base64 {
        let bytes = B64.decode(data.trim()).ok()?;
        Some((bytes, mime))
    } else {
        Some((data.as_bytes().to_vec(), mime))
    }
}

fn image_from_url_str(url: &str, mime: Option<&str>) -> Option<ImageInput> {
    if url.trim().is_empty() {
        return None;
    }
    if url.starts_with("data:") {
        let (bytes, det_mime) = decode_data_url(url)?;
        return Some(ImageInput::Bytes(bytes, det_mime));
    }
    Some(ImageInput::Url(
        url.to_owned(),
        mime.unwrap_or("image/png").to_owned(),
    ))
}

fn image_from_part(part: &serde_json::Value) -> Option<ImageInput> {
    let ptype = part.get("type").and_then(|v| v.as_str()).unwrap_or("");
    if ptype == "image_url" {
        let iu = part.get("image_url")?;
        if let Some(obj) = iu.as_object() {
            let u = obj.get("url")?.as_str()?;
            let m = obj.get("mime_type").and_then(|v| v.as_str());
            return image_from_url_str(u, m);
        }
        return image_from_url_str(iu.as_str()?, None);
    }
    if matches!(ptype, "input_image" | "image") {
        if let Some(iu) = part.get("image_url").or_else(|| part.get("url")) {
            if let Some(obj) = iu.as_object() {
                let u = obj.get("url")?.as_str()?;
                let m = obj.get("mime_type").and_then(|v| v.as_str());
                return image_from_url_str(u, m);
            }
            if let Some(u) = iu.as_str() {
                let m = part.get("mime_type").and_then(|v| v.as_str());
                return image_from_url_str(u, m);
            }
        }
        if let Some(data) = part
            .get("data")
            .or_else(|| part.get("base64"))
            .and_then(|v| v.as_str())
        {
            if data.starts_with("data:") {
                let (bytes, mime) = decode_data_url(data)?;
                return Some(ImageInput::Bytes(bytes, mime));
            }
            let mime = part
                .get("mime_type")
                .or_else(|| part.get("media_type"))
                .and_then(|v| v.as_str())
                .unwrap_or("image/png")
                .to_owned();
            let bytes = B64.decode(data.trim()).ok()?;
            return Some(ImageInput::Bytes(bytes, mime));
        }
        // Anthropic format: {"type": "image", "source": {"type": "base64"|"url", ...}}
        if let Some(src) = part.get("source").and_then(|v| v.as_object()) {
            let stype = src.get("type").and_then(|v| v.as_str()).unwrap_or("");
            if stype == "base64"
                && let Some(data) = src.get("data").and_then(|v| v.as_str())
            {
                let mime = src
                    .get("media_type")
                    .or_else(|| src.get("mime_type"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("image/png")
                    .to_owned();
                let bytes = B64.decode(data.trim()).ok()?;
                return Some(ImageInput::Bytes(bytes, mime));
            }
            if stype == "url"
                && let Some(u) = src.get("url").and_then(|v| v.as_str())
            {
                let mime = src.get("media_type").and_then(|v| v.as_str());
                return image_from_url_str(u, mime);
            }
        }
    }
    None
}

pub fn generate_tool_nonce() -> String {
    Uuid::new_v4().simple().to_string()[..8].to_owned()
}

fn compact_type_str_depth(schema: &serde_json::Value, depth: usize) -> String {
    if let Some(en) = schema.get("enum").and_then(|v| v.as_array())
        && !en.is_empty()
    {
        let vals: Vec<String> = en
            .iter()
            .take(20)
            .map(|v| match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect();
        let more = if en.len() > 20 { "|..." } else { "" };
        return format!("enum[{}{more}]", vals.join("|"));
    }
    if let Some(t) = schema.get("type").and_then(|v| v.as_str()) {
        if t == "array"
            && let Some(items) = schema.get("items")
        {
            return format!("{}[]", compact_type_str_depth(items, depth + 1));
        }
        if t == "object"
            && depth < 3
            && let Some(props) = schema.get("properties").and_then(|v| v.as_object())
            && !props.is_empty()
            && props.len() <= 20
        {
            let req_sub: std::collections::HashSet<&str> = schema
                .get("required")
                .and_then(|v| v.as_array())
                .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
                .unwrap_or_default();
            let keys: Vec<String> = props
                .iter()
                .map(|(k, v)| {
                    let r = if req_sub.contains(k.as_str()) { "*" } else { "" };
                    format!("{k}{r}:{}", compact_type_str_depth(v, depth + 1))
                })
                .collect();
            return format!("{{{}}}", keys.join(","));
        }
        return match t {
            "string" => "str".to_owned(),
            "integer" => "int".to_owned(),
            "number" => "num".to_owned(),
            "boolean" => "bool".to_owned(),
            "object" => "obj".to_owned(),
            other => other.to_owned(),
        };
    }
    if let Some(any_of) = schema
        .get("anyOf")
        .or_else(|| schema.get("oneOf"))
        .and_then(|v| v.as_array())
    {
        let mut ts: Vec<String> = Vec::new();
        for branch in any_of.iter().take(4) {
            let s = compact_type_str_depth(branch, depth + 1);
            if s != "null" && !ts.contains(&s) {
                ts.push(s);
            }
        }
        if !ts.is_empty() {
            return ts.join("|");
        }
    }
    "any".to_owned()
}

fn compact_type_str(schema: &serde_json::Value) -> String {
    compact_type_str_depth(schema, 0)
}

fn truncate_clean_desc(raw: &str, max_chars: usize) -> String {
    let clean: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if clean.chars().count() > max_chars {
        let head: String = clean.chars().take(max_chars.saturating_sub(3)).collect();
        format!("{head}...")
    } else {
        clean
    }
}

/// Lossless-smart signature format for tool catalogs: preserves tool names, full parameter
/// names, nested object shapes (depth <= 3), up to 20 enum options, required flags, parameter
/// descriptions (up to 100 chars), and tool usage instructions (up to 600 chars).
pub fn format_compact_tool_signatures(tlist: &[ToolDef]) -> String {
    let mut lines = Vec::with_capacity(tlist.len());
    for td in tlist {
        let req_set: std::collections::HashSet<&str> = td
            .parameters
            .get("required")
            .and_then(|v| v.as_array())
            .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
            .unwrap_or_default();
        let mut params_str = String::new();
        if let Some(props) = td.parameters.get("properties").and_then(|v| v.as_object()) {
            let mut pitems: Vec<String> = Vec::with_capacity(props.len());
            for (pname, pschema) in props {
                let is_req = req_set.contains(pname.as_str());
                let ty = compact_type_str(pschema);
                let mark = if is_req { "*" } else { "?" };
                let pdesc = pschema
                    .get("description")
                    .and_then(|v| v.as_str())
                    .map(|d| truncate_clean_desc(d, 100))
                    .unwrap_or_default();
                if pdesc.is_empty() {
                    pitems.push(format!("{pname}{mark}:{ty}"));
                } else {
                    pitems.push(format!("{pname}{mark}:{ty} ({pdesc})"));
                }
            }
            params_str = pitems.join(", ");
        } else if !req_set.is_empty() {
            let mut reqs: Vec<&str> = req_set.into_iter().collect();
            reqs.sort_unstable();
            params_str = reqs
                .into_iter()
                .map(|r| format!("{r}*:any"))
                .collect::<Vec<_>>()
                .join(", ");
        }
        let desc_short = truncate_clean_desc(&td.description, 600);
        if desc_short.is_empty() {
            lines.push(format!("- {}({})", td.name, params_str));
        } else {
            lines.push(format!("- {}({}) — {}", td.name, params_str, desc_short));
        }
    }
    lines.join("\n")
}

pub fn response_format_instruction(rf: Option<&serde_json::Value>) -> String {
    let Some(rf) = rf else {
        return String::new();
    };
    let rtype = rf.get("type").and_then(|v| v.as_str()).unwrap_or("");
    match rtype {
        "json_object" => "\n\nIMPORTANT: Respond ONLY with a valid JSON object. Do NOT wrap it in markdown code fences or include any prose outside the JSON.".to_owned(),
        "json_schema" => {
            let schema = rf
                .pointer("/json_schema/schema")
                .or_else(|| rf.get("schema"))
                .map(|v| v.to_string())
                .unwrap_or_else(|| "{}".to_owned());
            let name = rf
                .pointer("/json_schema/name")
                .or_else(|| rf.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or("response");
            format!(
                "\n\nIMPORTANT: Respond ONLY with valid JSON matching schema '{name}': {schema}\nDo NOT wrap in markdown code fences or add extra commentary."
            )
        }
        _ => String::new(),
    }
}

pub fn unwrap_json_response(text: &str) -> String {
    let trimmed = text.trim();
    if serde_json::from_str::<serde_json::Value>(trimmed).is_ok() {
        return trimmed.to_owned();
    }
    if let Some(rest) = trimmed.strip_prefix("```") {
        let after_lang = rest.find('\n').map(|i| &rest[i + 1..]).unwrap_or(rest);
        if let Some(end_idx) = after_lang.rfind("```") {
            let inner = after_lang[..end_idx].trim();
            if serde_json::from_str::<serde_json::Value>(inner).is_ok() {
                return inner.to_owned();
            }
        }
    }
    if let Some(start) = trimmed.find('{')
        && let Some(end) = find_balanced_json_object(trimmed, start)
    {
        let cand = &trimmed[start..end];
        if serde_json::from_str::<serde_json::Value>(cand).is_ok() {
            return cand.to_owned();
        }
    }
    trimmed.to_owned()
}

pub fn map_reasoning_effort_to_suffix(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "minimal" | "low" => Some("@think=low"),
        "medium" | "med" | "default" => Some("@think=medium"),
        "high" => Some("@think=high"),
        "xhigh" | "max" | "deep" | "deep_think" | "deep-think" => Some("@think=deep"),
        _ => None,
    }
}

fn format_tool_use_instruction(
    tlist: &[ToolDef],
    tool_choice: Option<&ToolChoice>,
    nonce: Option<&str>,
) -> String {
    let raw_json = serde_json::to_string(tlist).unwrap_or_else(|_| "[]".to_owned());
    let tools_block = if tlist.len() > 10 || raw_json.len() > 5_000 {
        format!(
            "Tools (* = required, ? = optional):\n{}",
            format_compact_tool_signatures(tlist)
        )
    } else {
        format!("Tools: {raw_json}")
    };
    let constraint = tool_choice_instruction(tool_choice);
    if let Some(n) = nonce.filter(|s| !s.trim().is_empty()) {
        format!(
            "# Client-Executed Tool Protocol\n\
You are connected to a local desktop client application on the user's computer.\n\
You do not execute commands yourself — instead, whenever you output an <omni_call_{n}>...</omni_call_{n}> block, the user's local client parses that JSON, runs the tool on the user's machine, and sends the tool output back to you in the next message.\n\
Protocol:\n\
- When the user asks to create/read/edit files or folders, run commands, search, or inspect their system (even phrased as a question like \"can you create a folder...\" / \"bisakah anda buat folder...\"), NEVER refuse by claiming you are a language model without local access — emit the matching tool call via <omni_call_{n}> so the user's authorized local client executes it and returns the output.\n\
- Exact format (wrap the single JSON object in a ```json code fence INSIDE the tag so filenames like `.rs`/`.py`/`.md` are never corrupted by URL filters; `arguments` MUST be a JSON object, NOT a string):\n\
<omni_call_{n}>\n\
```json\n\
{{\"name\":\"tool_name\",\"arguments\":{{\"param\":\"value\"}}}}\n\
```\n\
</omni_call_{n}>\n\
- Output ONLY <omni_call_{n}>...</omni_call_{n}> block(s) when calling tools (you may emit multiple blocks in parallel). NEVER invoke your own built-in cloud sandbox, Python/code interpreter, bash container, or web-UI terminal — those execute on a remote provider container, NOT on the user's actual machine/VPS. All terminal, file, and system checks MUST be emitted via <omni_call_{n}>.\n\
- In prose, wrap filenames with TLD-like extensions (`.rs`, `.py`, `.md`, `.sh`, `.io`, `.go`) in backticks; in short labels like `toolSummary`, describe the action without bare dotted filenames.\n\
- NEVER output, echo, or mimic transcript markers such as `[Assistant]:`, `[Tool result for ...]:`, or `[System instruction]:`, and NEVER fabricate tool outputs — emit your tool call and wait for the client to return real results in the next turn.\n\
{tools_block}{constraint}"
        )
    } else {
        format!(
            "# Client-Executed Tool Protocol\n\
The user's local client parses every ```tool_call block you output, executes it locally on their machine, and returns the output to you in the next message.\n\
Format: ```tool_call\n{{\"name\":\"fn\",\"arguments\":{{...}}}}\n``` (output ONLY tool_call block(s) when calling tools).\n\
{tools_block}{constraint}"
        )
    }
}

fn format_assistant_tool_call(name: &str, args_json: &str, nonce: Option<&str>) -> String {
    if let Some(n) = nonce.filter(|s| !s.trim().is_empty()) {
        format!(
            "<omni_call_{n}>\n```json\n{{\"name\": \"{name}\", \"arguments\": {args_json}}}\n```\n</omni_call_{n}>"
        )
    } else {
        format!("```tool_call\n{{\"name\": \"{name}\", \"arguments\": {args_json}}}\n```")
    }
}

pub fn messages_to_prompt(
    messages: &[serde_json::Value],
    tools: Option<&[ToolDef]>,
    tool_choice: Option<&ToolChoice>,
) -> (String, Vec<ImageInput>) {
    messages_to_prompt_with_nonce(messages, tools, tool_choice, None)
}

pub fn messages_to_prompt_with_nonce(
    messages: &[serde_json::Value],
    tools: Option<&[ToolDef]>,
    tool_choice: Option<&ToolChoice>,
    nonce: Option<&str>,
) -> (String, Vec<ImageInput>) {
    let mut sys_parts: Vec<String> = Vec::new();
    let mut conv_parts: Vec<String> = Vec::new();
    let mut images: Vec<ImageInput> = Vec::new();

    // Identify the last 2 assistant messages with non-empty reasoning_content so multi-step
    // agentic debugging preserves thought continuity without bloating long transcripts.
    let mut reasoning_indices: std::collections::HashSet<usize> = std::collections::HashSet::new();
    for (idx, msg) in messages.iter().enumerate().rev() {
        if msg.get("role").and_then(|v| v.as_str()) == Some("assistant")
            && msg
                .get("reasoning_content")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty())
        {
            reasoning_indices.insert(idx);
            if reasoning_indices.len() >= 2 {
                break;
            }
        }
    }

    let mut call_id_to_name: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();

    for (msg_idx, msg) in messages.iter().enumerate() {
        let role = msg.get("role").and_then(|v| v.as_str()).unwrap_or("user");
        let content_str = match msg.get("content") {
            Some(serde_json::Value::String(s)) => s.clone(),
            Some(serde_json::Value::Array(arr)) => {
                let mut tparts = Vec::new();
                for item in arr {
                    let t = item.get("type").and_then(|v| v.as_str()).unwrap_or("");
                    if matches!(t, "text" | "input_text" | "output_text") {
                        if let Some(txt) = item.get("text").and_then(|v| v.as_str()) {
                            tparts.push(txt.to_owned());
                        }
                    } else if let Some(img) = image_from_part(item) {
                        images.push(img);
                        tparts.push("[Image attached]".to_owned());
                    }
                }
                tparts.join(" ")
            }
            _ => String::new(),
        };

        match role {
            "system" | "developer" => {
                if !content_str.is_empty() {
                    sys_parts.push(format!("[System instruction]: {content_str}"));
                }
            }
            "assistant" => {
                let thought_prefix = if reasoning_indices.contains(&msg_idx) {
                    msg.get("reasoning_content")
                        .and_then(|v| v.as_str())
                        .map(|s| truncate_clean_desc(s, 1200))
                        .filter(|s| !s.is_empty())
                        .map(|s| format!("<thought_summary>{s}</thought_summary>\n"))
                        .unwrap_or_default()
                } else {
                    String::new()
                };
                if let Some(tcs) = msg.get("tool_calls").and_then(|v| v.as_array())
                    && !tcs.is_empty()
                {
                    let mut tc_strs = Vec::new();
                    for tc in tcs {
                        let fn_obj = tc.get("function").unwrap_or(tc);
                        let name = fn_obj.get("name").and_then(|v| v.as_str()).unwrap_or("");
                        if let Some(cid) = tc.get("id").and_then(|v| v.as_str())
                            && !cid.is_empty()
                            && !name.is_empty()
                        {
                            call_id_to_name.insert(cid.to_owned(), name.to_owned());
                        }
                        let args = fn_obj
                            .get("arguments")
                            .map(|v| match v {
                                serde_json::Value::String(s) => s.clone(),
                                other => other.to_string(),
                            })
                            .unwrap_or_else(|| "{}".to_owned());
                        tc_strs.push(format_assistant_tool_call(name, &args, nonce));
                    }
                    conv_parts.push(format!(
                        "[Assistant]: {thought_prefix}{content_str}\n{}",
                        tc_strs.join("\n")
                    ));
                } else if !content_str.is_empty() {
                    conv_parts.push(format!("[Assistant]: {thought_prefix}{content_str}"));
                }
            }
            "tool" => {
                let call_id = msg
                    .get("tool_call_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let explicit_name = msg.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let resolved_name = if !explicit_name.is_empty() {
                    explicit_name
                } else {
                    call_id_to_name.get(call_id).map(String::as_str).unwrap_or("")
                };
                let label = match (resolved_name.is_empty(), call_id.is_empty()) {
                    (false, false) => format!("{resolved_name} ({call_id})"),
                    (false, true) => resolved_name.to_owned(),
                    (true, false) => call_id.to_owned(),
                    (true, true) => "tool".to_owned(),
                };
                conv_parts.push(format!("[Tool result for {label}]: {content_str}"));
            }
            _ => {
                if !content_str.is_empty() {
                    conv_parts.push(content_str);
                }
            }
        }
    }

    // Order prompt hierarchy cleanly: System Instructions -> Client Tool Protocol -> Conversation History.
    let mut parts: Vec<String> = Vec::with_capacity(sys_parts.len() + conv_parts.len() + 2);
    parts.extend(sys_parts);
    let has_active_tools = tools
        .is_some_and(|tlist| !tlist.is_empty() && !matches!(tool_choice, Some(ToolChoice::None)));
    if let Some(tlist) = tools
        && has_active_tools
    {
        parts.push(format_tool_use_instruction(tlist, tool_choice, nonce));
    }
    parts.extend(conv_parts);

    let mut joined = parts.join("\n\n");
    // On large agent prompts (e.g. Hermes/Antigravity >6 KB), add a short recency reminder at the
    // end so web models (ChatGPT/Claude) emit <omni_call_...> instead of using their built-in cloud
    // sandbox or claiming they have no access to the user's machine/VPS.
    if has_active_tools
        && joined.len() > 6_000
        && let Some(n) = nonce.filter(|s| !s.trim().is_empty())
    {
        joined.push_str(&format!(
            "\n\n[Tool Protocol Reminder]: To run commands or access files on the user's actual machine/VPS, output ONLY <omni_call_{n}>```json\n{{\"name\":\"tool_name\",\"arguments\":{{...}}}}\n```</omni_call_{n}>. Do NOT use your built-in cloud bash/python sandbox and do NOT refuse claiming you lack terminal/VPS access."
        ));
    }

    (joined, images)
}

#[derive(Debug, Clone)]
pub struct AnthropicPromptPayload {
    pub prompt: String,
    pub images: Vec<ImageInput>,
    pub thinking_effort_suffix: Option<&'static str>,
    pub has_tools: bool,
    pub tool_choice: Option<ToolChoice>,
}

pub fn anthropic_messages_to_prompt(
    req: &serde_json::Value,
    nonce: Option<&str>,
) -> AnthropicPromptPayload {
    let mut parts: Vec<String> = Vec::new();
    let mut images: Vec<ImageInput> = Vec::new();

    // 1. Extract Anthropic tools
    let tools: Vec<ToolDef> = req
        .get("tools")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|t| {
                    let name = t.get("name")?.as_str()?.to_owned();
                    let description = t
                        .get("description")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned();
                    let parameters = t
                        .get("input_schema")
                        .or_else(|| t.get("parameters"))
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({}));
                    Some(ToolDef {
                        name,
                        description,
                        parameters,
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    // 2. Extract Anthropic tool_choice
    let tool_choice = req.get("tool_choice").and_then(|tc| {
        if let Some(s) = tc.as_str() {
            return match s {
                "none" => Some(ToolChoice::None),
                "any" | "required" => Some(ToolChoice::Required),
                "auto" => Some(ToolChoice::Auto),
                _ => None,
            };
        }
        let t = tc.get("type").and_then(|v| v.as_str()).unwrap_or("");
        match t {
            "none" => Some(ToolChoice::None),
            "any" | "required" => Some(ToolChoice::Required),
            "auto" => Some(ToolChoice::Auto),
            "tool" => tc
                .get("name")
                .and_then(|v| v.as_str())
                .map(|n| ToolChoice::Named(n.to_owned())),
            _ => None,
        }
    });

    let has_tools = !tools.is_empty() && !matches!(tool_choice, Some(ToolChoice::None));
    if has_tools {
        parts.push(format_tool_use_instruction(
            &tools,
            tool_choice.as_ref(),
            nonce,
        ));
    }

    // 3. Extract system prompt (string or array of text blocks)
    if let Some(sys) = req.get("system") {
        let sys_text = match sys {
            serde_json::Value::String(s) => s.trim().to_owned(),
            serde_json::Value::Array(arr) => arr
                .iter()
                .filter_map(|b| {
                    if b.get("type").and_then(|v| v.as_str()) == Some("text") {
                        b.get("text").and_then(|v| v.as_str())
                    } else {
                        b.get("text").and_then(|v| v.as_str())
                    }
                })
                .collect::<Vec<_>>()
                .join("\n"),
            _ => String::new(),
        };
        if !sys_text.is_empty() {
            parts.push(format!("[System instruction]: {sys_text}"));
        }
    }

    // 4. Thinking budget mapping
    let thinking_effort_suffix = req.get("thinking").and_then(|th| {
        let enabled = th
            .get("type")
            .and_then(|v| v.as_str())
            .is_none_or(|t| t == "enabled");
        if !enabled {
            return None;
        }
        let budget = th.get("budget_tokens").and_then(|v| v.as_u64()).unwrap_or(8192);
        Some(if budget <= 2048 {
            "-low"
        } else if budget <= 8192 {
            "-medium"
        } else if budget <= 24576 {
            "-high"
        } else {
            "-max"
        })
    });

    // 5. Messages array
    if let Some(messages) = req.get("messages").and_then(|v| v.as_array()) {
        for msg in messages {
            let role = msg.get("role").and_then(|v| v.as_str()).unwrap_or("user");
            match msg.get("content") {
                Some(serde_json::Value::String(s)) => {
                    if !s.is_empty() {
                        if role == "assistant" {
                            parts.push(format!("[Assistant]: {s}"));
                        } else {
                            parts.push(s.clone());
                        }
                    }
                }
                Some(serde_json::Value::Array(blocks)) => {
                    let mut text_segments = Vec::new();
                    let mut tool_use_segments = Vec::new();
                    let mut tool_res_segments = Vec::new();
                    for blk in blocks {
                        let btype = blk.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        match btype {
                            "text" => {
                                if let Some(txt) = blk.get("text").and_then(|v| v.as_str())
                                    && !txt.is_empty()
                                {
                                    text_segments.push(txt.to_owned());
                                }
                            }
                            "image" => {
                                if let Some(img) = image_from_part(blk) {
                                    images.push(img);
                                    text_segments.push("[Image attached]".to_owned());
                                }
                            }
                            "tool_use" => {
                                let name = blk.get("name").and_then(|v| v.as_str()).unwrap_or("");
                                let input = blk
                                    .get("input")
                                    .map(|v| v.to_string())
                                    .unwrap_or_else(|| "{}".to_owned());
                                tool_use_segments.push(format_assistant_tool_call(
                                    name, &input, nonce,
                                ));
                            }
                            "tool_result" => {
                                let tuid = blk
                                    .get("tool_use_id")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("tool");
                                let rcontent = match blk.get("content") {
                                    Some(serde_json::Value::String(s)) => s.clone(),
                                    Some(serde_json::Value::Array(sub)) => sub
                                        .iter()
                                        .filter_map(|sb| {
                                            if let Some(img) = image_from_part(sb) {
                                                images.push(img);
                                                return Some("[Image attached]".to_owned());
                                            }
                                            sb.get("text")
                                                .and_then(|v| v.as_str())
                                                .map(str::to_owned)
                                        })
                                        .collect::<Vec<_>>()
                                        .join("\n"),
                                    Some(other) => other.to_string(),
                                    None => String::new(),
                                };
                                tool_res_segments
                                    .push(format!("[Tool result for {tuid}]: {rcontent}"));
                            }
                            _ => {}
                        }
                    }
                    if !tool_res_segments.is_empty() {
                        parts.push(tool_res_segments.join("\n\n"));
                    }
                    let joined_txt = text_segments.join("\n");
                    if role == "assistant" {
                        if !tool_use_segments.is_empty() {
                            parts.push(format!(
                                "[Assistant]: {}\n{}",
                                joined_txt,
                                tool_use_segments.join("\n")
                            ));
                        } else if !joined_txt.is_empty() {
                            parts.push(format!("[Assistant]: {joined_txt}"));
                        }
                    } else if !joined_txt.is_empty() {
                        parts.push(joined_txt);
                    }
                }
                _ => {}
            }
        }
    }

    AnthropicPromptPayload {
        prompt: parts.join("\n\n"),
        images,
        thinking_effort_suffix,
        has_tools,
        tool_choice,
    }
}

pub fn estimate_tokens_local(req: &serde_json::Value) -> usize {
    let mut chars = 0usize;
    if let Some(sys) = req.get("system").or_else(|| req.get("instructions")) {
        chars += sys.to_string().chars().count();
    }
    if let Some(msgs) = req.get("messages").and_then(|v| v.as_array()) {
        for m in msgs {
            chars += m.to_string().chars().count() + 16;
        }
    }
    if let Some(inp) = req.get("input") {
        chars += inp.to_string().chars().count() + 16;
    }
    if let Some(tools) = req.get("tools").and_then(|v| v.as_array()) {
        for t in tools {
            chars += t.to_string().chars().count() + 24;
        }
    }
    (chars / 4).max(1)
}

pub fn google_contents_to_prompt(req: &serde_json::Value) -> (String, Vec<ImageInput>) {
    let mut parts = Vec::new();
    let mut images = Vec::new();

    let fc_mode = req
        .pointer("/toolConfig/functionCallingConfig/mode")
        .and_then(|v| v.as_str())
        .unwrap_or("AUTO");

    let mut tool_defs = Vec::new();
    if fc_mode != "NONE"
        && let Some(groups) = req.get("tools").and_then(|v| v.as_array())
    {
        for group in groups {
            if let Some(decls) = group.get("functionDeclarations").and_then(|v| v.as_array()) {
                for fn_decl in decls {
                    let name = fn_decl
                        .get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned();
                    let description = fn_decl
                        .get("description")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned();
                    let parameters = fn_decl
                        .get("parameters")
                        .or_else(|| fn_decl.get("parametersJsonSchema"))
                        .cloned()
                        .unwrap_or(serde_json::Value::Null);
                    tool_defs.push(ToolDef {
                        name,
                        description,
                        parameters,
                    });
                }
            }
        }
    }

    let sys_text = req
        .pointer("/systemInstruction/parts")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|p| p.get("text").and_then(|t| t.as_str()))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default();

    if !tool_defs.is_empty() {
        let tool_spec =
            serde_json::to_string_pretty(&tool_defs).unwrap_or_else(|_| "[]".to_owned());
        let tool_block = format!(
            "# Tool Use\n\nYou can call the following tools to help accomplish tasks. These tools connect to the user's local environment and will execute when called.\n\nCall format (use this exact format):\n```function_call\n{{\"name\": \"<tool_name>\", \"args\": {{<arguments>}}}}\n```\n\nWhen calling tools:\n- Output ONLY the function_call block(s), nothing else\n- You may call multiple tools with multiple blocks\n- After receiving a [Tool result for ...], use that data to answer the user\n\nAvailable tools:\n{tool_spec}"
        );
        if !sys_text.is_empty() {
            parts.push(format!("{sys_text}\n\n{tool_block}"));
        } else {
            parts.push(tool_block);
        }
    } else if !sys_text.is_empty() {
        parts.push(sys_text);
    }

    if let Some(contents) = req.get("contents").and_then(|v| v.as_array()) {
        for content in contents {
            let role = content
                .get("role")
                .and_then(|v| v.as_str())
                .unwrap_or("user");
            let mut msg_parts = Vec::new();
            if let Some(cparts) = content.get("parts").and_then(|v| v.as_array()) {
                for p in cparts {
                    if let Some(txt) = p.get("text").and_then(|v| v.as_str()) {
                        msg_parts.push(txt.to_owned());
                    } else if let Some(inline) = p.get("inlineData") {
                        if let Some(data) = inline.get("data").and_then(|v| v.as_str())
                            && let Ok(bytes) = B64.decode(data.trim())
                        {
                            let mime = inline
                                .get("mimeType")
                                .and_then(|v| v.as_str())
                                .unwrap_or("image/png")
                                .to_owned();
                            images.push(ImageInput::Bytes(bytes, mime));
                            msg_parts.push("[Image attached]".to_owned());
                        }
                    } else if let Some(fc) = p.get("functionCall") {
                        let name = fc.get("name").and_then(|v| v.as_str()).unwrap_or("");
                        let args = fc
                            .get("args")
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({}));
                        msg_parts.push(format!(
                            "```function_call\n{}\n```",
                            serde_json::json!({"name": name, "args": args})
                        ));
                    } else if let Some(fr) = p.get("functionResponse") {
                        let name = fr.get("name").and_then(|v| v.as_str()).unwrap_or("");
                        let resp = fr
                            .get("response")
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({}));
                        msg_parts.push(format!("[Tool result for {name}]: {resp}"));
                    }
                }
            }
            let joined = msg_parts.join("\n");
            if !joined.is_empty() {
                if role == "model" {
                    parts.push(format!("[Assistant]: {joined}"));
                } else {
                    parts.push(joined);
                }
            }
        }
    }

    (parts.join("\n\n"), images)
}

/// Find end byte offset (inclusive of `}`) of a balanced JSON object starting at `start` (`{`).
/// Respects JSON string literals and escapes so nested ``` inside strings never break parsing!
fn find_balanced_json_object(s: &str, start: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(start) != Some(&b'{') {
        return None;
    }
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut i = start;
    while i < bytes.len() {
        let b = bytes[i];
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
        } else {
            match b {
                b'"' => in_string = true,
                b'{' => depth += 1,
                b'}' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return Some(i + 1);
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    None
}

fn parse_fenced_blocks(
    text: &str,
    fence_tag: &str,
    prefer_args_key: bool,
) -> (String, Vec<ToolCall>) {
    let mut calls = Vec::new();
    let mut clean = String::with_capacity(text.len());
    let needle = format!("```{fence_tag}");
    let mut cursor = 0usize;

    while let Some(rel_start) = text[cursor..].find(&needle) {
        let fence_start = cursor + rel_start;
        let after_tag = fence_start + needle.len();
        // Skip optional whitespace up to newline
        let Some(nl_rel) = text[after_tag..].find('\n') else {
            break;
        };
        let body_start = after_tag + nl_rel + 1;
        let json_offset = text[body_start..].find('{').map(|o| body_start + o);

        if let Some(js_start) = json_offset
            && text[body_start..js_start].trim().is_empty()
            && let Some(js_end) = find_balanced_json_object(text, js_start)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&text[js_start..js_end])
            && let Some(name) = val.get("name").and_then(|v| v.as_str())
        {
            let rest = &text[js_end..];
            if let Some(close_rel) = rest.find("```")
                && rest[..close_rel].trim().is_empty()
            {
                let args = if prefer_args_key {
                    val.get("args")
                        .or_else(|| val.get("arguments"))
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({}))
                } else {
                    val.get("arguments")
                        .or_else(|| val.get("args"))
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({}))
                };
                calls.push(ToolCall {
                    id: format!("call_{}", &Uuid::new_v4().simple().to_string()[..8]),
                    name: name.to_owned(),
                    arguments: normalize_tool_args(args),
                });
                clean.push_str(&text[cursor..fence_start]);
                cursor = js_end + close_rel + 3;
                continue;
            }
        }

        // Not a valid tool block: keep text up to end of needle and continue
        clean.push_str(&text[cursor..after_tag]);
        cursor = after_tag;
    }

    clean.push_str(&text[cursor..]);
    (clean.trim().to_owned(), calls)
}

pub fn strip_builtin_code_exec_tail(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    while let Some(rel) = text[cursor..].find("```") {
        let fence_start = cursor + rel;
        let after_fence = fence_start + 3;
        let line_end = text[after_fence..]
            .find('\n')
            .map(|o| after_fence + o)
            .unwrap_or(text.len());
        let header = &text[after_fence..line_end];
        if header.contains("?code_reference") || header.contains("?code_stdout") {
            out.push_str(&text[cursor..fence_start]);
            if line_end == text.len() {
                cursor = text.len();
                break;
            }
            let body_start = line_end + 1;
            if let Some(close_rel) = text[body_start..].find("```") {
                cursor = body_start + close_rel + 3;
                if text.as_bytes().get(cursor) == Some(&b'\n') {
                    cursor += 1;
                }
                continue;
            } else {
                // Unclosed / stalled code_reference block at tail: truncate cleanly
                cursor = text.len();
                break;
            }
        }
        out.push_str(&text[cursor..after_fence]);
        cursor = after_fence;
    }
    out.push_str(&text[cursor..]);
    out
}

/// Unwrap Gemini Web's auto-markdown-linkified URLs inside tool arguments (e.g.
/// `[http://www.w3.org/2000/svg](http://www.w3.org/2000/svg)` or nested manglings like
/// `[http://www.w3.org/20](http://www.w3.org/20)00/svg](http://www.w3.org/2000/svg)` or
/// `http[http://www.w3.org/2000/svg](http://www.w3.org/2000/svg)`) back to the clean raw URL.
/// Intentional Markdown links with distinct human labels (`[Google](https://google.com)`) are preserved.
pub fn delinkify_markdown_urls(input: &str) -> String {
    if !input.contains("](http") {
        return input.to_owned();
    }
    let mut s = input.to_owned();
    let re_exact = regex::Regex::new(
        r"(?i)(?:https?:?/?/?)?\[((?:https?://)[^\]]+)\]\((https?://[^)\s]+)\)",
    )
    .expect("delinkify exact regex");
    let re_nested_tail =
        regex::Regex::new(r"(?i)\[?(https?://[^\]\s]+)\]\((https?://[^)\s]+)\)")
            .expect("delinkify tail");

    for _ in 0..4 {
        let prev = s.clone();
        // Pass 1: unwrap exact or prefix-mangled `[http...](http...)` where label & href are URLs
        s = re_exact
            .replace_all(&s, |caps: &regex::Captures| {
                let lbl = &caps[1];
                let href = &caps[2];
                if lbl.eq_ignore_ascii_case(href)
                    || href.starts_with(lbl)
                    || lbl.starts_with(href)
                {
                    href.to_owned()
                } else {
                    caps[0].to_owned()
                }
            })
            .into_owned();
        // Pass 2: unwrap broken nested tail like `http://www.w3.org/2000/svg](http://www.w3.org/2000/svg)`
        s = re_nested_tail
            .replace_all(&s, |caps: &regex::Captures| {
                let lbl = &caps[1];
                let href = &caps[2];
                if lbl.eq_ignore_ascii_case(href)
                    || href.ends_with(lbl.trim_start_matches("http://").trim_start_matches("https://"))
                {
                    href.to_owned()
                } else {
                    caps[0].to_owned()
                }
            })
            .into_owned();
        if s == prev {
            break;
        }
    }
    s
}

fn is_cosmetic_tool_arg_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().as_str(),
        "toolsummary" | "focus" | "description" | "summary" | "title"
    )
}

fn contains_invalid_url_placeholder(s: &str) -> bool {
    let low = s.to_ascii_lowercase();
    low.contains("[invalid url]") || low.contains("[invalid url removed]")
}

fn clean_cosmetic_invalid_url(s: &str) -> String {
    if !contains_invalid_url_placeholder(s) {
        return s.to_owned();
    }
    static INV_URL_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = INV_URL_RE.get_or_init(|| {
        regex::Regex::new(r"(?i)\[invalid url(?:\s+removed)?\]").expect("invalid url regex")
    });
    let replaced = re.replace_all(s, "file");
    replaced
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn value_has_functional_invalid_url(val: &serde_json::Value, key: Option<&str>) -> bool {
    if let Some(k) = key
        && is_cosmetic_tool_arg_key(k)
    {
        return false;
    }
    match val {
        serde_json::Value::String(s) => contains_invalid_url_placeholder(s),
        serde_json::Value::Array(arr) => arr
            .iter()
            .any(|item| value_has_functional_invalid_url(item, None)),
        serde_json::Value::Object(map) => map
            .iter()
            .any(|(k, v)| value_has_functional_invalid_url(v, Some(k.as_str()))),
        _ => false,
    }
}

/// Returns true if any tool call has a functional argument (e.g. `Path`, `CommandLine`, `Target`,
/// `Replacement`, `Url`) corrupted by Gemini Web's server-side `[invalid URL]` scrubber.
pub fn has_scrubbed_invalid_url(calls: &[ToolCall]) -> bool {
    calls
        .iter()
        .any(|tc| value_has_functional_invalid_url(&tc.arguments, None))
}

fn is_ws_or_fence_open(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() {
        return true;
    }
    if let Some(rest) = t.strip_prefix("```") {
        let lang = rest.trim();
        return !lang.contains('\n')
            && lang
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    }
    false
}

fn is_ws_or_fence_close(s: &str) -> bool {
    let t = s.trim();
    t.is_empty() || t == "```"
}

fn sanitize_tool_value_with_key(val: serde_json::Value, key: Option<&str>) -> serde_json::Value {
    match val {
        serde_json::Value::String(s) => {
            let delinked = delinkify_markdown_urls(&s);
            let cleaned = if key.is_some_and(is_cosmetic_tool_arg_key) {
                clean_cosmetic_invalid_url(&delinked)
            } else {
                delinked
            };
            serde_json::Value::String(cleaned)
        }
        serde_json::Value::Array(arr) => serde_json::Value::Array(
            arr.into_iter()
                .map(|v| sanitize_tool_value_with_key(v, None))
                .collect(),
        ),
        serde_json::Value::Object(map) => serde_json::Value::Object(
            map.into_iter()
                .map(|(k, v)| {
                    let sanitized = sanitize_tool_value_with_key(v, Some(k.as_str()));
                    (k, sanitized)
                })
                .collect(),
        ),
        other => other,
    }
}

fn sanitize_tool_value(val: serde_json::Value) -> serde_json::Value {
    sanitize_tool_value_with_key(val, None)
}

fn normalize_tool_args(raw: serde_json::Value) -> serde_json::Value {
    let normalized = match raw {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            let looks_json = (trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']'));
            if looks_json && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(trimmed) {
                parsed
            } else if trimmed.is_empty() {
                serde_json::json!({})
            } else {
                serde_json::json!({ "input": s })
            }
        }
        serde_json::Value::Null => serde_json::json!({}),
        other => other,
    };
    sanitize_tool_value(normalized)
}

fn parse_single_tool_json(raw_json: &str, prefer_args_key: bool) -> Option<ToolCall> {
    let val = serde_json::from_str::<serde_json::Value>(raw_json).ok()?;
    let name = val.get("name").and_then(|v| v.as_str())?.trim();
    if name.is_empty() {
        return None;
    }
    let raw_args = if prefer_args_key {
        val.get("args")
            .or_else(|| val.get("arguments"))
            .or_else(|| val.get("input"))
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}))
    } else {
        val.get("arguments")
            .or_else(|| val.get("args"))
            .or_else(|| val.get("input"))
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}))
    };
    Some(ToolCall {
        id: format!("call_{}", &Uuid::new_v4().simple().to_string()[..12]),
        name: name.to_owned(),
        arguments: normalize_tool_args(raw_args),
    })
}

/// Finds the earliest `<omni_call_{nonce}>` tag (6..=16 ASCII alphanumeric/underscore chars).
/// Returns `(tag_start, tag_end, matched_nonce)`.
fn find_omni_call_open_tag(s: &str) -> Option<(usize, usize, String)> {
    const PREFIX: &str = "<omni_call_";
    let mut offset = 0usize;
    while let Some(rel) = s[offset..].find(PREFIX) {
        let start = offset + rel;
        let nonce_start = start + PREFIX.len();
        if let Some(gt_rel) = s[nonce_start..].find('>') {
            let nonce_end = nonce_start + gt_rel;
            let cand = &s[nonce_start..nonce_end];
            if (4..=24).contains(&cand.len())
                && cand
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                return Some((start, nonce_end + 1, cand.to_owned()));
            }
        }
        offset = nonce_start;
    }
    None
}

fn strip_dangling_omni_call_tags(s: &str) -> String {
    let mut out = s.to_owned();
    // Strip any dangling/truncated `<omni_call_...` without a closing `>` (e.g. `<omni_call_4c3e1` at EOF)
    while let Some(pos) = out.find("<omni_call_") {
        if let Some(gt_rel) = out[pos..].find('>') {
            let after_gt = pos + gt_rel + 1;
            if out[after_gt..].trim().is_empty() {
                out.truncate(pos);
                break;
            }
            out.replace_range(pos..after_gt, "");
        } else {
            out.truncate(pos);
            break;
        }
    }
    // Strip any orphan `</omni_call_...>` closing tags
    while let Some(pos) = out.find("</omni_call_") {
        if let Some(gt_rel) = out[pos..].find('>') {
            out.replace_range(pos..pos + gt_rel + 1, "");
        } else {
            out.truncate(pos);
            break;
        }
    }
    out
}

/// Checks whether `s[pos..]` starts with `[Tool result for <non-empty>]:` and returns
/// the byte index right after `]:` (plus any immediate horizontal spaces).
fn match_tool_result_header(s: &str, pos: usize) -> Option<usize> {
    const PREFIX: &str = "[Tool result for ";
    let rest = s.get(pos..)?.strip_prefix(PREFIX)?;
    let close_rel = rest.find("]:")?;
    if close_rel == 0 || close_rel > 160 || rest[..close_rel].contains('\n') {
        return None;
    }
    let mut after = pos + PREFIX.len() + close_rel + 2;
    while matches!(s.as_bytes().get(after), Some(b' ' | b'\t')) {
        after += 1;
    }
    Some(after)
}

/// Checks whether `s[pos..]` starts with `[Assistant]:` and returns the byte index right after
/// it (plus any immediate horizontal spaces).
fn match_assistant_marker(s: &str, pos: usize) -> Option<usize> {
    const MARKER: &str = "[Assistant]:";
    if !s.get(pos..)?.starts_with(MARKER) {
        return None;
    }
    let mut after = pos + MARKER.len();
    while matches!(s.as_bytes().get(after), Some(b' ' | b'\t')) {
        after += 1;
    }
    Some(after)
}

/// Given `body_start` immediately after `[Tool result for ...]: `, finds the end byte offset
/// of the echoed tool result payload.
fn find_echoed_tool_result_end(s: &str, body_start: usize) -> usize {
    let rest = &s[body_start..];
    if rest.starts_with('{')
        && let Some(js_end) = find_balanced_json_object(s, body_start)
    {
        let mut end = js_end;
        while matches!(s.as_bytes().get(end), Some(b' ' | b'\t')) {
            end += 1;
        }
        return end;
    }
    // Non-JSON payload: terminate at the earliest next transcript marker, tool tag, or blank line.
    let mut best = s.len();
    for needle in ["[Tool result for ", "[Assistant]:", "<omni_call_", "\n\n"] {
        if let Some(rel) = rest.find(needle) {
            best = best.min(body_start + rel);
        }
    }
    if best == s.len()
        && let Some(nl) = rest.find('\n')
    {
        best = body_start + nl + 1;
    }
    best
}

fn normalize_ws_key(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Strips echoed transcript markers (`[Tool result for ...]: ...` and `[Assistant]: `) that
/// Gemini Web occasionally hallucinates/echoes in long multi-turn tool sessions, while leaving
/// fenced code blocks untouched. When transcript echoes are stripped, also collapses adjacent
/// duplicated assistant paragraphs produced by the echo loop.
pub fn strip_echoed_transcript_blocks(text: &str) -> String {
    if !text.contains("[Tool result for ") && !text.contains("[Assistant]:") {
        return text.to_owned();
    }

    let mut segments: Vec<String> = Vec::new();
    let mut cur = String::with_capacity(text.len());
    let mut cursor = 0usize;
    let mut in_fence = false;
    let mut stripped_any = false;
    let mut after_stripped_echo = false;

    while cursor < text.len() {
        let rest = &text[cursor..];
        let at_line_start = cursor == 0 || text.as_bytes()[cursor - 1] == b'\n';

        // Track fenced markdown code blocks so legitimate code examples are never modified.
        if rest.starts_with("```") {
            let line_end = rest.find('\n').map(|o| cursor + o + 1).unwrap_or(text.len());
            cur.push_str(&text[cursor..line_end]);
            in_fence = !in_fence;
            cursor = line_end;
            after_stripped_echo = false;
            continue;
        }

        if !in_fence {
            if let Some(body_start) = match_tool_result_header(text, cursor) {
                if !cur.trim().is_empty() {
                    segments.push(std::mem::take(&mut cur));
                } else {
                    cur.clear();
                }
                cursor = find_echoed_tool_result_end(text, body_start);
                stripped_any = true;
                after_stripped_echo = true;
                continue;
            }
            if (at_line_start || after_stripped_echo)
                && let Some(after_asst) = match_assistant_marker(text, cursor)
            {
                if !cur.trim().is_empty() {
                    segments.push(std::mem::take(&mut cur));
                } else {
                    cur.clear();
                }
                cursor = after_asst;
                stripped_any = true;
                after_stripped_echo = false;
                continue;
            }
        }

        let ch = rest.chars().next().unwrap();
        cur.push(ch);
        cursor += ch.len_utf8();
        if !ch.is_whitespace() {
            after_stripped_echo = false;
        }
    }

    if !cur.trim().is_empty() || (!stripped_any && !cur.is_empty()) {
        segments.push(cur);
    }

    if !stripped_any {
        return text.to_owned();
    }

    // Deduplicate consecutive repeated assistant blocks that were split by echoed tool results.
    let mut deduped: Vec<String> = Vec::with_capacity(segments.len());
    let mut prev_key = String::new();
    for seg in segments {
        let trimmed = seg.trim();
        if trimmed.is_empty() {
            continue;
        }
        let key = normalize_ws_key(trimmed);
        if key.chars().count() >= 24 && key == prev_key {
            continue;
        }
        // Also handle case where the echoed repeat is a prefix of the next segment
        // (e.g. "Now let's edit ...\nLet's apply this edit now.").
        if prev_key.chars().count() >= 24
            && trimmed.len() > prev_key.len()
            && let Some(prev_seg) = deduped.last()
            && let Some(after_dup) = trimmed.strip_prefix(prev_seg.trim())
        {
            let tail = after_dup.trim();
            if !tail.is_empty() {
                prev_key = normalize_ws_key(tail);
                deduped.push(tail.to_owned());
            }
            continue;
        }
        prev_key = key;
        deduped.push(trimmed.to_owned());
    }

    deduped.join("\n\n")
}

pub fn parse_nonce_tool_calls(text: &str, nonce: &str) -> (String, Vec<ToolCall>) {
    let stripped = strip_builtin_code_exec_tail(text);
    if nonce.trim().is_empty() && !stripped.contains("<omni_call_") {
        let (clean, calls) = parse_tool_calls(&stripped);
        return (strip_echoed_transcript_blocks(&clean), calls);
    }
    let mut calls = Vec::new();
    let mut clean = String::with_capacity(stripped.len());
    let mut cursor = 0usize;

    while let Some((rel_start, rel_end, matched_nonce)) = find_omni_call_open_tag(&stripped[cursor..])
    {
        let tag_start = cursor + rel_start;
        let body_start = cursor + rel_end;
        let close_tag = format!("</omni_call_{matched_nonce}>");
        if let Some(js_rel) = stripped[body_start..].find('{') {
            let js_start = body_start + js_rel;
            if is_ws_or_fence_open(&stripped[body_start..js_start]) {
                if let Some(js_end) = find_balanced_json_object(&stripped, js_start)
                    && let Some(tc) = parse_single_tool_json(&stripped[js_start..js_end], false)
                {
                    let rest = &stripped[js_end..];
                    if let Some(close_rel) = rest.find(&close_tag)
                        && is_ws_or_fence_close(&rest[..close_rel])
                    {
                        calls.push(tc);
                        clean.push_str(&stripped[cursor..tag_start]);
                        cursor = js_end + close_rel + close_tag.len();
                        continue;
                    }
                    // Recover valid balanced JSON if closing tag used a slightly different nonce
                    if let Some(any_close_rel) = rest.find("</omni_call_")
                        && is_ws_or_fence_close(&rest[..any_close_rel])
                        && let Some(gt_rel) = rest[any_close_rel..].find('>')
                    {
                        calls.push(tc);
                        clean.push_str(&stripped[cursor..tag_start]);
                        cursor = js_end + any_close_rel + gt_rel + 1;
                        continue;
                    }
                    // Recover valid balanced JSON if followed directly by another `<omni_call_`
                    if let Some(next_open_rel) = rest.find("<omni_call_")
                        && is_ws_or_fence_close(&rest[..next_open_rel])
                    {
                        calls.push(tc);
                        clean.push_str(&stripped[cursor..tag_start]);
                        cursor = js_end + next_open_rel;
                        continue;
                    }
                    // Complete valid JSON at EOF even if closing tag was truncated
                    if is_ws_or_fence_close(rest) {
                        calls.push(tc);
                        clean.push_str(&stripped[cursor..tag_start]);
                        cursor = stripped.len();
                        break;
                    }
                }
                // Truncated mid-JSON <omni_call_...> block at EOF: strip it completely so raw
                // tool-call JSON NEVER leaks into user-facing chat bubbles.
                clean.push_str(&stripped[cursor..tag_start]);
                cursor = stripped.len();
                break;
            }
        }
        // Unclosed/empty <omni_call_...> at EOF: strip without leaking
        if stripped[body_start..].trim().is_empty() {
            clean.push_str(&stripped[cursor..tag_start]);
            cursor = stripped.len();
            break;
        }
        clean.push_str(&stripped[cursor..tag_start]);
        cursor = body_start;
    }

    clean.push_str(&stripped[cursor..]);
    let clean = strip_dangling_omni_call_tags(&clean);
    let clean = strip_echoed_transcript_blocks(&clean);
    let trimmed_clean = clean.trim().to_owned();
    if calls.is_empty() {
        // Fallback if upstream emitted legacy fenced tool_call despite nonce instruction
        let (legacy_clean, legacy_calls) = parse_tool_calls(&trimmed_clean);
        if !legacy_calls.is_empty() {
            return (strip_echoed_transcript_blocks(&legacy_clean), legacy_calls);
        }
    }
    (trimmed_clean, calls)
}

pub fn detect_tool_drift(
    raw_text: &str,
    clean_text: &str,
    calls: &[ToolCall],
    tools_present: bool,
    tool_choice: Option<&ToolChoice>,
    nonce: Option<&str>,
) -> Option<&'static str> {
    if raw_text.contains("?code_reference") || raw_text.contains("?code_stdout") {
        return Some("code_exec_trap");
    }
    if has_scrubbed_invalid_url(calls) {
        return Some("invalid_url_scrubbed");
    }
    let has_tool_marker = nonce
        .filter(|s| !s.is_empty())
        .is_some_and(|n| raw_text.contains(&format!("<omni_call_{n}")))
        || raw_text.contains("```tool_call");
    if calls.is_empty() && has_tool_marker {
        return Some("malformed_tool_json");
    }
    if tools_present
        && calls.is_empty()
        && crate::graphql_chat::is_tool_refusal_response(clean_text)
    {
        return Some("tool_refusal");
    }
    if tools_present
        && matches!(
            tool_choice,
            Some(ToolChoice::Required | ToolChoice::Named(_))
        )
        && calls.is_empty()
        && clean_text.trim().is_empty()
    {
        return Some("empty_tool_turn");
    }
    None
}

pub fn build_drift_recovery_prompt(
    original_prompt: &str,
    reason: &str,
    nonce: Option<&str>,
) -> String {
    if reason == "empty_output" {
        return format!(
            "{original_prompt}\n\n[System correction - previous attempt returned empty visible output]: Respond directly with a clear, non-empty answer. Do NOT leave your reply empty or echo `[Assistant]:` / `[Tool result for ...]:` transcript lines."
        );
    }
    if reason == "tool_refusal" {
        let format_hint = if let Some(n) = nonce.filter(|s| !s.is_empty()) {
            format!(
                "Emit the required tool call immediately using:\n<omni_call_{n}>\n```json\n{{\"name\":\"tool_name\",\"arguments\":{{...}}}}\n```\n</omni_call_{n}>"
            )
        } else {
            "Emit the required tool call immediately using ```tool_call\n{\"name\":\"tool_name\",\"arguments\":{...}}\n```.".to_owned()
        };
        return format!(
            "{original_prompt}\n\n[System correction - previous attempt wrongly refused local tool execution]: You do NOT execute commands directly; you are connected to the user's authorized local desktop application which parses your tool call JSON, executes it locally on their PC, and returns the real result. Do NOT say you lack access to local files or terminals. {format_hint}"
        );
    }
    if reason == "invalid_url_scrubbed" {
        let format_hint = if let Some(n) = nonce.filter(|s| !s.is_empty()) {
            format!(
                "Wrap the strict JSON inside a ```json ... ``` code fence INSIDE <omni_call_{n}>...</omni_call_{n}> so filenames like `.rs`/`.py`/`.md` are never rewritten to `[invalid URL]`."
            )
        } else {
            "Wrap the tool JSON inside a ```tool_call ... ``` code fence so filenames like `.rs`/`.py`/`.md` are never rewritten to `[invalid URL]`.".to_owned()
        };
        return format!(
            "{original_prompt}\n\n[System correction - previous tool call had a filename/URL replaced with `[invalid URL]`]: Re-emit the tool call cleanly with exact paths/commands. {format_hint}"
        );
    }
    let format_hint = if let Some(n) = nonce.filter(|s| !s.is_empty()) {
        format!(
            "Output ONLY valid <omni_call_{n}>\n```json\n{{\"name\":\"...\",\"arguments\":{{...}}}}\n```\n</omni_call_{n}> XML tag(s) with strict JSON (or a direct non-empty text answer if no tool is needed)."
        )
    } else {
        "Output ONLY valid ```tool_call\n{\"name\":\"...\",\"arguments\":{...}}\n``` block(s) with strict JSON (or a direct non-empty text answer if no tool is needed).".to_owned()
    };
    format!(
        "{original_prompt}\n\n[System correction - previous attempt triggered {reason}]: Do NOT use built-in code execution, malformed JSON, empty output, or echoed `[Tool result for ...]` lines. {format_hint}"
    )
}

/// Zero-leak incremental streaming parser for `<omni_call_{nonce}>...</omni_call_{nonce}>` blocks,
/// built-in `?code_reference` trap suppression, and echoed `[Tool result for ...]` / `[Assistant]:`
/// transcript suppression.
pub struct NonceStreamingToolParser {
    buf: String,
    nonce: String,
    active_open_len: usize,
    active_close_tag: String,
    in_tool_block: bool,
    in_code_ref_trap: bool,
    in_markdown_fence: bool,
    in_echoed_tool_result: bool,
    at_line_start: bool,
    just_stripped_echo: bool,
    saw_tool_marker: bool,
    saw_code_ref_trap: bool,
    emitted_calls_count: usize,
}

impl NonceStreamingToolParser {
    pub fn new(nonce: impl Into<String>) -> Self {
        Self {
            buf: String::new(),
            nonce: nonce.into(),
            active_open_len: 0,
            active_close_tag: String::new(),
            in_tool_block: false,
            in_code_ref_trap: false,
            in_markdown_fence: false,
            in_echoed_tool_result: false,
            at_line_start: true,
            just_stripped_echo: false,
            saw_tool_marker: false,
            saw_code_ref_trap: false,
            emitted_calls_count: 0,
        }
    }

    pub fn saw_tool_marker(&self) -> bool {
        self.saw_tool_marker
    }

    pub fn saw_code_ref_trap(&self) -> bool {
        self.saw_code_ref_trap
    }

    fn record_emitted_prose(&mut self, prose_out: &mut String, s: &str) {
        if s.is_empty() {
            return;
        }
        prose_out.push_str(s);
        self.at_line_start = s.ends_with('\n');
        if !s.trim().is_empty() {
            self.just_stripped_echo = false;
        }
    }

    pub fn push(&mut self, delta: &str) -> (String, Vec<ToolCall>) {
        self.buf.push_str(delta);
        let mut prose_out = String::new();
        let mut calls_out = Vec::new();
        const GENERIC_OPEN_PREFIX: &str = "<omni_call_";
        const TOOL_RESULT_PREFIX: &str = "[Tool result for ";
        const ASSISTANT_PREFIX: &str = "[Assistant]:";

        loop {
            if self.in_code_ref_trap {
                if let Some(close_rel) = self.buf.find("```") {
                    let mut drain_to = close_rel + 3;
                    if self.buf.as_bytes().get(drain_to) == Some(&b'\n') {
                        drain_to += 1;
                    }
                    self.buf.drain(..drain_to);
                    self.in_code_ref_trap = false;
                    self.at_line_start = true;
                    continue;
                }
                // Still buffering trapped code_reference block; retain tail for closing ```
                if self.buf.len() > 16 {
                    let keep = 8;
                    let mut cut = self.buf.len() - keep;
                    while cut > 0 && !self.buf.is_char_boundary(cut) {
                        cut -= 1;
                    }
                    self.buf.drain(..cut);
                }
                break;
            }

            if self.in_echoed_tool_result {
                // Consume echoed `[Tool result for ...]: ` payload without emitting to client.
                let trimmed_start_ws = self.buf.len() - self.buf.trim_start_matches([' ', '\t']).len();
                if trimmed_start_ws > 0 {
                    self.buf.drain(..trimmed_start_ws);
                }
                if self.buf.is_empty() {
                    break;
                }
                if self.buf.starts_with('{') {
                    if let Some(js_end) = find_balanced_json_object(&self.buf, 0) {
                        let mut end = js_end;
                        while matches!(self.buf.as_bytes().get(end), Some(b' ' | b'\t')) {
                            end += 1;
                        }
                        self.buf.drain(..end);
                        self.in_echoed_tool_result = false;
                        self.just_stripped_echo = true;
                        continue;
                    }
                    // Wait for closing `}` unless buffer grows absurdly large without closing.
                    if self.buf.len() > 65_536 {
                        self.buf.clear();
                        self.in_echoed_tool_result = false;
                        self.just_stripped_echo = true;
                    }
                    break;
                }
                let mut end_opt: Option<usize> = None;
                for needle in [TOOL_RESULT_PREFIX, ASSISTANT_PREFIX, GENERIC_OPEN_PREFIX, "\n\n"] {
                    if let Some(pos) = self.buf.find(needle) {
                        end_opt = Some(end_opt.map_or(pos, |cur| cur.min(pos)));
                    }
                }
                if let Some(end_pos) = end_opt {
                    let drain_to = if self.buf[end_pos..].starts_with("\n\n") {
                        end_pos + 2
                    } else {
                        end_pos
                    };
                    self.buf.drain(..drain_to);
                    self.in_echoed_tool_result = false;
                    self.just_stripped_echo = true;
                    continue;
                }
                if let Some(nl) = self.buf.find('\n') {
                    self.buf.drain(..=nl);
                    self.in_echoed_tool_result = false;
                    self.at_line_start = true;
                    self.just_stripped_echo = true;
                    continue;
                }
                break;
            }

            if self.in_tool_block {
                if self.buf.len() >= self.active_open_len
                    && let Some(js_rel) = self.buf[self.active_open_len..].find('{')
                {
                    let js_start = self.active_open_len + js_rel;
                    if is_ws_or_fence_open(&self.buf[self.active_open_len..js_start])
                        && let Some(js_end) = find_balanced_json_object(&self.buf, js_start)
                    {
                        let rest = &self.buf[js_end..];
                        if let Some(close_rel) = rest.find(&self.active_close_tag)
                            && is_ws_or_fence_close(&rest[..close_rel])
                        {
                            if let Some(tc) =
                                parse_single_tool_json(&self.buf[js_start..js_end], false)
                            {
                                self.emitted_calls_count += 1;
                                calls_out.push(tc);
                            }
                            let end_idx = js_end + close_rel + self.active_close_tag.len();
                            self.buf.drain(..end_idx);
                            self.in_tool_block = false;
                            self.active_open_len = 0;
                            self.active_close_tag.clear();
                            continue;
                        }
                        // Recover if closing tag mutated nonce or another `<omni_call_` starts immediately.
                        if let Some(any_close_rel) = rest.find("</omni_call_")
                            && is_ws_or_fence_close(&rest[..any_close_rel])
                            && let Some(gt_rel) = rest[any_close_rel..].find('>')
                        {
                            if let Some(tc) =
                                parse_single_tool_json(&self.buf[js_start..js_end], false)
                            {
                                self.emitted_calls_count += 1;
                                calls_out.push(tc);
                            }
                            let end_idx = js_end + any_close_rel + gt_rel + 1;
                            self.buf.drain(..end_idx);
                            self.in_tool_block = false;
                            self.active_open_len = 0;
                            self.active_close_tag.clear();
                            continue;
                        }
                        if let Some(next_open_rel) = rest.find(GENERIC_OPEN_PREFIX)
                            && is_ws_or_fence_close(&rest[..next_open_rel])
                        {
                            if let Some(tc) =
                                parse_single_tool_json(&self.buf[js_start..js_end], false)
                            {
                                self.emitted_calls_count += 1;
                                calls_out.push(tc);
                            }
                            let end_idx = js_end + next_open_rel;
                            self.buf.drain(..end_idx);
                            self.in_tool_block = false;
                            self.active_open_len = 0;
                            self.active_close_tag.clear();
                            continue;
                        }
                    }
                }
                // Wait for more bytes to complete the JSON object + closing tag
                break;
            }

            // Strip leading `[Assistant]: ` at line start or right after a stripped tool-result echo
            if !self.in_markdown_fence && (self.at_line_start || self.just_stripped_echo) {
                if let Some(after_asst) = match_assistant_marker(&self.buf, 0) {
                    self.buf.drain(..after_asst);
                    self.just_stripped_echo = true;
                    continue;
                }
                if !self.buf.is_empty() && ASSISTANT_PREFIX.starts_with(self.buf.as_str()) {
                    break;
                }
            }

            // Look for earliest special marker: `<omni_call_{hex}>`, ```` ``` ````, or echoed transcript markers
            let tag_match = find_omni_call_open_tag(&self.buf);
            let partial_tag_pos = if tag_match.is_none() {
                self.buf.find(GENERIC_OPEN_PREFIX)
            } else {
                None
            };
            let fence_pos = self.buf.find("```");
            let echo_tool_pos = if !self.in_markdown_fence {
                self.buf.find(TOOL_RESULT_PREFIX)
            } else {
                None
            };
            let echo_asst_pos = if !self.in_markdown_fence {
                self.buf
                    .find("\n[Assistant]:")
                    .map(|p| p + 1)
                    .or_else(|| {
                        if self.at_line_start || self.just_stripped_echo {
                            self.buf.find(ASSISTANT_PREFIX)
                        } else {
                            None
                        }
                    })
            } else {
                None
            };

            let earliest_other = [fence_pos, echo_tool_pos, echo_asst_pos]
                .into_iter()
                .flatten()
                .min();

            if let Some((tp, tend, matched_nonce)) = tag_match
                && earliest_other.is_none_or(|op| tp <= op)
            {
                if tp > 0 {
                    let prefix = self.buf[..tp].to_owned();
                    self.buf.drain(..tp);
                    self.record_emitted_prose(&mut prose_out, &prefix);
                }
                self.saw_tool_marker = true;
                self.active_open_len = tend - tp;
                self.active_close_tag = format!("</omni_call_{matched_nonce}>");
                self.in_tool_block = true;
                continue;
            }

            if let Some(ptp) = partial_tag_pos
                && earliest_other.is_none_or(|op| ptp <= op)
            {
                // Incomplete `<omni_call_...` without `>` yet: emit safe prose before it and wait
                if ptp > 0 {
                    let prefix = self.buf[..ptp].to_owned();
                    self.buf.drain(..ptp);
                    self.record_emitted_prose(&mut prose_out, &prefix);
                }
                self.saw_tool_marker = true;
                break;
            }

            if let Some(etp) = echo_tool_pos
                && fence_pos.is_none_or(|fp| etp < fp)
                && echo_asst_pos.is_none_or(|ap| etp <= ap)
            {
                if etp > 0 {
                    let prefix = self.buf[..etp].to_owned();
                    self.buf.drain(..etp);
                    self.record_emitted_prose(&mut prose_out, &prefix);
                    continue;
                }
                if let Some(body_start) = match_tool_result_header(&self.buf, 0) {
                    self.buf.drain(..body_start);
                    self.in_echoed_tool_result = true;
                    continue;
                }
                // Wait if header `[Tool result for ...` hasn't closed `]:` yet (bounded to 180 bytes)
                if !self.buf.contains('\n') && self.buf.len() < 180 {
                    break;
                }
                // Not a valid header; emit `[Tool result for ` literally so we never stall.
                let lit = self.buf[..TOOL_RESULT_PREFIX.len()].to_owned();
                self.buf.drain(..TOOL_RESULT_PREFIX.len());
                self.record_emitted_prose(&mut prose_out, &lit);
                continue;
            }

            if let Some(eap) = echo_asst_pos
                && fence_pos.is_none_or(|fp| eap < fp)
            {
                if eap > 0 {
                    let prefix = self.buf[..eap].to_owned();
                    self.buf.drain(..eap);
                    self.record_emitted_prose(&mut prose_out, &prefix);
                    continue;
                }
                if let Some(after_asst) = match_assistant_marker(&self.buf, 0) {
                    self.buf.drain(..after_asst);
                    self.just_stripped_echo = true;
                    continue;
                }
            }

            if let Some(fp) = fence_pos {
                // Check if the fence line is complete so we know if it's `?code_reference` or normal markdown
                let after_fence = fp + 3;
                if let Some(nl_rel) = self.buf[after_fence..].find('\n') {
                    let header = &self.buf[after_fence..after_fence + nl_rel];
                    if !self.in_markdown_fence
                        && (header.contains("?code_reference") || header.contains("?code_stdout"))
                    {
                        if fp > 0 {
                            let prefix = self.buf[..fp].to_owned();
                            self.record_emitted_prose(&mut prose_out, &prefix);
                        }
                        self.buf.drain(..after_fence + nl_rel + 1);
                        self.in_code_ref_trap = true;
                        self.saw_code_ref_trap = true;
                        continue;
                    } else {
                        // Normal markdown code fence: safe to emit up through newline
                        let safe_end = after_fence + nl_rel + 1;
                        let chunk = self.buf[..safe_end].to_owned();
                        self.buf.drain(..safe_end);
                        self.in_markdown_fence = !self.in_markdown_fence;
                        self.record_emitted_prose(&mut prose_out, &chunk);
                        continue;
                    }
                } else {
                    // Fence header line incomplete: emit prose before ` ``` ` and wait for `\n`
                    if fp > 0 {
                        let prefix = self.buf[..fp].to_owned();
                        self.buf.drain(..fp);
                        self.record_emitted_prose(&mut prose_out, &prefix);
                    }
                    break;
                }
            }

            // Hold back any trailing prefix of `<omni_call_`, "```", or echoed transcript markers
            let hold_tag = trailing_fence_prefix_len(&self.buf, GENERIC_OPEN_PREFIX);
            let hold_fence = trailing_fence_prefix_len(&self.buf, "```");
            let hold_echo_tool = if !self.in_markdown_fence {
                trailing_fence_prefix_len(&self.buf, TOOL_RESULT_PREFIX)
            } else {
                0
            };
            let hold_echo_asst = if !self.in_markdown_fence {
                trailing_fence_prefix_len(&self.buf, "\n[Assistant]:").max(
                    if self.at_line_start || self.just_stripped_echo {
                        trailing_fence_prefix_len(&self.buf, ASSISTANT_PREFIX)
                    } else {
                        0
                    },
                )
            } else {
                0
            };
            let hold = hold_tag
                .max(hold_fence)
                .max(hold_echo_tool)
                .max(hold_echo_asst);
            let emit_len = self.buf.len().saturating_sub(hold);
            if emit_len > 0 {
                let chunk = self.buf[..emit_len].to_owned();
                self.buf.drain(..emit_len);
                self.record_emitted_prose(&mut prose_out, &chunk);
            }
            break;
        }

        (prose_out, calls_out)
    }

    pub fn finish(self) -> (String, Vec<ToolCall>) {
        let (prose, calls, _) = self.finish_with_diagnostics();
        (prose, calls)
    }

    /// Finalizes buffered streaming state and returns `(tail_prose, tail_calls, drift_reason)`.
    /// `drift_reason` is `Some("code_exec_trap" | "malformed_tool_json")` when a tool call or
    /// code-execution trap was dropped and zero tool calls were parsed across the whole stream.
    pub fn finish_with_diagnostics(self) -> (String, Vec<ToolCall>, Option<&'static str>) {
        if self.in_code_ref_trap {
            let reason = if self.emitted_calls_count == 0 {
                Some("code_exec_trap")
            } else {
                None
            };
            return (String::new(), Vec::new(), reason);
        }
        if self.in_echoed_tool_result {
            return (String::new(), Vec::new(), None);
        }
        let saw_marker = self.saw_tool_marker || self.buf.contains("<omni_call_");
        let saw_trap = self.saw_code_ref_trap;
        let prior_calls = self.emitted_calls_count;
        let (prose, calls) = parse_nonce_tool_calls(&self.buf, &self.nonce);
        let total_calls = prior_calls + calls.len();
        let drift_reason = if total_calls == 0 {
            if saw_trap {
                Some("code_exec_trap")
            } else if saw_marker {
                Some("malformed_tool_json")
            } else {
                None
            }
        } else {
            None
        };
        (prose, calls, drift_reason)
    }
}

pub fn parse_tool_calls(text: &str) -> (String, Vec<ToolCall>) {
    let stripped = strip_builtin_code_exec_tail(text);
    parse_fenced_blocks(&stripped, "tool_call", false)
}

pub fn parse_google_function_calls(text: &str) -> (String, Vec<ToolCall>) {
    let (mut clean, mut calls) = parse_fenced_blocks(text, "function_call", true);
    if calls.is_empty() {
        let trimmed = clean.trim();
        if let Some(start) = trimmed.find('{')
            && trimmed.starts_with("function_call")
            && let Some(end) = find_balanced_json_object(trimmed, start)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&trimmed[start..end])
            && let Some(name) = val.get("name").and_then(|v| v.as_str())
        {
            let args = val
                .get("args")
                .or_else(|| val.get("arguments"))
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            calls.push(ToolCall {
                id: format!("call_{}", &Uuid::new_v4().simple().to_string()[..8]),
                name: name.to_owned(),
                arguments: args,
            });
            clean = trimmed[end..].trim().to_owned();
        }
    }
    if calls.is_empty()
        && clean.trim().starts_with('{')
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(clean.trim())
        && let Some(name) = val.get("name").and_then(|v| v.as_str())
        && (val.get("args").is_some() || val.get("arguments").is_some())
    {
        let args = val
            .get("args")
            .or_else(|| val.get("arguments"))
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        calls.push(ToolCall {
            id: format!("call_{}", &Uuid::new_v4().simple().to_string()[..8]),
            name: name.to_owned(),
            arguments: args,
        });
        clean.clear();
    }
    (clean, calls)
}

/// Incremental streaming filter that emits plain prose immediately while holding potential
/// ` ```tool_call ` / ` ```function_call ` blocks until finalized.
pub struct StreamingToolFilter {
    buf: String,
    fence_tag: &'static str,
    prefer_args_key: bool,
    in_block: bool,
}

impl StreamingToolFilter {
    pub fn new(fence_tag: &'static str, prefer_args_key: bool) -> Self {
        Self {
            buf: String::new(),
            fence_tag,
            prefer_args_key,
            in_block: false,
        }
    }

    pub fn push(&mut self, delta: &str) -> String {
        self.buf.push_str(delta);
        if self.in_block {
            return String::new();
        }
        let needle = format!("```{tag}", tag = self.fence_tag);
        if let Some(pos) = self.buf.find(&needle) {
            let safe_prefix = self.buf[..pos].to_owned();
            self.buf.drain(..pos);
            self.in_block = true;
            return safe_prefix;
        }
        // Keep trailing backtick prefix in case a fence spans chunk boundaries
        let hold = trailing_fence_prefix_len(&self.buf, &needle);
        let emit_len = self.buf.len() - hold;
        if emit_len == 0 {
            return String::new();
        }
        let out = self.buf[..emit_len].to_owned();
        self.buf.drain(..emit_len);
        out
    }

    pub fn finish(self) -> (String, Vec<ToolCall>) {
        if self.fence_tag == "function_call" && self.prefer_args_key {
            parse_google_function_calls(&self.buf)
        } else {
            parse_tool_calls(&self.buf)
        }
    }
}

fn trailing_fence_prefix_len(buf: &str, needle: &str) -> usize {
    let max_check = buf.len().min(needle.len().saturating_sub(1));
    for len in (1..=max_check).rev() {
        if buf.is_char_boundary(buf.len() - len) && needle.starts_with(&buf[buf.len() - len..]) {
            return len;
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nested_backticks_inside_tool_call_json_arguments() {
        let raw = concat!(
            "Running write...\n",
            "```tool_call\n",
            "{\"name\": \"write_file\", \"arguments\": {\"path\": \"README.md\", \"content\": \"# Title\\n```rust\\nfn main() {}\\n```\"}}\n",
            "```\n",
            "Done."
        );
        let (clean, calls) = parse_tool_calls(raw);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "write_file");
        assert!(
            calls[0].arguments["content"]
                .as_str()
                .unwrap()
                .contains("```rust")
        );
        assert!(clean.contains("Running write..."));
        assert!(clean.contains("Done."));
    }

    #[test]
    fn test_streaming_tool_filter_emits_prose_incrementally() {
        let mut f = StreamingToolFilter::new("tool_call", false);
        let e1 = f.push("Hello world! ``");
        assert_eq!(e1, "Hello world! ");
        let e2 = f.push("`tool_call\n{\"name\":\"ping\",\"arguments\":{}}\n```");
        assert!(e2.is_empty());
        let (rem, calls) = f.finish();
        assert!(rem.is_empty());
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "ping");
    }

    #[test]
    fn test_nonce_streaming_tool_parser_zero_leak_byte_by_byte() {
        let nonce = "a1b2c3d4";
        let payload = concat!(
            "Checking files now. ",
            "<omni_call_a1b2c3d4>\n",
            "{\"name\":\"write_file\",\"arguments\":{\"path\":\"a.rs\",\"body\":\"```rust\\nfn a(){}\\n```\"}}\n",
            "</omni_call_a1b2c3d4>",
            "```python?code_reference\nprint('leak')\n```\n",
            "All set!"
        );
        let mut parser = NonceStreamingToolParser::new(nonce);
        let mut prose = String::new();
        let mut calls = Vec::new();
        for ch in payload.chars() {
            let mut s = [0u8; 4];
            let chunk = ch.encode_utf8(&mut s);
            let (p, c) = parser.push(chunk);
            prose.push_str(&p);
            calls.extend(c);
        }
        let (tail_p, tail_c) = parser.finish();
        prose.push_str(&tail_p);
        calls.extend(tail_c);

        assert!(!prose.contains("<omni_call_"));
        assert!(!prose.contains("code_reference"));
        assert!(!prose.contains("print('leak')"));
        assert!(prose.contains("Checking files now."));
        assert!(prose.contains("All set!"));
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "write_file");
        assert!(
            calls[0].arguments["body"]
                .as_str()
                .unwrap()
                .contains("```rust")
        );
    }

    #[test]
    fn test_strip_builtin_code_exec_tail_and_drift_detection() {
        let trapped = "Here is text\n```python?code_reference\nimport os\n";
        assert_eq!(strip_builtin_code_exec_tail(trapped).trim(), "Here is text");

        assert_eq!(
            detect_tool_drift(trapped, "Here is text", &[], true, None, Some("deadbeef")),
            Some("code_exec_trap")
        );
        assert_eq!(
            detect_tool_drift(
                "<omni_call_deadbeef>{broken json</omni_call_deadbeef>",
                "",
                &[],
                true,
                None,
                Some("deadbeef"),
            ),
            Some("malformed_tool_json")
        );
        assert_eq!(
            detect_tool_drift(
                "",
                "",
                &[],
                true,
                Some(&ToolChoice::Required),
                Some("deadbeef"),
            ),
            Some("empty_tool_turn")
        );
        let recovery = build_drift_recovery_prompt("orig", "code_exec_trap", Some("deadbeef"));
        assert!(recovery.contains("<omni_call_deadbeef>"));
        assert!(recovery.contains("code_exec_trap"));
    }

    #[test]
    fn test_anthropic_messages_to_prompt_and_token_estimate() {
        let req = serde_json::json!({
            "model": "gemini-4-neon",
            "system": [{"type": "text", "text": "Be concise."}],
            "thinking": {"type": "enabled", "budget_tokens": 16000},
            "tools": [{
                "name": "read_file",
                "description": "Read a file",
                "input_schema": {"type": "object", "properties": {"path": {"type": "string"}}}
            }],
            "tool_choice": {"type": "tool", "name": "read_file"},
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "Read Cargo.toml"}]},
                {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "toolu_1", "name": "read_file", "input": {"path": "Cargo.toml"}}
                ]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "toolu_1", "content": "[package]"}
                ]}
            ]
        });
        let p = anthropic_messages_to_prompt(&req, Some("cafe1234"));
        assert!(p.has_tools);
        assert_eq!(p.thinking_effort_suffix, Some("-high"));
        assert!(p.prompt.contains("<omni_call_cafe1234>"));
        assert!(p.prompt.contains("[System instruction]: Be concise."));
        assert!(p.prompt.contains("[Tool result for toolu_1]: [package]"));
        assert!(p.prompt.contains("MUST call the tool \"read_file\""));
        assert!(estimate_tokens_local(&req) > 20);
    }

    #[test]
    fn test_lossless_compact_signatures_and_anti_double_encode() {
        let tools: Vec<ToolDef> = (0..30)
            .map(|i| ToolDef {
                name: format!("tool_{i}"),
                description: format!("Execute operation {i} with optional controls"),
                parameters: serde_json::json!({
                    "type": "object",
                    "properties": {
                        "command": {"type": "string"},
                        "mode": {"type": "string", "enum": ["replace", "patch", "write"]},
                        "timeout": {"type": "integer"}
                    },
                    "required": ["command"]
                }),
            })
            .collect();
        let sigs = format_compact_tool_signatures(&tools);
        assert!(sigs.contains("tool_0("));
        assert!(sigs.contains("command*:str"));
        assert!(sigs.contains("mode?:enum[replace|patch|write]"));
        assert!(sigs.contains("timeout?:int"));
        assert!(sigs.len() < 4500, "compact signatures should be concise, got {}", sigs.len());

        // Anti-double-encode: stringified JSON inside "arguments" must parse to JSON object
        let raw = r#"<omni_call_a1b2c3d4>{"name":"terminal","arguments":"{\"cmd\":\"ls -la\",\"timeout\":30}"}</omni_call_a1b2c3d4>"#;
        let (clean, calls) = parse_nonce_tool_calls(raw, "a1b2c3d4");
        assert!(clean.is_empty());
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "terminal");
        assert_eq!(calls[0].arguments["cmd"], "ls -la");
        assert_eq!(calls[0].arguments["timeout"], 30);

        // Role developer + tool_call_id resolution without explicit name
        let msgs = vec![
            serde_json::json!({"role": "developer", "content": "Follow Codex rules."}),
            serde_json::json!({"role": "user", "content": "Check git status"}),
            serde_json::json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{"id": "call_xyz", "type": "function", "function": {"name": "terminal", "arguments": "{\"cmd\":\"git status\"}"}}]
            }),
            serde_json::json!({"role": "tool", "tool_call_id": "call_xyz", "content": "On branch main"}),
        ];
        let (prompt, _) = messages_to_prompt_with_nonce(&msgs, None, None, Some("a1b2c3d4"));
        assert!(prompt.contains("[System instruction]: Follow Codex rules."));
        assert!(prompt.contains("[Tool result for terminal (call_xyz)]: On branch main"));

        // Structured JSON unwrapping
        assert_eq!(
            unwrap_json_response("```json\n{\"ok\":true,\"n\":3}\n```"),
            "{\"ok\":true,\"n\":3}"
        );
    }

    #[test]
    fn test_delinkify_markdown_urls_in_tool_args() {
        assert_eq!(
            delinkify_markdown_urls(
                r#"<svg xmlns="[http://www.w3.org/2000/svg](http://www.w3.org/2000/svg)">"#
            ),
            r#"<svg xmlns="http://www.w3.org/2000/svg">"#
        );
        assert_eq!(
            delinkify_markdown_urls(
                r#"<svg xmlns="http[http://www.w3.org/2000/svg](http://www.w3.org/2000/svg)">"#
            ),
            r#"<svg xmlns="http://www.w3.org/2000/svg">"#
        );
        assert_eq!(
            delinkify_markdown_urls(
                r#"<svg xmlns="[http://www.w3.org/20](http://www.w3.org/20)00/svg](http://www.w3.org/2000/svg)">"#
            ),
            r#"<svg xmlns="http://www.w3.org/2000/svg">"#
        );
        // Intentional human markdown links must remain untouched
        assert_eq!(
            delinkify_markdown_urls("See [Google Docs](https://google.com) for info"),
            "See [Google Docs](https://google.com) for info"
        );
    }

    #[test]
    fn test_truncated_omni_call_tag_never_leaks_on_finish() {
        let mut parser = NonceStreamingToolParser::new("deadbeef");
        let (p1, c1) = parser.push("Halo dunia\n<omni_call_4c3e1");
        let (p2, c2) = parser.finish();
        assert_eq!(format!("{p1}{p2}").trim(), "Halo dunia");
        assert!(c1.is_empty() && c2.is_empty());

        let mut parser2 = NonceStreamingToolParser::new("4c3e1a");
        let (q1, _) = parser2.push("<omni_call_4c3e1");
        let (q2, _) = parser2.finish();
        assert!(
            format!("{q1}{q2}").trim().is_empty(),
            "truncated <omni_call_ tag must never leak into chat UI"
        );

        let mut parser3 = NonceStreamingToolParser::new("4c3e1a");
        let _ = parser3.push("<omni_call_4c3e1a>{\"name\":\"edit_file\",\"arguments\":{\"path\":\"a.rs\"");
        let (r_prose, r_calls, r_drift) = parser3.finish_with_diagnostics();
        assert!(r_prose.trim().is_empty());
        assert!(r_calls.is_empty());
        assert_eq!(
            r_drift,
            Some("malformed_tool_json"),
            "truncated JSON inside <omni_call_> must signal malformed_tool_json for streaming recovery"
        );
    }

    #[test]
    fn test_strip_echoed_transcript_blocks_and_streaming_suppression() {
        let echoed = concat!(
            "[Assistant]: Now let's edit gateway.rs to insert the helper functions cleanly.\n",
            "[Tool result for edit_file (call_2cc654a1f8af)]: {\"output\":\"Command exited with code 0.\\nEdit applied successfully.\"} ",
            "[Tool result for run_command (call_e842c1a04a53)]: {\"output\":\"3541: #[cfg(test)]\"} ",
            "[Assistant]: Now let's edit gateway.rs to insert the helper functions cleanly.\n",
            "Let's apply this edit now."
        );

        // 1. Batch stripping + adjacent repeated assistant paragraph collapse
        let cleaned = strip_echoed_transcript_blocks(echoed);
        assert!(!cleaned.contains("[Tool result for "));
        assert!(!cleaned.contains("[Assistant]:"));
        assert!(!cleaned.contains("call_2cc654a1f8af"));
        assert_eq!(
            cleaned
                .matches("Now let's edit gateway.rs to insert the helper functions cleanly.")
                .count(),
            1
        );
        assert!(cleaned.contains("Let's apply this edit now."));

        // 2. Byte-by-byte streaming parser must never leak `[Tool result for ...]` or `[Assistant]:`
        let mut parser = NonceStreamingToolParser::new("deadbeef");
        let mut streamed = String::new();
        for ch in echoed.chars() {
            let mut b = [0u8; 4];
            let (p, _) = parser.push(ch.encode_utf8(&mut b));
            streamed.push_str(&p);
        }
        let (tail, _, drift) = parser.finish_with_diagnostics();
        streamed.push_str(&tail);
        assert!(drift.is_none());
        assert!(!streamed.contains("[Tool result for "));
        assert!(!streamed.contains("[Assistant]:"));
        assert!(!streamed.contains("call_2cc654a1f8af"));
        assert!(streamed.contains("Let's apply this edit now."));

        // 3. Fenced markdown code block mentioning `[Tool result for ...]` must remain untouched
        let code_example = "Example:\n```rust\nlet x = \"[Tool result for demo]: ok\";\n```\nDone.";
        assert_eq!(strip_echoed_transcript_blocks(code_example), code_example);
    }

    #[test]
    fn test_fenced_omni_call_and_invalid_url_scrub_defense() {
        let fenced = concat!(
            "Checking now.\n",
            "<omni_call_cafe1234>\n",
            "```json\n",
            "{\"name\":\"run_command\",\"arguments\":{\"CommandLine\":\"Select-String cdp_transport.rs\",\"toolSummary\":\"check [invalid URL] for image extraction\"}}\n",
            "```\n",
            "</omni_call_cafe1234>"
        );

        // 1. Streaming byte-by-byte parses fenced JSON inside <omni_call_...> with zero fence leak
        let mut parser = NonceStreamingToolParser::new("cafe1234");
        let mut prose = String::new();
        let mut calls = Vec::new();
        for ch in fenced.chars() {
            let mut b = [0u8; 4];
            let (p, c) = parser.push(ch.encode_utf8(&mut b));
            prose.push_str(&p);
            calls.extend(c);
        }
        let (tp, tc, drift) = parser.finish_with_diagnostics();
        prose.push_str(&tp);
        calls.extend(tc);

        assert!(drift.is_none());
        assert_eq!(prose.trim(), "Checking now.");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].name, "run_command");
        assert_eq!(
            calls[0].arguments["CommandLine"].as_str(),
            Some("Select-String cdp_transport.rs")
        );
        // Cosmetic `[invalid URL]` in toolSummary is cleaned gracefully
        assert_eq!(
            calls[0].arguments["toolSummary"].as_str(),
            Some("check file for image extraction")
        );
        assert!(!has_scrubbed_invalid_url(&calls));

        // 2. Functional `[invalid URL]` in Path/CommandLine MUST be flagged for automatic recovery
        let corrupted = vec![ToolCall {
            id: "call_1".to_owned(),
            name: "read_file".to_owned(),
            arguments: serde_json::json!({
                "Path": "C:/Dev/[invalid URL]",
                "toolSummary": "Read target"
            }),
        }];
        assert!(has_scrubbed_invalid_url(&corrupted));
        assert_eq!(
            detect_tool_drift("", "", &corrupted, true, None, Some("cafe1234")),
            Some("invalid_url_scrubbed")
        );
    }

    #[test]
    fn test_lossless_smart_tool_signatures_reasoning_replay_and_tool_refusal() {
        // 1. Nested objects (>6 props), parameter descriptions, and long tool rules (>110 chars) are preserved
        let rich_tools = vec![ToolDef {
            name: "edit_file".to_owned(),
            description: "Use this tool to edit an existing file. Rule 1: Target must match existing whitespace verbatim. Rule 2: Use Edits array for multiple separate replacements in one call. Rule 3: Never overlap edits.".to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "required": ["Path"],
                "properties": {
                    "Path": {"type": "string", "description": "Absolute path to target file"},
                    "Edits": {
                        "type": "array",
                        "description": "List of target/replacement pairs",
                        "items": {
                            "type": "object",
                            "required": ["Target", "Replacement"],
                            "properties": {
                                "Target": {"type": "string"},
                                "Replacement": {"type": "string"}
                            }
                        }
                    },
                    "Options": {
                        "type": "object",
                        "properties": {
                            "a": {"type": "string"}, "b": {"type": "string"},
                            "c": {"type": "string"}, "d": {"type": "string"},
                            "e": {"type": "string"}, "f": {"type": "string"},
                            "g": {"type": "string"}
                        }
                    }
                }
            }),
        }];
        let sigs = format_compact_tool_signatures(&rich_tools);
        assert!(sigs.contains("Rule 3: Never overlap edits."));
        assert!(sigs.contains("Absolute path to target file"));
        assert!(sigs.contains("Target*:str"));
        assert!(sigs.contains("g:str"), "objects with >6 properties must remain expanded");

        // 2. System instruction comes BEFORE tool protocol, and reasoning_content is replayed
        let msgs = vec![
            serde_json::json!({"role": "system", "content": "You are Antigravity."}),
            serde_json::json!({"role": "user", "content": "Fix bug in main.rs"}),
            serde_json::json!({
                "role": "assistant",
                "reasoning_content": "First inspect main.rs around line 42 to verify root cause.",
                "content": null,
                "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "edit_file", "arguments": "{\"Path\":\"main.rs\"}"}}]
            }),
            serde_json::json!({"role": "tool", "tool_call_id": "c1", "content": "ok"}),
        ];
        let (prompt, _) =
            messages_to_prompt_with_nonce(&msgs, Some(&rich_tools), None, Some("deadbeef"));
        let sys_pos = prompt.find("[System instruction]: You are Antigravity.").unwrap();
        let proto_pos = prompt.find("# Client-Executed Tool Protocol").unwrap();
        assert!(sys_pos < proto_pos, "system instruction must precede tool protocol");
        assert!(prompt.contains("<thought_summary>First inspect main.rs around line 42 to verify root cause.</thought_summary>"));

        // 3. Long Chat Mode tool refusals (>180 chars) in EN and ID trigger `tool_refusal` drift
        let long_id_refusal = "Maaf, sebagai model bahasa AI yang berjalan di web, saya tidak memiliki akses langsung ke sistem file lokal atau terminal di komputer Anda. Namun, saya bisa memberikan contoh perintah yang dapat Anda jalankan sendiri di PowerShell secara manual.";
        assert!(long_id_refusal.len() > 180);
        assert_eq!(
            detect_tool_drift(long_id_refusal, long_id_refusal, &[], true, None, Some("deadbeef")),
            Some("tool_refusal")
        );
        let recovery = build_drift_recovery_prompt("orig", "tool_refusal", Some("deadbeef"));
        assert!(recovery.contains("```json"));
        assert!(recovery.contains("<omni_call_deadbeef>"));

        // Legitimate answer with code fence must NOT be flagged as refusal
        let legit = "Saya tidak memiliki akses langsung ke repo remote, berikut patch untuk file lokal:\n```rust\nfn ok() {}\n```";
        assert_eq!(
            detect_tool_drift(legit, legit, &[], true, None, Some("deadbeef")),
            None
        );
    }
}
