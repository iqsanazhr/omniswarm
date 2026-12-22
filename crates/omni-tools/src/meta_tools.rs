use std::collections::HashMap;

use futures_util::future::join_all;
use omni_core::config::PolicyAction;
use omni_skills::{ToolSearchIndex, compact_tool_output};
use serde_json::{Value, json};

use crate::executor::{ToolExecResult, ToolExecutor};

pub const DEFAULT_MCP_COMPACT_THRESHOLD_BYTES: usize = 6144;
pub const BATCH_READ_COMPACT_THRESHOLD_BYTES: usize = 3072;

pub fn is_meta_tool(name: &str) -> bool {
    matches!(
        name,
        "omni_discover_tools"
            | "omni_call_readonly"
            | "omni_batch_read"
            | "omni_call_tool"
            | "omni_run_pipeline"
            | "omni_job_start"
            | "omni_job_status"
            | "omni_ctx_query"
            | "omni_skills_router"
    )
}

fn clean_schema_node(val: &mut Value) {
    let Some(obj) = val.as_object_mut() else {
        return;
    };
    obj.remove("$schema");
    obj.remove("$defs");
    obj.remove("definitions");
    obj.remove("additionalProperties");

    for key in ["anyOf", "oneOf"] {
        if let Some(arr) = obj.remove(key).and_then(|v| v.as_array().cloned()) {
            let picked = arr
                .into_iter()
                .find(|item| item.get("type").and_then(Value::as_str) != Some("null"));
            if let Some(p) = picked
                && let Some(pobj) = p.as_object()
            {
                for (k, v) in pobj {
                    obj.entry(k.clone()).or_insert_with(|| v.clone());
                }
            } else {
                obj.entry("type".to_owned()).or_insert_with(|| json!("string"));
            }
        }
    }

    if let Some(props) = obj.get_mut("properties").and_then(Value::as_object_mut) {
        for (_, v) in props.iter_mut() {
            clean_schema_node(v);
        }
    }
    if let Some(items) = obj.get_mut("items") {
        clean_schema_node(items);
    }
}

pub fn sanitize_mcp_schema(schema: Option<Value>) -> Value {
    let mut val = schema.unwrap_or_else(|| json!({"type": "object", "properties": {}}));
    clean_schema_node(&mut val);
    if let Some(obj) = val.as_object_mut()
        && !obj.contains_key("type")
    {
        obj.insert("type".to_owned(), json!("object"));
    }
    val
}

fn meta_entry(
    name: &str,
    description: &str,
    input_schema: Value,
    read_only: bool,
    destructive: bool,
    idempotent: bool,
    open_world: bool,
) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": input_schema,
        "annotations": {
            "title": name,
            "readOnlyHint": read_only,
            "destructiveHint": destructive,
            "idempotentHint": idempotent,
            "openWorldHint": open_world
        }
    })
}

pub fn meta_tool_specs() -> Vec<Value> {
    vec![
        meta_entry(
            "omni_discover_tools",
            "Search 400+ PC, file, git, browser, REA, and plugin tools by keyword. Returns matching tool names, read-only status, and parameter schemas.",
            json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Keyword or capability to search (e.g. 'read_file', 'rea inspect', 'git diff')"},
                    "limit": {"type": "integer", "description": "Max tools to return (1-20, default 8)"},
                    "include_schema": {"type": "boolean", "description": "Include parameter schemas (default true)"}
                },
                "required": ["query"]
            }),
            true,
            false,
            true,
            false,
        ),
        meta_entry(
            "omni_call_readonly",
            "Execute any single read-only tool (read_only_hint=true) without Write/Delete prompts. Fails closed if target tool can mutate state.",
            json!({
                "type": "object",
                "properties": {
                    "tool": {"type": "string", "description": "Exact tool name from omni_discover_tools"},
                    "arguments": {"type": "object", "description": "Tool arguments JSON object"}
                },
                "required": ["tool"]
            }),
            true,
            false,
            true,
            true,
        ),
        meta_entry(
            "omni_batch_read",
            "Run up to 15 read-only tool calls concurrently in a single turn. Ideal for reading multiple files, system info, and git status at once.",
            json!({
                "type": "object",
                "properties": {
                    "calls": {
                        "type": "array",
                        "description": "List of {tool, arguments} read-only calls (max 15)",
                        "items": {
                            "type": "object",
                            "properties": {
                                "tool": {"type": "string"},
                                "arguments": {"type": "object"}
                            },
                            "required": ["tool"]
                        }
                    }
                },
                "required": ["calls"]
            }),
            true,
            false,
            true,
            true,
        ),
        meta_entry(
            "omni_call_tool",
            "Execute any mutating, write, shell, or plugin tool discovered via omni_discover_tools (respects AccessScope, policy, and undo snapshots).",
            json!({
                "type": "object",
                "properties": {
                    "tool": {"type": "string", "description": "Exact tool name"},
                    "arguments": {"type": "object", "description": "Tool arguments JSON object"},
                    "approval_ticket": {"type": "string", "description": "Optional approval ticket for destructive tools"}
                },
                "required": ["tool"]
            }),
            false,
            true,
            false,
            true,
        ),
        meta_entry(
            "omni_run_pipeline",
            "Execute up to 12 sequential tool steps in 1 turn. Supports {{step_id.output}} interpolation between steps.",
            json!({
                "type": "object",
                "properties": {
                    "steps": {
                        "type": "array",
                        "description": "Ordered steps: {id?, tool, arguments?, on_error?: 'stop'|'continue'}",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {"type": "string"},
                                "tool": {"type": "string"},
                                "arguments": {"type": "object"},
                                "on_error": {"type": "string"}
                            },
                            "required": ["tool"]
                        }
                    }
                },
                "required": ["steps"]
            }),
            false,
            true,
            false,
            true,
        ),
        meta_entry(
            "omni_job_start",
            "Start a long-running shell command asynchronously in ProcessSupervisor and return job_id immediately (avoids 60s MCP timeout).",
            json!({
                "type": "object",
                "properties": {
                    "command": {"type": "string", "description": "Shell command to execute in background"},
                    "cwd": {"type": "string", "description": "Optional working directory"}
                },
                "required": ["command"]
            }),
            false,
            false,
            false,
            false,
        ),
        meta_entry(
            "omni_job_status",
            "Check background job status, exit code, and tail logs by job_id (or list all jobs when job_id is omitted).",
            json!({
                "type": "object",
                "properties": {
                    "job_id": {"type": "string", "description": "Job ID from omni_job_start"},
                    "tail_lines": {"type": "integer", "description": "Optional log tail line count"}
                }
            }),
            true,
            false,
            true,
            false,
        ),
        meta_entry(
            "omni_ctx_query",
            "Search or retrieve excerpts from a large compacted tool output stored in SQLite using its ref_id.",
            json!({
                "type": "object",
                "properties": {
                    "ref_id": {"type": "string", "description": "Reference ID (e.g. ctx_...) from compacted output"},
                    "query": {"type": "string", "description": "Search terms inside the stored output"},
                    "limit": {"type": "integer", "description": "Max snippets to return (default 5)"}
                },
                "required": ["ref_id", "query"]
            }),
            true,
            false,
            true,
            false,
        ),
        meta_entry(
            "omni_skills_router",
            "Search local SKILL.md instructions or load a full skill by name.",
            json!({
                "type": "object",
                "properties": {
                    "action": {"type": "string", "description": "'search' or 'load'"},
                    "query_or_name": {"type": "string", "description": "Search keywords or exact skill name"},
                    "limit": {"type": "integer", "description": "Max hits for search (default 8)"}
                },
                "required": ["action", "query_or_name"]
            }),
            true,
            false,
            true,
            false,
        ),
    ]
}

pub fn maybe_compact_mcp_output(
    executor: &ToolExecutor,
    source: &str,
    raw: String,
    threshold_bytes: usize,
) -> String {
    if raw.len() <= threshold_bytes {
        return raw;
    }
    if let Ok(db_g) = executor.db.lock()
        && let Ok(c) = compact_tool_output(&db_g, "mcp", source, &raw, threshold_bytes)
        && c.compacted
    {
        let ref_id = c.ref_id.unwrap_or_default();
        return format!(
            "{}\n\n[compacted {} bytes -> ref_id={ref_id}; query details with omni_ctx_query]",
            c.preview, c.raw_bytes
        );
    }
    raw
}

fn err_result(msg: impl Into<String>) -> ToolExecResult {
    ToolExecResult {
        ok: false,
        output: msg.into(),
        approval_ticket: None,
    }
}

fn interpolate_value(v: &Value, outputs: &HashMap<String, String>) -> Value {
    match v {
        Value::String(s) => {
            let mut out = s.clone();
            for (k, val) in outputs {
                let pat = format!("{{{{{k}.output}}}}");
                if out.contains(&pat) {
                    out = out.replace(&pat, val);
                }
            }
            Value::String(out)
        }
        Value::Array(arr) => {
            Value::Array(arr.iter().map(|i| interpolate_value(i, outputs)).collect())
        }
        Value::Object(map) => {
            let mut m = serde_json::Map::new();
            for (k, val) in map {
                m.insert(k.clone(), interpolate_value(val, outputs));
            }
            Value::Object(m)
        }
        other => other.clone(),
    }
}

pub async fn execute_meta_tool(
    executor: &ToolExecutor,
    name: &str,
    args: &Value,
) -> Option<ToolExecResult> {
    if !is_meta_tool(name) {
        return None;
    }

    let res = match name {
        "omni_discover_tools" => {
            let query = args.get("query").and_then(Value::as_str).unwrap_or("").trim();
            if query.is_empty() {
                return Some(err_result("ERROR: 'query' is required."));
            }
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(8)
                .clamp(1, 20) as usize;
            let include_schema = args
                .get("include_schema")
                .and_then(Value::as_bool)
                .unwrap_or(true);

            let cfg = executor.config.read().expect("cfg").clone();
            let all_allowed: Vec<_> = executor
                .registry
                .list_all()
                .into_iter()
                .filter(|t| executor.registry.effective_policy(&t.name, &cfg) != PolicyAction::Deny)
                .collect();
            let hits = ToolSearchIndex::search(&all_allowed, query, limit);
            let items: Vec<Value> = hits
                .into_iter()
                .map(|t| {
                    let mut obj = json!({
                        "name": t.name,
                        "category": t.category,
                        "read_only": t.read_only_hint,
                        "description": t.description,
                    });
                    if include_schema {
                        obj["input_schema"] = sanitize_mcp_schema(t.input_schema);
                    }
                    obj
                })
                .collect();
            ToolExecResult {
                ok: true,
                output: json!({
                    "total_allowed_tools": all_allowed.len(),
                    "matches": items,
                })
                .to_string(),
                approval_ticket: None,
            }
        }
        "omni_call_readonly" => {
            let target = args.get("tool").and_then(Value::as_str).unwrap_or("").trim();
            if target.is_empty() || is_meta_tool(target) {
                return Some(err_result(
                    "ERROR: 'tool' must name a non-meta read-only tool.",
                ));
            }
            let Some(spec) = executor.registry.get(target) else {
                return Some(err_result(format!("ERROR: Unknown tool '{target}'.")));
            };
            if !spec.read_only_hint {
                return Some(err_result(format!(
                    "ERROR: Tool '{target}' is NOT read-only (read_only_hint=false). Use omni_call_tool instead."
                )));
            }
            let t_args = args.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let mut r = Box::pin(executor.execute(target, &t_args, None)).await;
            r.output = maybe_compact_mcp_output(
                executor,
                target,
                r.output,
                DEFAULT_MCP_COMPACT_THRESHOLD_BYTES,
            );
            r
        }
        "omni_batch_read" => {
            let Some(calls) = args.get("calls").and_then(Value::as_array) else {
                return Some(err_result("ERROR: 'calls' array is required."));
            };
            if calls.is_empty() {
                return Some(err_result("ERROR: 'calls' array cannot be empty."));
            }
            if calls.len() > 15 {
                return Some(err_result("ERROR: 'calls' exceeds maximum of 15 items."));
            }

            let mut futs = Vec::with_capacity(calls.len());
            for call in calls {
                let target = call
                    .get("tool")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                let t_args = call.get("arguments").cloned().unwrap_or_else(|| json!({}));
                futs.push(async move {
                    if target.is_empty() || is_meta_tool(&target) {
                        return json!({
                            "tool": target,
                            "ok": false,
                            "output": "ERROR: invalid or meta target tool"
                        });
                    }
                    let Some(spec) = executor.registry.get(&target) else {
                        return json!({
                            "tool": target,
                            "ok": false,
                            "output": format!("ERROR: Unknown tool '{target}'")
                        });
                    };
                    if !spec.read_only_hint {
                        return json!({
                            "tool": target,
                            "ok": false,
                            "output": format!("ERROR: '{target}' is not read-only; refused by omni_batch_read")
                        });
                    }
                    let res = Box::pin(executor.execute(&target, &t_args, None)).await;
                    let out = maybe_compact_mcp_output(
                        executor,
                        &target,
                        res.output,
                        BATCH_READ_COMPACT_THRESHOLD_BYTES,
                    );
                    json!({
                        "tool": target,
                        "ok": res.ok,
                        "output": out,
                    })
                });
            }
            let results = join_all(futs).await;
            let all_ok = results
                .iter()
                .all(|r| r.get("ok").and_then(Value::as_bool) == Some(true));
            ToolExecResult {
                ok: all_ok,
                output: json!({ "results": results }).to_string(),
                approval_ticket: None,
            }
        }
        "omni_call_tool" => {
            let target = args.get("tool").and_then(Value::as_str).unwrap_or("").trim();
            if target.is_empty() || is_meta_tool(target) {
                return Some(err_result("ERROR: 'tool' must name a non-meta tool."));
            }
            let t_args = args.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let ticket = args
                .get("approval_ticket")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let mut r = Box::pin(executor.execute(target, &t_args, ticket.as_deref())).await;
            r.output = maybe_compact_mcp_output(
                executor,
                target,
                r.output,
                DEFAULT_MCP_COMPACT_THRESHOLD_BYTES,
            );
            r
        }
        "omni_run_pipeline" => {
            let Some(steps) = args.get("steps").and_then(Value::as_array) else {
                return Some(err_result("ERROR: 'steps' array is required."));
            };
            if steps.is_empty() {
                return Some(err_result("ERROR: 'steps' cannot be empty."));
            }
            if steps.len() > 12 {
                return Some(err_result("ERROR: 'steps' exceeds maximum of 12."));
            }
            let mut step_outputs: HashMap<String, String> = HashMap::new();
            let mut step_logs: Vec<Value> = Vec::new();
            let mut overall_ok = true;

            for (idx, step) in steps.iter().enumerate() {
                let sid = step
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("step_{}", idx + 1));
                let target = step
                    .get("tool")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                let on_error = step
                    .get("on_error")
                    .and_then(Value::as_str)
                    .unwrap_or("stop");
                if target.is_empty() || is_meta_tool(target) {
                    overall_ok = false;
                    step_logs.push(json!({"id": sid, "tool": target, "ok": false, "output": "ERROR: invalid target tool"}));
                    if on_error != "continue" {
                        break;
                    }
                    continue;
                }
                let raw_args = step.get("arguments").cloned().unwrap_or_else(|| json!({}));
                let resolved_args = interpolate_value(&raw_args, &step_outputs);
                let res = Box::pin(executor.execute(target, &resolved_args, None)).await;
                let compact_out = maybe_compact_mcp_output(
                    executor,
                    target,
                    res.output.clone(),
                    BATCH_READ_COMPACT_THRESHOLD_BYTES,
                );
                step_outputs.insert(sid.clone(), res.output);
                if !res.ok {
                    overall_ok = false;
                }
                step_logs.push(json!({
                    "id": sid,
                    "tool": target,
                    "ok": res.ok,
                    "output": compact_out,
                }));
                if !res.ok && on_error != "continue" {
                    break;
                }
            }
            ToolExecResult {
                ok: overall_ok,
                output: json!({ "ok": overall_ok, "steps": step_logs }).to_string(),
                approval_ticket: None,
            }
        }
        "omni_job_start" => {
            Box::pin(executor.execute("start_job", args, None)).await
        }
        "omni_job_status" => {
            let job_id = args
                .get("job_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(jid) = job_id {
                Box::pin(executor.execute("get_job_output", &json!({"job_id": jid}), None)).await
            } else {
                Box::pin(executor.execute("list_jobs", &json!({}), None)).await
            }
        }
        "omni_ctx_query" => Box::pin(executor.execute("ctx_query", args, None)).await,
        "omni_skills_router" => {
            let action = args
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or("search")
                .trim()
                .to_ascii_lowercase();
            let qn = args
                .get("query_or_name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if qn.is_empty() {
                return Some(err_result("ERROR: 'query_or_name' is required."));
            }
            if action == "load" {
                Box::pin(executor.execute("skill_load", &json!({"name": qn}), None)).await
            } else {
                let lim = args.get("limit").and_then(Value::as_u64).unwrap_or(8);
                Box::pin(executor.execute(
                    "skill_search",
                    &json!({"query": qn, "limit": lim}),
                    None,
                ))
                .await
            }
        }
        _ => return None,
    };

    Some(res)
}

#[cfg(test)]
mod tests {
    use super::*;
    use omni_core::config::OmniConfig;
    use omni_core::security::SecretScrubber;
    use omni_core::{OmniDb, ToolRegistry};
    use omni_egress::EgressPolicy;
    use omni_proc::ProcessSupervisor;
    use std::sync::{Arc, Mutex, RwLock};
    use tokio::sync::Mutex as AsyncMutex;

    fn make_test_executor(dir: &std::path::Path) -> ToolExecutor {
        let mut cfg = OmniConfig::default();
        cfg.security.access_scope.mode = omni_core::config::ScopeMode::Full;
        cfg.security.require_approval = false;
        let db = Arc::new(Mutex::new(OmniDb::open_in_memory().unwrap()));
        let reg = Arc::new(ToolRegistry::new());
        let sup = Arc::new(ProcessSupervisor::new(dir.join("logs")));
        let scr = Arc::new(RwLock::new(Arc::new(SecretScrubber::new(&[]))));
        let eg = Arc::new(EgressPolicy::default());
        let waiters = Arc::new(AsyncMutex::new(HashMap::new()));
        ToolExecutor::new(
            dir.to_path_buf(),
            Arc::new(RwLock::new(cfg)),
            db,
            reg,
            sup,
            scr,
            eg,
            waiters,
        )
    }

    #[test]
    fn test_meta_tool_specs_and_schema_sanitizer() {
        let specs = meta_tool_specs();
        assert_eq!(specs.len(), 9);
        for s in &specs {
            let txt = s.to_string();
            assert!(!txt.contains("$schema"));
            assert!(!txt.contains("$defs"));
            assert!(!txt.contains("oneOf"));
            assert!(!txt.contains("anyOf"));
        }

        let dirty = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "$defs": {"Foo": {"type": "string"}},
            "type": "object",
            "properties": {
                "x": {"anyOf": [{"type": "null"}, {"type": "integer"}]}
            }
        });
        let clean = sanitize_mcp_schema(Some(dirty));
        assert!(clean.get("$schema").is_none());
        assert!(clean.get("$defs").is_none());
        assert_eq!(clean.pointer("/properties/x/type"), Some(&json!("integer")));
    }

    #[tokio::test]
    async fn test_readonly_split_fail_closed_and_batch_and_pipeline() {
        let tmp = std::env::current_dir()
            .unwrap()
            .join("target")
            .join(format!("omni_meta_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&tmp).unwrap();
        let ex = make_test_executor(&tmp);

        // 1. Fail-closed on mutating tool
        let denied = execute_meta_tool(
            &ex,
            "omni_call_readonly",
            &json!({"tool": "write_file", "arguments": {"path": "a.txt", "content": "x"}}),
        )
        .await
        .unwrap();
        assert!(!denied.ok);
        assert!(denied.output.contains("NOT read-only"));

        // 2. Allowed on read-only tool
        let ok_ro = execute_meta_tool(
            &ex,
            "omni_call_readonly",
            &json!({"tool": "get_system_info", "arguments": {}}),
        )
        .await
        .unwrap();
        assert!(ok_ro.ok);

        // 3. Batch read executes read-only tools concurrently
        let batch = execute_meta_tool(
            &ex,
            "omni_batch_read",
            &json!({
                "calls": [
                    {"tool": "get_system_info", "arguments": {}},
                    {"tool": "list_directory", "arguments": {"path": tmp.to_string_lossy()}}
                ]
            }),
        )
        .await
        .unwrap();
        assert!(batch.ok, "batch failed: {}", batch.output);

        // 4. Pipeline interpolation
        let pipe = execute_meta_tool(
            &ex,
            "omni_run_pipeline",
            &json!({
                "steps": [
                    {"id": "s1", "tool": "get_system_info", "arguments": {}},
                    {"id": "s2", "tool": "write_file", "arguments": {"path": tmp.join("out.txt").to_string_lossy(), "content": "{{s1.output}}"}}
                ]
            }),
        )
        .await
        .unwrap();
        assert!(pipe.ok);
        let written = std::fs::read_to_string(tmp.join("out.txt")).unwrap();
        assert!(!written.is_empty());

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
