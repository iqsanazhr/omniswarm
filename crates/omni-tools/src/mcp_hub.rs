use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use omni_core::ToolRegistry;
use omni_core::config::OmniConfig;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::security::SecretScrubber;
use omni_core::tool_registry::ExternalToolInput;
use omni_proc::filter_subprocess_env;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalMcpServerCfg {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default = "default_transport")]
    pub transport: String,
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub enabled: bool,
}

fn default_transport() -> String {
    "stdio".to_owned()
}

struct PooledStdioSession {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl PooledStdioSession {
    async fn spawn(cfg: &ExternalMcpServerCfg) -> Result<Self, String> {
        let mut cmd = {
            #[cfg(windows)]
            {
                let low = cfg.command.to_ascii_lowercase();
                if low.ends_with(".cmd")
                    || low.ends_with(".bat")
                    || matches!(low.as_str(), "npx" | "npm" | "uvx" | "bunx")
                {
                    let mut c = Command::new("cmd");
                    c.arg("/c").arg(&cfg.command).args(&cfg.args);
                    c
                } else {
                    let mut c = Command::new(&cfg.command);
                    c.args(&cfg.args);
                    c
                }
            }
            #[cfg(not(windows))]
            {
                let mut c = Command::new(&cfg.command);
                c.args(&cfg.args);
                c
            }
        };
        cmd.env_clear()
            .envs(filter_subprocess_env(Some(&cfg.env)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        if let Some(ref d) = cfg.cwd
            && !d.trim().is_empty()
        {
            cmd.current_dir(d);
        }
        #[cfg(windows)]
        cmd.creation_flags(0x0800_0000);

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("Failed to spawn MCP server '{}': {e}", cfg.id))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "missing stdin".to_owned())?;
        let stdout = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| "missing stdout".to_owned())?,
        );
        let mut sess = Self {
            child,
            stdin,
            stdout,
            next_id: 1,
        };
        let init_fut = sess.rpc(
            "initialize",
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "gemini-omni", "version": omni_core::VERSION}
            }),
        );
        let _ = tokio::time::timeout(Duration::from_secs(20), init_fut)
            .await
            .map_err(|_| format!("MCP server '{}' initialize timed out", cfg.id))??;
        let _ = sess.notify("notifications/initialized", json!({})).await;
        Ok(sess)
    }

    async fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        let msg = json!({"jsonrpc": "2.0", "method": method, "params": params});
        let line = format!("{msg}\n");
        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        self.stdin.flush().await.map_err(|e| e.to_string())
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let line = format!("{req}\n");
        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        self.stdin.flush().await.map_err(|e| e.to_string())?;

        loop {
            let mut resp_line = String::new();
            let n = self
                .stdout
                .read_line(&mut resp_line)
                .await
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("MCP stdio EOF".to_owned());
            }
            if let Ok(val) = serde_json::from_str::<Value>(resp_line.trim())
                && val.get("id").and_then(Value::as_u64) == Some(id)
            {
                if let Some(err) = val.get("error") {
                    return Err(format!("MCP error: {err}"));
                }
                return Ok(val.get("result").cloned().unwrap_or(Value::Null));
            }
        }
    }
}

pub struct McpHub {
    config_file: PathBuf,
    pool: Mutex<HashMap<String, PooledStdioSession>>,
    http_client: reqwest::Client,
}

impl McpHub {
    pub fn new(base_dir: &Path) -> Self {
        Self {
            config_file: base_dir.join("mcp_servers.json"),
            pool: Mutex::new(HashMap::new()),
            http_client: reqwest::Client::builder()
                .no_proxy()
                .pool_max_idle_per_host(2)
                .pool_idle_timeout(Duration::from_secs(30))
                .build()
                .expect("reqwest client"),
        }
    }

    pub fn load_servers(&self) -> Vec<ExternalMcpServerCfg> {
        let Ok(raw) = std::fs::read_to_string(&self.config_file) else {
            return Vec::new();
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            return Vec::new();
        };
        val.get("servers")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default()
    }

    pub fn save_servers(
        &self,
        servers: &[ExternalMcpServerCfg],
        cfg: &OmniConfig,
    ) -> Result<(), String> {
        let payload = serde_json::to_string_pretty(&json!({"servers": servers}))
            .map_err(|e| e.to_string())?;
        atomic_write_text(
            &self.config_file,
            &payload,
            false,
            true,
            NewlineMode::Lf,
            cfg.server.max_write_bytes,
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub async fn sync_server(
        &self,
        srv: &ExternalMcpServerCfg,
        registry: &ToolRegistry,
    ) -> Result<usize, String> {
        if !srv.enabled {
            registry.set_external_enabled(&srv.id, false);
            self.close_server(&srv.id).await;
            return Ok(0);
        }
        let tools = self.list_server_tools(srv).await?;
        let count = tools.len();
        registry.register_external_tools(&srv.id, &tools);
        Ok(count)
    }

    pub async fn sync_registry(&self, registry: &ToolRegistry) {
        let servers = self.load_servers();
        for srv in servers {
            let _ = self.sync_server(&srv, registry).await;
        }
    }

    pub async fn close_server(&self, id: &str) {
        let mut guard = self.pool.lock().await;
        if let Some(mut sess) = guard.remove(id) {
            let _ = sess.child.kill().await;
        }
    }

    async fn list_server_tools(
        &self,
        srv: &ExternalMcpServerCfg,
    ) -> Result<Vec<ExternalToolInput>, String> {
        let res = if srv.transport == "stdio" {
            let mut guard = self.pool.lock().await;
            if !guard.contains_key(&srv.id) {
                let s = PooledStdioSession::spawn(srv).await?;
                guard.insert(srv.id.clone(), s);
            }
            let sess = guard.get_mut(&srv.id).unwrap();
            tokio::time::timeout(Duration::from_secs(20), sess.rpc("tools/list", json!({})))
                .await
                .map_err(|_| format!("MCP server '{}' tools/list timed out", srv.id))??
        } else {
            let mut req = self
                .http_client
                .post(&srv.url)
                .header("Accept", "application/json, text/event-stream")
                .json(&json!({
                    "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}
                }));
            for (k, v) in &srv.headers {
                req = req.header(k, v);
            }
            let resp = tokio::time::timeout(Duration::from_secs(20), req.send())
                .await
                .map_err(|_| format!("MCP HTTP '{}' timed out", srv.id))?
                .map_err(|e| e.to_string())?;
            let text = resp.text().await.map_err(|e| e.to_string())?;
            let val = parse_http_or_sse_json(&text)?;
            val.get("result").cloned().unwrap_or(Value::Null)
        };

        let tools = res
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(tools
            .into_iter()
            .filter_map(|t| {
                let name = t.get("name")?.as_str()?.to_owned();
                let description = t
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let explicit_ro = t
                    .pointer("/annotations/readOnlyHint")
                    .and_then(Value::as_bool);
                let destructive_hint = t
                    .pointer("/annotations/destructiveHint")
                    .and_then(Value::as_bool);
                let idempotent_hint = t
                    .pointer("/annotations/idempotentHint")
                    .and_then(Value::as_bool);
                let open_world_hint = t
                    .pointer("/annotations/openWorldHint")
                    .and_then(Value::as_bool);
                let read_only_hint = match explicit_ro {
                    Some(v) => v,
                    None => destructive_hint != Some(true) && infer_read_only_tool_name(&name),
                };
                let input_schema = t.get("inputSchema").cloned();
                Some(ExternalToolInput {
                    name,
                    description,
                    read_only_hint,
                    destructive_hint,
                    idempotent_hint,
                    open_world_hint,
                    input_schema,
                })
            })
            .collect())
    }

    pub async fn call_external(
        &self,
        prefixed_name: &str,
        args: &Value,
        scrubber: &SecretScrubber,
    ) -> Result<String, String> {
        let Some((sid, real_name)) = prefixed_name.split_once("__") else {
            return Err(format!("ERROR: Invalid external tool '{prefixed_name}'"));
        };
        let srv = self
            .load_servers()
            .into_iter()
            .find(|s| s.id == sid && s.enabled)
            .ok_or_else(|| format!("ERROR: External MCP server '{sid}' not found or disabled."))?;

        let res = if srv.transport == "stdio" {
            let mut guard = self.pool.lock().await;
            if !guard.contains_key(sid) {
                let s = PooledStdioSession::spawn(&srv).await?;
                guard.insert(sid.to_owned(), s);
            }
            let sess = guard.get_mut(sid).unwrap();
            match sess
                .rpc("tools/call", json!({"name": real_name, "arguments": args}))
                .await
            {
                Ok(v) => v,
                Err(_) => {
                    // Respawn once on broken pipe
                    guard.remove(sid);
                    let mut s = PooledStdioSession::spawn(&srv).await?;
                    let v = s
                        .rpc("tools/call", json!({"name": real_name, "arguments": args}))
                        .await?;
                    guard.insert(sid.to_owned(), s);
                    v
                }
            }
        } else {
            let mut req = self
                .http_client
                .post(&srv.url)
                .header("Accept", "application/json, text/event-stream")
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": real_name, "arguments": args}
                }));
            for (k, v) in &srv.headers {
                req = req.header(k, v);
            }
            let text = req
                .send()
                .await
                .map_err(|e| e.to_string())?
                .text()
                .await
                .map_err(|e| e.to_string())?;
            let val = parse_http_or_sse_json(&text)?;
            val.get("result").cloned().unwrap_or(Value::Null)
        };

        Ok(scrubber.sanitize(&res.to_string()))
    }
}

fn parse_http_or_sse_json(text: &str) -> Result<Value, String> {
    let trimmed = text.trim();
    if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
        return Ok(v);
    }
    for line in trimmed.lines() {
        let l = line.trim();
        if let Some(data) = l.strip_prefix("data:")
            && let Ok(v) = serde_json::from_str::<Value>(data.trim())
        {
            return Ok(v);
        }
    }
    Err(format!(
        "Invalid MCP HTTP response: {}",
        trimmed.chars().take(180).collect::<String>()
    ))
}

fn infer_read_only_tool_name(name: &str) -> bool {
    let n = name.trim().to_ascii_lowercase();
    if n.is_empty() {
        return false;
    }
    const MUTATING_TOKENS: &[&str] = &[
        "write", "edit", "create", "update", "delete", "remove", "push", "merge", "add_",
        "set_", "run_", "exec", "apply", "purge", "compress", "decompress", "fork", "log_",
        "record_", "commit", "patch", "install", "uninstall", "start_", "stop_", "kill",
        "close", "open_",
    ];
    if MUTATING_TOKENS.iter().any(|tok| n.contains(tok)) {
        return false;
    }
    const READ_PREFIXES: &[&str] = &[
        "get_", "list_", "search_", "read_", "precheck_", "find_", "show_", "describe_",
    ];
    if READ_PREFIXES.iter().any(|p| n.starts_with(p)) {
        return true;
    }
    matches!(
        n.as_str(),
        "batch_search"
            | "quick_outline"
            | "read_slices"
            | "ctx_search"
            | "ctx_stats"
            | "ctx_doctor"
            | "ctx_resume"
            | "current_project"
            | "acp_cache"
            | "acp_status"
            | "acp_read_original_image"
            | "rules"
            | "obligations_fallbacks"
            | "app_drift"
    )
}

#[cfg(test)]
mod tests {
    use super::infer_read_only_tool_name;

    #[test]
    fn test_infer_read_only_tool_name_is_conservative() {
        for ro in [
            "get_file_contents",
            "list_issues",
            "search_code",
            "quick_outline",
            "read_slices",
            "batch_search",
            "ctx_search",
            "ctx_stats",
            "precheck_file",
            "current_project",
            "rules",
        ] {
            assert!(infer_read_only_tool_name(ro), "expected read-only: {ro}");
        }
        for mutating in [
            "apply_edits",
            "run_checks",
            "ctx_execute",
            "ctx_purge",
            "create_or_update_file",
            "push_files",
            "log_issue",
            "record_fix",
            "add_decision",
            "compress",
            "decompress",
            "write_file",
            "delete_path",
        ] {
            assert!(!infer_read_only_tool_name(mutating), "expected mutating: {mutating}");
        }
    }
}
