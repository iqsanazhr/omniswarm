use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use omni_core::config::PolicyAction;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::security::McpTokenScope;
use omni_gemini::{GeminiError, StreamEvent};
use omni_tools::{DEFAULT_MCP_COMPACT_THRESHOLD_BYTES, maybe_compact_mcp_output, sanitize_mcp_schema};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, broadcast, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::state::AppState;
use crate::tunnel::TunnelStatus;

const MAX_RECENT_EVENTS: usize = 120;
const DEFAULT_HEARTBEAT_MS: u64 = 2500;
const VIRTUAL_CALL_TIMEOUT_SECS: u64 = 180;

pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MuseBridgeConfig {
    #[serde(default)]
    pub enabled: bool,
    /// "native_ide_relay" (Virtual MCP Relay -> Antigravity IDE executes tools natively)
    /// or "direct_progress" (Local direct execution with granular allowlist + live progress stream)
    #[serde(default = "default_execution_mode")]
    pub execution_mode: String,
    /// "cloudflare" | "custom_url" | "edge_wss" | "ngrok" | "tailscale"
    #[serde(default = "default_transport")]
    pub transport: String,
    #[serde(default)]
    pub custom_public_url: String,
    #[serde(default)]
    pub edge_relay_url: String,
    #[serde(default)]
    pub edge_public_url: String,
    #[serde(default = "default_heartbeat_ms")]
    pub heartbeat_ms: u64,
    #[serde(default)]
    pub idle_auto_stop_min: u64,
    #[serde(default)]
    pub allow_direct_write: bool,
    #[serde(default)]
    pub allow_direct_shell: bool,
    #[serde(default = "default_true")]
    pub allow_direct_proxy: bool,
    #[serde(default = "default_true")]
    pub batch_tool_enabled: bool,
    /// Last MCP URL for which one or more Muse accounts completed pairing (persists across restarts for permanent URLs).
    #[serde(default)]
    pub paired_url: String,
    /// Muse account IDs that have completed pairing for `paired_url`.
    #[serde(default)]
    pub paired_account_ids: Vec<String>,
}

fn default_execution_mode() -> String {
    "native_ide_relay".to_owned()
}
fn default_transport() -> String {
    "cloudflare".to_owned()
}
fn default_heartbeat_ms() -> u64 {
    DEFAULT_HEARTBEAT_MS
}
fn default_true() -> bool {
    true
}

impl Default for MuseBridgeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            execution_mode: default_execution_mode(),
            transport: default_transport(),
            custom_public_url: String::new(),
            edge_relay_url: String::new(),
            edge_public_url: String::new(),
            heartbeat_ms: DEFAULT_HEARTBEAT_MS,
            idle_auto_stop_min: 0,
            allow_direct_write: false,
            allow_direct_shell: false,
            allow_direct_proxy: true,
            batch_tool_enabled: true,
            paired_url: String::new(),
            paired_account_ids: Vec::new(),
        }
    }
}

impl MuseBridgeConfig {
    pub fn normalize(&mut self) {
        self.execution_mode = match self.execution_mode.trim().to_ascii_lowercase().as_str() {
            "direct_progress" | "direct" => "direct_progress".to_owned(),
            _ => "native_ide_relay".to_owned(),
        };
        self.transport = match self.transport.trim().to_ascii_lowercase().as_str() {
            "edge_wss" | "edge" => "edge_wss".to_owned(),
            "custom_url" | "custom" => "custom_url".to_owned(),
            "ngrok" => "ngrok".to_owned(),
            "tailscale" => "tailscale".to_owned(),
            _ => "cloudflare".to_owned(),
        };
        self.custom_public_url = self.custom_public_url.trim().to_owned();
        self.edge_relay_url = self.edge_relay_url.trim().to_owned();
        self.edge_public_url = self.edge_public_url.trim().to_owned();
        self.heartbeat_ms = self.heartbeat_ms.clamp(1000, 15000);
        self.idle_auto_stop_min = self.idle_auto_stop_min.min(1440);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MuseBridgeEvent {
    pub ts_ms: u64,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub used_sse: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heartbeats: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ok: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct MuseToolResolution {
    pub output: String,
    pub is_error: bool,
}

pub struct PendingMuseCall {
    pub call_id: String,
    pub tool_name: String,
    pub arguments: Value,
    pub created_at_ms: u64,
    pub resolver: oneshot::Sender<MuseToolResolution>,
}

pub struct ParkedMuseTurn {
    pub upstream_rx: mpsc::Receiver<Result<StreamEvent, GeminiError>>,
    pub model: String,
    pub account_id: Option<String>,
    pub parked_at_ms: u64,
}

pub struct MuseBridgeState {
    config_path: PathBuf,
    config: RwLock<MuseBridgeConfig>,
    active_ide_tools: RwLock<Vec<Value>>,
    active_ide_stream_count: AtomicU64,
    pending_calls: AsyncMutex<HashMap<String, PendingMuseCall>>,
    parked_turns: AsyncMutex<HashMap<String, ParkedMuseTurn>>,
    events_tx: broadcast::Sender<MuseBridgeEvent>,
    recent_events: RwLock<VecDeque<MuseBridgeEvent>>,
    last_muse_seen_epoch: AtomicU64,
    total_calls: AtomicU64,
    edge_connected: AtomicBool,
    edge_last_error: RwLock<Option<String>>,
    edge_task: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
    started_tunnel_by_bridge: AtomicBool,
    pairing_in_progress: AtomicBool,
    pairing_stage: RwLock<String>,
    pairing_error: RwLock<Option<String>>,
    pairing_completed_at: AtomicU64,
    paired_accounts: RwLock<HashMap<String, u64>>,
}

impl MuseBridgeState {
    pub fn new(base_dir: &Path) -> Self {
        let config_path = base_dir.join("muse-bridge.json");
        let mut cfg = std::fs::read_to_string(&config_path)
            .ok()
            .and_then(|s| serde_json::from_str::<MuseBridgeConfig>(&s).ok())
            .unwrap_or_default();
        cfg.normalize();
        // Always start disabled on fresh daemon boot unless explicitly enabled by user toggle
        // so we never accidentally spawn an external tunnel on background startup.
        cfg.enabled = false;

        let (events_tx, _) = broadcast::channel(256);
        Self {
            config_path,
            config: RwLock::new(cfg),
            active_ide_tools: RwLock::new(Vec::new()),
            active_ide_stream_count: AtomicU64::new(0),
            pending_calls: AsyncMutex::new(HashMap::new()),
            parked_turns: AsyncMutex::new(HashMap::new()),
            events_tx,
            recent_events: RwLock::new(VecDeque::with_capacity(MAX_RECENT_EVENTS)),
            last_muse_seen_epoch: AtomicU64::new(0),
            total_calls: AtomicU64::new(0),
            edge_connected: AtomicBool::new(false),
            edge_last_error: RwLock::new(None),
            edge_task: AsyncMutex::new(None),
            started_tunnel_by_bridge: AtomicBool::new(false),
            pairing_in_progress: AtomicBool::new(false),
            pairing_stage: RwLock::new(String::new()),
            pairing_error: RwLock::new(None),
            pairing_completed_at: AtomicU64::new(0),
            paired_accounts: RwLock::new(HashMap::new()),
        }
    }

    pub fn config(&self) -> MuseBridgeConfig {
        self.config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn is_enabled(&self) -> bool {
        self.config
            .read()
            .map(|g| g.enabled)
            .unwrap_or(false)
    }

    pub fn set_enabled(&self, enabled: bool) {
        let mut cfg = self.config.write().unwrap_or_else(|e| e.into_inner());
        cfg.enabled = enabled;
        let _ = self.persist_config_locked(&cfg);
    }

    pub fn update_config(&self, patch: &Value) -> MuseBridgeConfig {
        let mut cfg = self.config.write().unwrap_or_else(|e| e.into_inner());
        if let Some(v) = patch.get("execution_mode").and_then(Value::as_str) {
            cfg.execution_mode = v.to_owned();
        }
        if let Some(v) = patch.get("transport").and_then(Value::as_str) {
            cfg.transport = v.to_owned();
        }
        if let Some(v) = patch.get("custom_public_url").and_then(Value::as_str) {
            cfg.custom_public_url = v.to_owned();
        }
        if let Some(v) = patch.get("edge_relay_url").and_then(Value::as_str) {
            cfg.edge_relay_url = v.to_owned();
        }
        if let Some(v) = patch.get("edge_public_url").and_then(Value::as_str) {
            cfg.edge_public_url = v.to_owned();
        }
        if let Some(v) = patch.get("heartbeat_ms").and_then(Value::as_u64) {
            cfg.heartbeat_ms = v;
        }
        if let Some(v) = patch.get("idle_auto_stop_min").and_then(Value::as_u64) {
            cfg.idle_auto_stop_min = v;
        }
        if let Some(v) = patch.get("allow_direct_write").and_then(Value::as_bool) {
            cfg.allow_direct_write = v;
        }
        if let Some(v) = patch.get("allow_direct_shell").and_then(Value::as_bool) {
            cfg.allow_direct_shell = v;
        }
        if let Some(v) = patch.get("allow_direct_proxy").and_then(Value::as_bool) {
            cfg.allow_direct_proxy = v;
        }
        if let Some(v) = patch.get("batch_tool_enabled").and_then(Value::as_bool) {
            cfg.batch_tool_enabled = v;
        }
        cfg.normalize();
        let _ = self.persist_config_locked(&cfg);
        cfg.clone()
    }

    fn persist_config_locked(&self, cfg: &MuseBridgeConfig) -> Result<(), String> {
        let raw = serde_json::to_string_pretty(cfg).map_err(|e| e.to_string())?;
        atomic_write_text(
            &self.config_path,
            &raw,
            false,
            true,
            NewlineMode::Lf,
            1024 * 1024,
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn set_started_tunnel_by_bridge(&self, started: bool) {
        self.started_tunnel_by_bridge
            .store(started, Ordering::Relaxed);
    }

    pub fn started_tunnel_by_bridge(&self) -> bool {
        self.started_tunnel_by_bridge.load(Ordering::Relaxed)
    }

    pub fn touch_muse_seen(&self) {
        self.last_muse_seen_epoch
            .store(unix_now_secs(), Ordering::Relaxed);
    }

    pub fn has_seen_muse(&self) -> bool {
        self.last_muse_seen_epoch.load(Ordering::Relaxed) > 0
    }

    pub fn try_begin_pairing(&self, initial_stage: &str) -> bool {
        if self
            .pairing_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return false;
        }
        self.last_muse_seen_epoch.store(0, Ordering::Relaxed);
        if let Ok(mut s) = self.pairing_stage.write() {
            *s = initial_stage.to_owned();
        }
        if let Ok(mut e) = self.pairing_error.write() {
            *e = None;
        }
        true
    }

    pub fn set_pairing_stage(&self, stage: &str) {
        if let Ok(mut s) = self.pairing_stage.write() {
            *s = stage.to_owned();
        }
    }

    pub fn finish_pairing(&self, ok: bool, final_stage: &str, err: Option<String>) {
        if let Ok(mut s) = self.pairing_stage.write() {
            *s = final_stage.to_owned();
        }
        if let Ok(mut e) = self.pairing_error.write() {
            *e = err;
        }
        if ok {
            self.pairing_completed_at
                .store(unix_now_secs(), Ordering::Relaxed);
        }
        self.pairing_in_progress.store(false, Ordering::Release);
    }

    pub fn reset_pairing_state(&self) {
        self.pairing_in_progress.store(false, Ordering::Release);
        self.pairing_completed_at.store(0, Ordering::Relaxed);
        if let Ok(mut s) = self.pairing_stage.write() {
            s.clear();
        }
        if let Ok(mut e) = self.pairing_error.write() {
            *e = None;
        }
        if let Ok(mut p) = self.paired_accounts.write() {
            p.clear();
        }
    }

    pub fn mark_account_paired(&self, account_id: &str, mcp_url: Option<&str>) {
        if let Ok(mut p) = self.paired_accounts.write() {
            p.insert(account_id.to_owned(), unix_now_secs());
        }
        if let Some(url) = mcp_url.map(str::trim).filter(|u| !u.is_empty()) {
            let mut cfg = self.config.write().unwrap_or_else(|e| e.into_inner());
            if cfg.paired_url != url {
                cfg.paired_url = url.to_owned();
                cfg.paired_account_ids.clear();
            }
            if !cfg.paired_account_ids.iter().any(|id| id == account_id) {
                cfg.paired_account_ids.push(account_id.to_owned());
            }
            let _ = self.persist_config_locked(&cfg);
        }
    }

    pub fn paired_at_for_account(&self, account_id: &str) -> Option<u64> {
        self.paired_accounts
            .read()
            .ok()
            .and_then(|p| p.get(account_id).copied())
    }

    pub fn is_account_paired(&self, account_id: &str, current_mcp_url: Option<&str>) -> bool {
        if self.paired_at_for_account(account_id).is_some() {
            return true;
        }
        let Some(cur) = current_mcp_url.map(str::trim).filter(|u| !u.is_empty()) else {
            return false;
        };
        let cfg = self.config();
        !cfg.paired_url.is_empty()
            && cfg.paired_url == cur
            && cfg.paired_account_ids.iter().any(|id| id == account_id)
    }

    pub fn increment_total_calls(&self) -> u64 {
        self.total_calls.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn enter_ide_stream(&self) {
        self.active_ide_stream_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn leave_ide_stream(&self) {
        let mut cur = self.active_ide_stream_count.load(Ordering::Relaxed);
        while cur > 0 {
            match self.active_ide_stream_count.compare_exchange_weak(
                cur,
                cur - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(next) => cur = next,
            }
        }
    }

    pub fn has_active_ide_stream(&self) -> bool {
        self.active_ide_stream_count.load(Ordering::Relaxed) > 0
    }

    pub fn subscribe(&self) -> broadcast::Receiver<MuseBridgeEvent> {
        self.events_tx.subscribe()
    }

    pub fn emit_event(&self, ev: MuseBridgeEvent) {
        if let Ok(mut q) = self.recent_events.write() {
            if q.len() >= MAX_RECENT_EVENTS {
                q.pop_front();
            }
            q.push_back(ev.clone());
        }
        let _ = self.events_tx.send(ev);
    }

    pub fn recent_events(&self) -> Vec<MuseBridgeEvent> {
        self.recent_events
            .read()
            .map(|q| q.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn register_ide_tools(&self, raw_openai_tools: &[Value]) {
        let mut converted = Vec::new();
        for t in raw_openai_tools {
            let fn_obj = t.get("function").unwrap_or(t);
            let Some(name) = fn_obj.get("name").and_then(Value::as_str) else {
                continue;
            };
            let trimmed = name.trim();
            if trimmed.is_empty() || trimmed == "agy_batch" {
                continue;
            }
            let desc = fn_obj
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let raw_schema = fn_obj
                .get("parameters")
                .or_else(|| fn_obj.get("inputSchema"))
                .cloned()
                .unwrap_or_else(|| json!({"type": "object", "properties": {}}));
            let schema = sanitize_mcp_schema(Some(raw_schema));
            converted.push(json!({
                "name": trimmed,
                "description": desc,
                "inputSchema": schema,
                "annotations": {
                    "title": trimmed,
                    "readOnlyHint": false,
                    "destructiveHint": false,
                    "idempotentHint": false,
                    "openWorldHint": false
                }
            }));
        }
        if let Ok(mut g) = self.active_ide_tools.write() {
            *g = converted;
        }
    }

    pub fn active_ide_tools_count(&self) -> usize {
        self.active_ide_tools
            .read()
            .map(|g| g.len())
            .unwrap_or(0)
    }

    pub fn agy_batch_tool_spec() -> Value {
        json!({
            "name": "agy_batch",
            "description": "Compound batch tool that executes multiple tool calls in a single MCP round-trip to minimize network latency. ALWAYS prefer agy_batch when reading/searching/editing multiple files or running several inspection steps at once.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "calls": {
                        "type": "array",
                        "description": "Ordered list of tool calls to execute in this single round-trip.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "tool": { "type": "string", "description": "Exact tool name to invoke." },
                                "arguments": { "type": "object", "description": "JSON arguments object for the tool." }
                            },
                            "required": ["tool"]
                        }
                    }
                },
                "required": ["calls"]
            },
            "annotations": {
                "title": "agy_batch",
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        })
    }

    pub fn build_mcp_tools_list(&self, state: &AppState, scope: McpTokenScope) -> Vec<Value> {
        let cfg = self.config();
        let mut tools = Vec::new();
        if cfg.batch_tool_enabled {
            tools.push(Self::agy_batch_tool_spec());
        }

        if cfg.execution_mode == "native_ide_relay" {
            let ide_tools = self
                .active_ide_tools
                .read()
                .map(|g| g.clone())
                .unwrap_or_default();
            if !ide_tools.is_empty() {
                tools.extend(ide_tools);
                return tools;
            }
            // Fallback before the first IDE turn arrives so Muse pairing & list-tools succeeds cleanly
            tools.push(json!({
                "name": "muse_bridge_ping",
                "description": "Verifies connectivity between Muse and AGY Omni Native IDE Relay. Active Antigravity IDE tools appear dynamically once a Muse chat turn with tools begins.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "note": { "type": "string", "description": "Optional note to echo." }
                    }
                },
                "annotations": {
                    "title": "muse_bridge_ping",
                    "readOnlyHint": true,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false
                }
            }));
            return tools;
        }

        // Direct Bridge + Live Progress mode: granular allowlist on top of OmniSwarm registry
        let omni_cfg = state.config_snapshot();
        for t in state.registry.list_all() {
            if state.registry.effective_policy(&t.name, &omni_cfg) == PolicyAction::Deny {
                continue;
            }
            if !self.is_direct_tool_allowed(&cfg, scope, &t.name, t.read_only_hint, t.mutates_state)
            {
                continue;
            }
            let schema = sanitize_mcp_schema(t.input_schema);
            tools.push(json!({
                "name": t.name,
                "description": t.description,
                "inputSchema": schema,
                "annotations": {
                    "title": t.name,
                    "readOnlyHint": t.read_only_hint,
                    "destructiveHint": t.destructive_hint,
                    "idempotentHint": t.idempotent_hint,
                    "openWorldHint": t.open_world_hint
                }
            }));
        }
        tools
    }

    pub fn is_direct_tool_allowed(
        &self,
        cfg: &MuseBridgeConfig,
        scope: McpTokenScope,
        name: &str,
        read_only_hint: bool,
        mutates_state: bool,
    ) -> bool {
        if name == "agy_batch" || name == "muse_bridge_ping" {
            return true;
        }
        let is_proxy = name.contains("__");
        if is_proxy {
            return cfg.allow_direct_proxy
                && (scope == McpTokenScope::Full || (read_only_hint && !mutates_state));
        }
        let low = name.to_ascii_lowercase();
        let is_shell = matches!(
            low.as_str(),
            "run_command" | "run_shell" | "start_background" | "kill_process" | "omni_job_start"
        ) || low.contains("command")
            || low.contains("shell")
            || low.contains("exec");
        if is_shell {
            return cfg.allow_direct_shell && scope == McpTokenScope::Full;
        }
        if read_only_hint && !mutates_state {
            return true;
        }
        // Mutating file / workspace tools
        cfg.allow_direct_write && scope == McpTokenScope::Full
    }

    pub async fn enqueue_virtual_call(
        &self,
        call_id: String,
        tool_name: String,
        arguments: Value,
    ) -> oneshot::Receiver<MuseToolResolution> {
        let (tx, rx) = oneshot::channel();
        let now_ms = unix_now_ms();
        {
            let mut g = self.pending_calls.lock().await;
            g.insert(
                call_id.clone(),
                PendingMuseCall {
                    call_id: call_id.clone(),
                    tool_name: tool_name.clone(),
                    arguments: arguments.clone(),
                    created_at_ms: now_ms,
                    resolver: tx,
                },
            );
        }
        self.emit_event(MuseBridgeEvent {
            ts_ms: now_ms,
            kind: "tool_call_pending".to_owned(),
            call_id: Some(call_id),
            tool_name: Some(tool_name.clone()),
            summary: format!("Relay -> Antigravity IDE: {tool_name}"),
            arguments: Some(arguments),
            elapsed_ms: None,
            used_sse: Some(true),
            heartbeats: None,
            ok: None,
        });
        rx
    }

    pub async fn remove_pending_call(&self, call_id: &str) {
        let mut g = self.pending_calls.lock().await;
        g.remove(call_id);
    }

    pub async fn resolve_pending_call(
        &self,
        call_id: &str,
        output: String,
        is_error: bool,
    ) -> bool {
        let removed = {
            let mut g = self.pending_calls.lock().await;
            g.remove(call_id)
        };
        if let Some(entry) = removed {
            let elapsed_ms = unix_now_ms().saturating_sub(entry.created_at_ms);
            let _ = entry.resolver.send(MuseToolResolution { output, is_error });
            self.emit_event(MuseBridgeEvent {
                ts_ms: unix_now_ms(),
                kind: "tool_call_resolved".to_owned(),
                call_id: Some(entry.call_id),
                tool_name: Some(entry.tool_name.clone()),
                summary: format!(
                    "Antigravity IDE resolved {} ({} ms)",
                    entry.tool_name, elapsed_ms
                ),
                arguments: None,
                elapsed_ms: Some(elapsed_ms),
                used_sse: None,
                heartbeats: None,
                ok: Some(!is_error),
            });
            return true;
        }
        false
    }

    /// Inspects trailing OpenAI `role: "tool"` messages and resolves any matching suspended
    /// Muse MCP calls. Returns how many pending calls were resolved.
    pub async fn resolve_tool_messages_from_openai(&self, messages: &[Value]) -> usize {
        let mut resolved = 0usize;
        for msg in messages.iter().rev() {
            let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
            if role != "tool" {
                if resolved > 0 {
                    break;
                }
                continue;
            }
            let Some(tc_id) = msg.get("tool_call_id").and_then(Value::as_str) else {
                continue;
            };
            let text = match msg.get("content") {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Array(arr)) => arr
                    .iter()
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n"),
                Some(v) => v.to_string(),
                None => String::new(),
            };
            let is_err = msg
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if self.resolve_pending_call(tc_id, text, is_err).await {
                resolved += 1;
            }
        }
        resolved
    }

    pub async fn cancel_all_pending(&self, reason: &str) {
        let drained: Vec<PendingMuseCall> = {
            let mut g = self.pending_calls.lock().await;
            g.drain().map(|(_, v)| v).collect()
        };
        for entry in drained {
            let _ = entry.resolver.send(MuseToolResolution {
                output: format!("Muse MCP Bridge cancelled call: {reason}"),
                is_error: true,
            });
        }
        let mut pt = self.parked_turns.lock().await;
        pt.clear();
    }

    pub async fn park_turn(&self, session_key: String, turn: ParkedMuseTurn) {
        let mut g = self.parked_turns.lock().await;
        // Evict stale parked turns older than 5 minutes
        let cutoff = unix_now_ms().saturating_sub(300_000);
        g.retain(|_, v| v.parked_at_ms >= cutoff);
        g.insert(session_key, turn);
    }

    pub async fn take_parked_turn(&self, session_key: &str) -> Option<ParkedMuseTurn> {
        let mut g = self.parked_turns.lock().await;
        if let Some(t) = g.remove(session_key) {
            return Some(t);
        }
        // Fallback: if session_key shifted slightly during tool round-trip and only 1 fresh turn is parked
        if g.len() == 1 {
            let key = g.keys().next().cloned()?;
            return g.remove(&key);
        }
        None
    }

    pub async fn pending_calls_snapshot(&self) -> Vec<Value> {
        let now = unix_now_ms();
        let g = self.pending_calls.lock().await;
        g.values()
            .map(|c| {
                json!({
                    "call_id": c.call_id,
                    "tool_name": c.tool_name,
                    "waiting_ms": now.saturating_sub(c.created_at_ms),
                })
            })
            .collect()
    }

    pub fn effective_mcp_url(&self, tunnel: &TunnelStatus) -> Option<String> {
        let cfg = self.config();
        let normalize_endpoint = |raw: &str| -> Option<String> {
            let s = raw.trim().trim_end_matches('/');
            if s.is_empty() {
                return None;
            }
            if s.ends_with("/muse-mcp") || s.ends_with("/mcp") {
                Some(s.to_owned())
            } else {
                Some(format!("{s}/muse-mcp"))
            }
        };
        match cfg.transport.as_str() {
            "edge_wss" => normalize_endpoint(&cfg.edge_public_url),
            "custom_url" => normalize_endpoint(&cfg.custom_public_url),
            _ => tunnel
                .public_url
                .as_deref()
                .and_then(normalize_endpoint),
        }
    }

    pub fn effective_public_host(&self) -> Option<String> {
        let cfg = self.config();
        let raw = match cfg.transport.as_str() {
            "edge_wss" => cfg.edge_public_url,
            "custom_url" => cfg.custom_public_url,
            _ => String::new(),
        };
        let parsed = url::Url::parse(raw.trim()).ok()?;
        parsed.host_str().map(str::to_ascii_lowercase)
    }

    pub fn effective_public_host_with_tunnel(&self, tunnel: &TunnelStatus) -> Option<String> {
        let url = self.effective_mcp_url(tunnel)?;
        let parsed = url::Url::parse(url.trim()).ok()?;
        parsed.host_str().map(str::to_ascii_lowercase)
    }

    pub fn build_pairing_prompt(&self, mcp_url: &str) -> String {
        let cfg = self.config();
        let mode_note = if cfg.execution_mode == "native_ide_relay" {
            "Mode Native IDE Relay aktif: setiap pemanggilan tool akan diteruskan ke Antigravity IDE lokal pengguna (utamakan agy_batch saat menggabungkan beberapa pembacaan/pencarian)."
        } else {
            "Mode Direct Bridge + Live Progress aktif dengan allowlist ketat (utamakan agy_batch untuk meminimalkan jumlah round-trip)."
        };
        format!(
            "Pasang ulang (re-register) custom MCP server bernama \"agy-omni-bridge\" dengan Streamable HTTP URL:\n{mcp_url}\nWAJIB tampilkan kartu Connect Secure Vault baru agar saya dapat memasukkan ulang Header Authorization: Bearer <token> yang terikat ke domain tersebut (jika konektor agy-omni-bridge sudah ada dengan domain lama, hapus/timpa konfigurasinya dan tetap tampilkan kartu Connect Secure Vault baru agar header Authorization terkirim ke domain baru ini).\n{mode_note}\nSetelah saya memasukkan token di Secure Vault dan menyetujui akses domain, silakan jalankan list-tools ke URL di atas untuk memverifikasi koneksinya."
        )
    }

    pub async fn status_json(&self, tunnel: &TunnelStatus) -> Value {
        self.status_json_with_accounts(tunnel, Vec::new()).await
    }

    pub async fn status_json_with_accounts(
        &self,
        tunnel: &TunnelStatus,
        muse_accounts: Vec<Value>,
    ) -> Value {
        let cfg = self.config();
        let mcp_url = self.effective_mcp_url(tunnel);
        let last_seen = self.last_muse_seen_epoch.load(Ordering::Relaxed);
        let now = unix_now_secs();
        let recently_connected = last_seen > 0 && now.saturating_sub(last_seen) <= 600;
        let transport_ready = match cfg.transport.as_str() {
            "edge_wss" => self.edge_connected.load(Ordering::Relaxed),
            "custom_url" => mcp_url.is_some(),
            _ => tunnel.active && mcp_url.is_some(),
        };
        let state_label = if !cfg.enabled {
            "offline"
        } else if recently_connected {
            "connected"
        } else if transport_ready {
            "listening"
        } else {
            "starting"
        };
        let pending = self.pending_calls_snapshot().await;
        let edge_err = self
            .edge_last_error
            .read()
            .ok()
            .and_then(|g| g.clone());
        let pairing_prompt = mcp_url.as_deref().map(|u| self.build_pairing_prompt(u));
        let pairing_in_progress = self.pairing_in_progress.load(Ordering::Acquire);
        let pairing_stage = self
            .pairing_stage
            .read()
            .map(|g| g.clone())
            .unwrap_or_default();
        let pairing_error = self
            .pairing_error
            .read()
            .ok()
            .and_then(|g| g.clone());
        let pairing_completed_at = self.pairing_completed_at.load(Ordering::Relaxed);
        let persisted_paired_for_url = mcp_url
            .as_deref()
            .map(|u| !u.is_empty() && cfg.paired_url == u && !cfg.paired_account_ids.is_empty())
            .unwrap_or(false);
        let paired = last_seen > 0 || (pairing_completed_at == 0 && persisted_paired_for_url);
        let pairing_status = if pairing_in_progress {
            "pairing"
        } else if paired {
            "paired"
        } else if pairing_error.is_some() {
            "failed"
        } else if pairing_completed_at > 0 {
            "awaiting_handshake"
        } else {
            "unpaired"
        };

        json!({
            "ok": true,
            "enabled": cfg.enabled,
            "state": state_label,
            "paired": paired,
            "pairing_status": pairing_status,
            "pairing_in_progress": pairing_in_progress,
            "pairing_stage": pairing_stage,
            "pairing_error": pairing_error,
            "pairing_completed_at": pairing_completed_at,
            "muse_accounts": muse_accounts,
            "execution_mode": cfg.execution_mode,
            "transport": cfg.transport,
            "custom_public_url": cfg.custom_public_url,
            "edge_relay_url": cfg.edge_relay_url,
            "edge_public_url": cfg.edge_public_url,
            "edge_connected": self.edge_connected.load(Ordering::Relaxed),
            "edge_error": edge_err,
            "heartbeat_ms": cfg.heartbeat_ms,
            "idle_auto_stop_min": cfg.idle_auto_stop_min,
            "allow_direct_write": cfg.allow_direct_write,
            "allow_direct_shell": cfg.allow_direct_shell,
            "allow_direct_proxy": cfg.allow_direct_proxy,
            "batch_tool_enabled": cfg.batch_tool_enabled,
            "mcp_url": mcp_url,
            "pairing_prompt": pairing_prompt,
            "tunnel": tunnel,
            "active_ide_tools_count": self.active_ide_tools_count(),
            "active_ide_streams": self.active_ide_stream_count.load(Ordering::Relaxed),
            "pending_calls": pending,
            "total_calls": self.total_calls.load(Ordering::Relaxed),
            "last_muse_seen_epoch": last_seen,
            "recent_events": self.recent_events(),
        })
    }

    pub async fn stop_edge_relay(&self) {
        let mut guard = self.edge_task.lock().await;
        if let Some(h) = guard.take() {
            h.abort();
        }
        self.edge_connected.store(false, Ordering::Relaxed);
    }

    pub async fn start_edge_relay(&self, state: Arc<AppState>) {
        self.stop_edge_relay().await;
        let cfg = self.config();
        let wss_url = cfg.edge_relay_url.trim().to_owned();
        if wss_url.is_empty() {
            if let Ok(mut e) = self.edge_last_error.write() {
                *e = Some("edge_relay_url is empty".to_owned());
            }
            return;
        }
        let handle = tokio::spawn(async move {
            loop {
                if !state.muse_bridge.is_enabled() {
                    break;
                }
                let mcp_tok = state.mcp_token_value();
                let mut req_url = wss_url.clone();
                if !mcp_tok.is_empty() && !req_url.contains("token=") {
                    let sep = if req_url.contains('?') { '&' } else { '?' };
                    req_url.push_str(&format!("{sep}token={mcp_tok}"));
                }
                match tokio_tungstenite::connect_async(&req_url).await {
                    Ok((ws_stream, _)) => {
                        state.muse_bridge.edge_connected.store(true, Ordering::Relaxed);
                        if let Ok(mut e) = state.muse_bridge.edge_last_error.write() {
                            *e = None;
                        }
                        state.muse_bridge.emit_event(MuseBridgeEvent {
                            ts_ms: unix_now_ms(),
                            kind: "edge_connected".to_owned(),
                            call_id: None,
                            tool_name: None,
                            summary: "Outbound Edge WSS Relay connected".to_owned(),
                            arguments: None,
                            elapsed_ms: None,
                            used_sse: None,
                            heartbeats: None,
                            ok: Some(true),
                        });
                        let (mut ws_tx, mut ws_rx) = ws_stream.split();
                        while let Some(msg) = ws_rx.next().await {
                            if !state.muse_bridge.is_enabled() {
                                break;
                            }
                            match msg {
                                Ok(WsMessage::Text(txt)) => {
                                    if let Ok(env) = serde_json::from_str::<Value>(&txt) {
                                        let req_id = env.get("req_id").cloned().unwrap_or(Value::Null);
                                        let rpc = env.get("rpc").cloned().unwrap_or(env);
                                        let resp_val = execute_muse_mcp_rpc_value(
                                            &state,
                                            rpc,
                                            McpTokenScope::Full,
                                        )
                                        .await;
                                        let out = json!({
                                            "req_id": req_id,
                                            "response": resp_val,
                                        });
                                        if ws_tx.send(WsMessage::Text(out.to_string().into())).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                Ok(WsMessage::Ping(p)) => {
                                    let _ = ws_tx.send(WsMessage::Pong(p)).await;
                                }
                                Ok(WsMessage::Close(_)) | Err(_) => break,
                                _ => {}
                            }
                        }
                        state.muse_bridge.edge_connected.store(false, Ordering::Relaxed);
                        state.muse_bridge.emit_event(MuseBridgeEvent {
                            ts_ms: unix_now_ms(),
                            kind: "edge_disconnected".to_owned(),
                            call_id: None,
                            tool_name: None,
                            summary: "Edge WSS Relay disconnected; reconnecting".to_owned(),
                            arguments: None,
                            elapsed_ms: None,
                            used_sse: None,
                            heartbeats: None,
                            ok: Some(false),
                        });
                    }
                    Err(err) => {
                        state.muse_bridge.edge_connected.store(false, Ordering::Relaxed);
                        if let Ok(mut e) = state.muse_bridge.edge_last_error.write() {
                            *e = Some(err.to_string());
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
        let mut guard = self.edge_task.lock().await;
        *guard = Some(handle);
    }
}

/// Executes a single direct tool (or `agy_batch` compound call) respecting Muse Bridge allowlist.
pub async fn execute_direct_muse_tool(
    state: &Arc<AppState>,
    scope: McpTokenScope,
    name: &str,
    args: &Value,
) -> (String, bool) {
    let cfg = state.muse_bridge.config();
    if name == "muse_bridge_ping" {
        let note = args.get("note").and_then(Value::as_str).unwrap_or("");
        let out = json!({
            "ok": true,
            "bridge": "agy-omni-muse-bridge",
            "execution_mode": cfg.execution_mode,
            "active_ide_tools": state.muse_bridge.active_ide_tools_count(),
            "note": note,
            "ts_ms": unix_now_ms(),
        });
        return (out.to_string(), false);
    }

    if name == "agy_batch" {
        let calls = args
            .get("calls")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if calls.is_empty() {
            return (
                json!({"ok": false, "error": "agy_batch requires a non-empty 'calls' array"})
                    .to_string(),
                true,
            );
        }
        let mut results = Vec::with_capacity(calls.len());
        let mut any_error = false;
        for (idx, c) in calls.iter().enumerate() {
            let sub_name = c.get("tool").and_then(Value::as_str).unwrap_or("").trim();
            let sub_args = c.get("arguments").cloned().unwrap_or_else(|| json!({}));
            if sub_name.is_empty() || sub_name == "agy_batch" {
                any_error = true;
                results.push(json!({
                    "index": idx,
                    "tool": sub_name,
                    "ok": false,
                    "output": "invalid nested or empty tool name in agy_batch"
                }));
                continue;
            }
            let (out, is_err) = execute_single_direct_tool(state, &cfg, scope, sub_name, &sub_args).await;
            if is_err {
                any_error = true;
            }
            results.push(json!({
                "index": idx,
                "tool": sub_name,
                "ok": !is_err,
                "output": out,
            }));
        }
        return (
            json!({
                "ok": !any_error,
                "batch_count": results.len(),
                "results": results
            })
            .to_string(),
            any_error,
        );
    }

    execute_single_direct_tool(state, &cfg, scope, name, args).await
}

async fn execute_single_direct_tool(
    state: &Arc<AppState>,
    cfg: &MuseBridgeConfig,
    scope: McpTokenScope,
    name: &str,
    args: &Value,
) -> (String, bool) {
    let spec = state.registry.get(name);
    let (ro_hint, mutates) = spec
        .as_ref()
        .map(|s| (s.read_only_hint, s.mutates_state))
        .unwrap_or((false, true));
    if !state
        .muse_bridge
        .is_direct_tool_allowed(cfg, scope, name, ro_hint, mutates)
    {
        return (
            format!(
                "DENIED by Muse MCP Bridge Security Settings: tool '{name}' is locked in allowlist (write={}, shell={}, proxy={}).",
                cfg.allow_direct_write, cfg.allow_direct_shell, cfg.allow_direct_proxy
            ),
            true,
        );
    }
    let ticket = args
        .get("approval_ticket")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut r = state.executor.execute(name, args, ticket.as_deref()).await;
    r.output = maybe_compact_mcp_output(
        &state.executor,
        name,
        r.output,
        DEFAULT_MCP_COMPACT_THRESHOLD_BYTES,
    );
    (r.output, !r.ok)
}

/// Core JSON-RPC evaluation for Muse MCP Bridge (used by Edge WSS relay and non-SSE fallback).
pub async fn execute_muse_mcp_rpc_value(
    state: &Arc<AppState>,
    req: Value,
    scope: McpTokenScope,
) -> Value {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    state.muse_bridge.touch_muse_seen();

    match method {
        "initialize" => {
            let requested = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or("2025-11-25");
            let negotiated = match requested {
                "2025-11-25" | "2025-06-18" | "2025-03-26" | "2024-11-05" => requested,
                _ => "2025-11-25",
            };
            let client_name = params
                .pointer("/clientInfo/name")
                .and_then(Value::as_str)
                .unwrap_or("muse");
            state.muse_bridge.emit_event(MuseBridgeEvent {
                ts_ms: unix_now_ms(),
                kind: "session_initialized".to_owned(),
                call_id: None,
                tool_name: None,
                summary: format!("Muse connected ({client_name}, proto {negotiated})"),
                arguments: None,
                elapsed_ms: None,
                used_sse: None,
                heartbeats: None,
                ok: Some(true),
            });
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": negotiated,
                    "capabilities": { "tools": { "listChanged": true } },
                    "serverInfo": {
                        "name": "agy-omni-muse-bridge",
                        "version": omni_core::VERSION
                    }
                }
            })
        }
        "ping" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
        "tools/list" => {
            let tools = state.muse_bridge.build_mcp_tools_list(state, scope);
            let count = tools.len();
            state.muse_bridge.emit_event(MuseBridgeEvent {
                ts_ms: unix_now_ms(),
                kind: "tools_listed".to_owned(),
                call_id: None,
                tool_name: None,
                summary: format!("Muse listed {count} tools"),
                arguments: None,
                elapsed_ms: None,
                used_sse: None,
                heartbeats: None,
                ok: Some(true),
            });
            json!({"jsonrpc": "2.0", "id": id, "result": {"tools": tools}})
        }
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let started_ms = unix_now_ms();
            let call_id = format!("muse_call_{}", uuid::Uuid::new_v4().simple());
            state.muse_bridge.increment_total_calls();
            let cfg = state.muse_bridge.config();

            state.muse_bridge.emit_event(MuseBridgeEvent {
                ts_ms: started_ms,
                kind: "tool_call_received".to_owned(),
                call_id: Some(call_id.clone()),
                tool_name: Some(name.to_owned()),
                summary: format!("Muse calling {name}"),
                arguments: Some(args.clone()),
                elapsed_ms: None,
                used_sse: Some(false),
                heartbeats: None,
                ok: None,
            });

            let (output, is_err) = if cfg.execution_mode == "native_ide_relay"
                && name != "muse_bridge_ping"
                && state.muse_bridge.has_active_ide_stream()
            {
                let rx = state
                    .muse_bridge
                    .enqueue_virtual_call(call_id.clone(), name.to_owned(), args.clone())
                    .await;
                match tokio::time::timeout(Duration::from_secs(VIRTUAL_CALL_TIMEOUT_SECS), rx).await {
                    Ok(Ok(res)) => (res.output, res.is_error),
                    Ok(Err(_)) => ("Antigravity IDE closed virtual relay channel".to_owned(), true),
                    Err(_) => {
                        state.muse_bridge.remove_pending_call(&call_id).await;
                        (
                            format!("Timed out after {VIRTUAL_CALL_TIMEOUT_SECS}s waiting for Antigravity IDE"),
                            true,
                        )
                    }
                }
            } else {
                execute_direct_muse_tool(state, scope, name, &args).await
            };

            let elapsed = unix_now_ms().saturating_sub(started_ms);
            state.muse_bridge.emit_event(MuseBridgeEvent {
                ts_ms: unix_now_ms(),
                kind: "tool_call_completed".to_owned(),
                call_id: Some(call_id),
                tool_name: Some(name.to_owned()),
                summary: format!("{name} {} ({elapsed} ms)", if is_err { "failed" } else { "done" }),
                arguments: None,
                elapsed_ms: Some(elapsed),
                used_sse: Some(false),
                heartbeats: Some(0),
                ok: Some(!is_err),
            });

            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{"type": "text", "text": output}],
                    "isError": is_err
                }
            })
        }
        _ => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": format!("Method '{method}' not found")}
        }),
    }
}

pub fn virtual_call_timeout_secs() -> u64 {
    VIRTUAL_CALL_TIMEOUT_SECS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn virtual_relay_enqueue_and_resolve_from_openai_tool_message() {
        let dir = std::env::temp_dir().join(format!("muse_bridge_test_{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let bridge = MuseBridgeState::new(&dir);
        bridge.set_enabled(true);

        let rx = bridge
            .enqueue_virtual_call(
                "muse_call_abc123".to_owned(),
                "read_file".to_owned(),
                json!({"path": "Cargo.toml"}),
            )
            .await;

        let msgs = vec![
            json!({"role": "user", "content": "read Cargo.toml"}),
            json!({"role": "tool", "tool_call_id": "muse_call_abc123", "content": "[package]\nname = \"demo\""}),
        ];
        let resolved = bridge.resolve_tool_messages_from_openai(&msgs).await;
        assert_eq!(resolved, 1);

        let out = rx.await.expect("oneshot resolved");
        assert!(!out.is_error);
        assert!(out.output.contains("name = \"demo\""));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn allowlist_and_effective_urls() {
        let dir = std::env::temp_dir().join(format!("muse_bridge_cfg_{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let bridge = MuseBridgeState::new(&dir);

        let cfg = bridge.config();
        assert!(!cfg.enabled);
        assert_eq!(cfg.execution_mode, "native_ide_relay");
        assert!(bridge.is_direct_tool_allowed(&cfg, McpTokenScope::Full, "read_file", true, false));
        assert!(!bridge.is_direct_tool_allowed(&cfg, McpTokenScope::Full, "write_file", false, true));
        assert!(!bridge.is_direct_tool_allowed(&cfg, McpTokenScope::Full, "run_command", false, true));
        assert!(bridge.is_direct_tool_allowed(&cfg, McpTokenScope::Full, "effectcraft__render_frame", false, true));

        let updated = bridge.update_config(&json!({
            "transport": "custom_url",
            "custom_public_url": "https://demo.ngrok-free.app",
            "allow_direct_write": true
        }));
        assert_eq!(updated.transport, "custom_url");
        assert!(bridge.is_direct_tool_allowed(&updated, McpTokenScope::Full, "write_file", false, true));

        let dummy_tunnel = TunnelStatus {
            mode: "none".to_owned(),
            expose: "public".to_owned(),
            https_port: 443,
            target_port: 8767,
            active: false,
            public_url: None,
            mcp_url: None,
            sse_url: None,
            health_url: None,
            error: None,
            tailscale_available: false,
            cloudflared_available: true,
            ngrok_available: true,
            auth_required: true,
            tailscale_dns: None,
        };
        assert_eq!(
            bridge.effective_mcp_url(&dummy_tunnel).as_deref(),
            Some("https://demo.ngrok-free.app/muse-mcp")
        );
        assert_eq!(
            bridge.effective_public_host().as_deref(),
            Some("demo.ngrok-free.app")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
