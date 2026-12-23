pub mod board;
pub mod harness;
pub mod routes;
pub mod worker;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::Local;
use omni_tools::McpHub;
use serde_json::{Value, json};

use crate::board::SwarmBoardStore;
use crate::harness::{AutomationsStore, TerminalManager, read_settings};
pub use crate::routes::swarm_router;
use crate::worker::dispatch_coordinator_prompt;

pub struct SwarmConfig {
    pub swarm_root: PathBuf,
    pub settings_path: PathBuf,
    pub swarm_port: u16,
    pub gateway_url: String,
    pub gateway_api_key: String,
    pub gateway_api_key_fn: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    pub admin_url: String,
    pub admin_token: String,
    pub admin_token_fn: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    pub mcp_port: u16,
    pub mcp_hub: Option<Arc<McpHub>>,
}

pub struct SwarmState {
    pub board: Arc<SwarmBoardStore>,
    pub terminal: Arc<TerminalManager>,
    pub automations: Arc<AutomationsStore>,
    pub settings_path: PathBuf,
    pub swarm_port: u16,
    pub default_gateway_url: String,
    pub gateway_api_key: String,
    pub gateway_api_key_fn: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    pub admin_url: String,
    pub admin_token: String,
    pub admin_token_fn: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    pub mcp_port: u16,
    pub mcp_hub: Option<Arc<McpHub>>,
    pub http: reqwest::Client,
}

impl SwarmState {
    pub fn new(cfg: SwarmConfig) -> Arc<Self> {
        let board = SwarmBoardStore::new(cfg.swarm_root.clone());
        let automations = AutomationsStore::new(&cfg.swarm_root);
        let terminal = TerminalManager::new();
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_default();
        Arc::new(Self {
            board,
            terminal,
            automations,
            settings_path: cfg.settings_path,
            swarm_port: cfg.swarm_port,
            default_gateway_url: cfg.gateway_url,
            gateway_api_key: cfg.gateway_api_key,
            gateway_api_key_fn: cfg.gateway_api_key_fn,
            admin_url: cfg.admin_url,
            admin_token: cfg.admin_token,
            admin_token_fn: cfg.admin_token_fn,
            mcp_port: cfg.mcp_port,
            mcp_hub: cfg.mcp_hub,
            http,
        })
    }

    pub fn gateway_api_key(&self) -> String {
        if let Some(ref f) = self.gateway_api_key_fn {
            let live = f();
            if !live.trim().is_empty() {
                return live;
            }
        }
        if !self.gateway_api_key.trim().is_empty() {
            return self.gateway_api_key.clone();
        }
        std::env::var("GEMINI_OMNI_API_KEY").unwrap_or_default()
    }

    pub fn admin_token(&self) -> String {
        if let Some(ref f) = self.admin_token_fn {
            let live = f();
            if !live.trim().is_empty() {
                return live;
            }
        }
        self.admin_token.clone()
    }

    pub fn gateway_url(&self) -> String {
        let s = read_settings(&self.settings_path);
        let from_cfg = s
            .get("gateway_url")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if from_cfg.is_empty() {
            self.default_gateway_url.clone()
        } else {
            from_cfg.to_owned()
        }
    }

    pub async fn admin_raw(
        &self,
        method: &str,
        api_path: &str,
        payload: Option<Value>,
        timeout_sec: u64,
    ) -> (u16, String, Vec<u8>) {
        let url = format!("{}{}", self.admin_url.trim_end_matches('/'), api_path);
        let m = reqwest::Method::from_bytes(method.as_bytes()).unwrap_or(reqwest::Method::GET);
        let mut req = self
            .http
            .request(m, &url)
            .header("Accept", "application/json, text/csv, text/plain")
            .header("X-Admin-Token", self.admin_token())
            .timeout(Duration::from_secs(timeout_sec));
        if let Some(p) = payload {
            req = req.json(&p);
        }
        match req.send().await {
            Ok(resp) => {
                let code = resp.status().as_u16();
                let ctype = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("application/json; charset=utf-8")
                    .to_owned();
                let bytes = resp.bytes().await.map(|b| b.to_vec()).unwrap_or_default();
                (code, ctype, bytes)
            }
            Err(e) => {
                let body = serde_json::to_vec(&json!({"error": e.to_string()})).unwrap_or_default();
                (502, "application/json; charset=utf-8".to_owned(), body)
            }
        }
    }

    pub async fn admin_json(
        &self,
        method: &str,
        api_path: &str,
        payload: Option<Value>,
        timeout_sec: u64,
    ) -> (u16, Value) {
        let (code, _, bytes) = self.admin_raw(method, api_path, payload, timeout_sec).await;
        let val = serde_json::from_slice::<Value>(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
        (code, val)
    }
}

pub fn default_swarm_root() -> PathBuf {
    if let Ok(env_dir) = std::env::var("OMNISWARM_SWARM_DIR")
        && !env_dir.trim().is_empty()
    {
        return PathBuf::from(env_dir.trim());
    }
    let home = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    // Preserve existing local swarm rooms if present; fresh installs use ~/.omniswarm/swarms
    let legacy = home.join(".gemini").join("antigravity").join("scratch").join("swarms");
    if legacy.is_dir() {
        return legacy;
    }
    home.join(".omniswarm").join("swarms")
}

pub fn default_settings_path() -> PathBuf {
    let home = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    let legacy = home
        .join(".gemini")
        .join("antigravity")
        .join("scratch")
        .join("gemini-desktop-swarm-settings.json");
    if legacy.is_file() {
        return legacy;
    }
    home.join(".omniswarm").join("settings.json")
}

pub fn execute_automation_now(state: &Arc<SwarmState>, auto_id: &str) -> Result<Value, String> {
    let target = state
        .automations
        .get(auto_id)
        .ok_or_else(|| "NOT_FOUND:Automation tidak ditemukan".to_owned())?;
    let mode = target
        .get("conversation_mode")
        .and_then(|v| v.as_str())
        .unwrap_or("same");
    let ws_dir = target
        .get("workspace_dir")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let name = target
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("Automation");
    let prompt = target
        .get("prompt")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let model = target.get("model").and_then(|v| v.as_str()).unwrap_or("");
    let think = target
        .get("thinking_level")
        .and_then(|v| v.as_str())
        .unwrap_or("medium");
    let mut sid = target
        .get("swarm_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();

    let need_new = mode == "new"
        || sid.is_empty()
        || state
            .board
            .swarm_dir(&sid)
            .map(|d| !d.join("swarm.json").is_file())
            .unwrap_or(true);
    if need_new {
        let created = state
            .board
            .create_swarm(&format!("[Auto] {name}"), "coordinator", ws_dir)?;
        sid = created
            .get("swarm_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_owned();
    }

    let dispatch = dispatch_coordinator_prompt(
        state, &sid, prompt, "main", "web2api", model, think, "", 16, false,
    )?;
    let updated = state.automations.mark_executed(auto_id, &sid, mode);
    Ok(json!({
        "ok": true,
        "swarm_id": sid,
        "automation": updated,
        "dispatch": dispatch,
    }))
}

pub fn start_automation_scheduler(state: Arc<SwarmState>) {
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_secs(15));
        iv.tick().await;
        loop {
            iv.tick().await;
            let now_ep = Local::now().timestamp();
            for item in state.automations.list() {
                if !item.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false) {
                    continue;
                }
                let nxt = item.get("next_run_epoch").and_then(|v| v.as_i64()).unwrap_or(0);
                let last_ep = item.get("last_run_epoch").and_then(|v| v.as_i64()).unwrap_or(0);
                if nxt > 0 && nxt <= now_ep && (now_ep - last_ep) >= 55
                    && let Some(aid) = item.get("id").and_then(|v| v.as_str())
                {
                    let _ = execute_automation_now(&state, aid);
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn test_state(dir: &std::path::Path) -> Arc<SwarmState> {
        SwarmState::new(SwarmConfig {
            swarm_root: dir.join("swarms"),
            settings_path: dir.join("settings.json"),
            swarm_port: 8765,
            gateway_url: "http://127.0.0.1:8081".to_owned(),
            gateway_api_key: String::new(),
            gateway_api_key_fn: None,
            admin_url: "http://127.0.0.1:8768".to_owned(),
            admin_token: "test-token".to_owned(),
            admin_token_fn: None,
            mcp_port: 8767,
            mcp_hub: None,
        })
    }

    #[test]
    fn board_lifecycle_and_automations_schedule() {
        let tmp = std::env::temp_dir().join(format!("omniswarm_test_{}", uuid::Uuid::new_v4().simple()));
        let st = test_state(&tmp);
        let created = st.board.create_swarm("Rust Test Room", "coordinator", "").expect("create");
        let sid = created["swarm_id"].as_str().expect("sid");
        let (entry, mentions, is_done) = st
            .board
            .post_message_raw(sid, "coordinator", "@writer [done] selesai", "main")
            .expect("post");
        assert_eq!(entry["seq"], 1);
        assert_eq!(mentions, vec!["writer".to_owned()]);
        assert!(is_done);

        let auto = st
            .automations
            .create(&json!({
                "name": "Daily Audit",
                "prompt": "Cek status repo",
                "schedule_type": "daily",
                "time_hhmm": "09:00",
                "conversation_mode": "same"
            }))
            .expect("auto");
        assert!(auto["next_run_epoch"].as_i64().unwrap() > Local::now().timestamp());
        let aid = auto["id"].as_str().unwrap();
        let toggled = st.automations.toggle(aid).expect("toggle");
        assert_eq!(toggled["enabled"], false);
        assert!(st.automations.delete(aid));
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn embedded_dashboard_and_api_routes_work() {
        let tmp = std::env::temp_dir().join(format!("omniswarm_http_{}", uuid::Uuid::new_v4().simple()));
        let st = test_state(&tmp);
        let app = swarm_router(Arc::clone(&st));

        // Embedded HTML
        let resp = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let html = String::from_utf8_lossy(&body);
        assert!(html.contains("<title>OmniSwarm</title>"));

        // Embedded avatar
        let resp_av = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/assets/avatars/coordinator.png")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_av.status(), StatusCode::OK);

        // Settings GET & POST
        let resp_set = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/settings")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_set.status(), StatusCode::OK);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn streaming_preview_suppresses_refusal_and_passes_normal_prose() {
        assert!(worker::should_suppress_streaming_preview("Maaf, saya tidak"));
        assert!(worker::should_suppress_streaming_preview(
            "Saya tidak memiliki akses langsung ke sistem file lokal Anda."
        ));
        assert!(worker::should_suppress_streaming_preview(
            "I don't have access to a local desktop client"
        ));
        assert!(worker::should_suppress_streaming_preview(
            "I seem to be encountering an error."
        ));
        assert!(!worker::should_suppress_streaming_preview(
            "Halo! Ada yang bisa saya bantu hari ini?"
        ));
        assert!(!worker::should_suppress_streaming_preview(
            "Folder `D:\\testwarm` berhasil dibuat."
        ));
    }

    #[test]
    fn per_agent_tasks_seed_track_and_finalize() {
        let tmp = std::env::temp_dir().join(format!("omniswarm_tasks_{}", uuid::Uuid::new_v4().simple()));
        let st = test_state(&tmp);
        let created = st.board.create_swarm("Task Test", "coordinator", "").expect("create");
        let sid = created["swarm_id"].as_str().expect("sid");

        // 1. derive_tasks_from_brief parses bulleted brief into multi-item checklist
        let derived = worker::derive_tasks_from_brief("1. Buat CSS\n2. Buat HTML\n3. Buat JS");
        assert_eq!(derived.len(), 3);
        assert_eq!(derived[0]["status"], "in_progress");
        assert_eq!(derived[1]["status"], "pending");

        // 2. spawn_worker_chat (dry_run) seeds tasks on sub-agent automatically
        let _ = worker::spawn_worker_chat(
            &st,
            sid,
            "ui-architect",
            "worker",
            "Buat UI web-gemini",
            "web2api",
            "gemini-helium",
            "",
            "",
            6,
            true,
            None,
        )
        .expect("spawn");
        assert!(st.board.member_has_tasks(sid, "ui-architect"));

        // 3. upsert_auto_task replaces placeholder with concrete deliverables
        st.board.upsert_auto_task(sid, "ui-architect", "Buat/tulis index.html", "done");
        st.board.upsert_auto_task(sid, "ui-architect", "Buat/tulis styles.css", "in_progress");
        st.board.finalize_worker_tasks(sid, "ui-architect", true);

        let snap = st.board.get_snapshot(sid).expect("snap");
        let ui_tasks = snap["members"]["ui-architect"]["tasks"].as_array().expect("tasks");
        assert_eq!(ui_tasks.len(), 2);
        assert_eq!(ui_tasks[0]["status"], "done");
        assert_eq!(ui_tasks[1]["status"], "done");
        assert_eq!(snap["members"]["ui-architect"]["progress"]["done"], 2);
        assert_eq!(snap["members"]["ui-architect"]["progress"]["total"], 2);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn dual_tool_engine_system_prompts_differ() {
        let local_p = worker::build_system_prompt("s1", "coordinator", "coordinator", "D:\\proj", &[], "local");
        let mcp_p = worker::build_system_prompt("s1", "coordinator", "coordinator", "D:\\proj", &[], "mcp_connector");
        assert!(local_p.contains("swarm_task"));
        assert!(local_p.contains("do not invoke external web UI connectors"));
        assert!(mcp_p.contains("Official Gemini MCP Connector"));
        assert!(mcp_p.contains("agy_run_command"));
        assert!(mcp_p.contains("NEVER output raw `<omni_call_...>`"));
    }
}
