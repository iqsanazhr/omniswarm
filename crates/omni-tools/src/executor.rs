use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use omni_core::config::{OmniConfig, PolicyAction};
use omni_core::security::{
    ApprovalStore, CommandGuard, RateLimiter, SecretScrubber, check_access_scope, check_path_access,
};
use omni_core::tool_registry::{ToolRegistry, ToolSource};
use omni_core::{OmniDb, ToolSpec};
use omni_egress::EgressPolicy;
use omni_proc::ProcessSupervisor;
use omni_skills::{SkillIndex, ToolSearchIndex, compact_tool_output, ctx_query};
use rusqlite::params;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use uuid::Uuid;

use crate::cdp_browser::CdpBrowserManager;
use crate::fs_tools::{
    ReadCache, handle_delete_path, handle_edit_file, handle_list_directory, handle_move_path,
    handle_read_file, handle_read_image, handle_search_files, handle_write_file,
    handle_write_template_file,
};
use crate::git_obsidian::{handle_git, handle_obsidian};
use crate::gui_tools::handle_gui_tool;
use crate::mcp_hub::McpHub;
use crate::sys_tools::handle_sys_tool;
use crate::undo::UndoManager;

#[derive(Debug, Clone, Serialize)]
pub struct ToolExecResult {
    pub ok: bool,
    pub output: String,
    pub approval_ticket: Option<String>,
}

pub type ApprovalWaiters = Arc<AsyncMutex<HashMap<String, oneshot::Sender<bool>>>>;
pub type ApprovalCallback = Arc<dyn Fn(String, String, String) + Send + Sync>;

fn unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub struct ToolExecutor {
    pub base_dir: PathBuf,
    pub config: Arc<RwLock<OmniConfig>>,
    pub db: Arc<Mutex<OmniDb>>,
    pub registry: Arc<ToolRegistry>,
    pub supervisor: Arc<ProcessSupervisor>,
    pub scrubber: Arc<RwLock<Arc<SecretScrubber>>>,
    pub rate_limiter: Arc<RateLimiter>,
    pub read_cache: Arc<Mutex<ReadCache>>,
    pub undo: Arc<UndoManager>,
    pub browser: Arc<CdpBrowserManager>,
    pub mcp_hub: Arc<McpHub>,
    pub approval_waiters: ApprovalWaiters,
    pub on_approval_created: Option<ApprovalCallback>,
}

impl ToolExecutor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        base_dir: PathBuf,
        config: Arc<RwLock<OmniConfig>>,
        db: Arc<Mutex<OmniDb>>,
        registry: Arc<ToolRegistry>,
        supervisor: Arc<ProcessSupervisor>,
        scrubber: Arc<RwLock<Arc<SecretScrubber>>>,
        egress_policy: Arc<EgressPolicy>,
        approval_waiters: ApprovalWaiters,
    ) -> Self {
        let (cache_bytes, undo_max) = {
            let g = config.read().unwrap_or_else(|e| e.into_inner());
            (g.server.read_cache_max_bytes, g.security.undo_max_snapshots)
        };
        Self {
            read_cache: Arc::new(Mutex::new(ReadCache::new(cache_bytes))),
            undo: Arc::new(UndoManager::new(base_dir.join("undo"), undo_max)),
            browser: Arc::new(CdpBrowserManager::new(egress_policy)),
            mcp_hub: Arc::new(McpHub::new(&base_dir)),
            base_dir,
            config,
            db,
            registry,
            supervisor,
            scrubber,
            rate_limiter: Arc::new(RateLimiter::new(60, 300, 2000)),
            approval_waiters,
            on_approval_created: None,
        }
    }

    pub fn scrubber_snapshot(&self) -> Arc<SecretScrubber> {
        self.scrubber
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub async fn execute(
        &self,
        tool_name: &str,
        args: &Value,
        approval_ticket: Option<&str>,
    ) -> ToolExecResult {
        if let Err(e) = self.rate_limiter.check() {
            return ToolExecResult {
                ok: false,
                output: e.to_string(),
                approval_ticket: None,
            };
        }

        let cfg = self.config.read().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(spec) = self.registry.get(tool_name) else {
            return ToolExecResult {
                ok: false,
                output: format!("ERROR: Unknown tool '{tool_name}' (fail-closed)."),
                approval_ticket: None,
            };
        };

        let policy = self.registry.effective_policy(tool_name, &cfg);
        if policy == PolicyAction::Deny {
            self.audit("policy_denied", "tool", &format!("tool={tool_name}"));
            return ToolExecResult {
                ok: false,
                output: format!("ERROR: Tool '{tool_name}' is blocked by security policy (deny)."),
                approval_ticket: None,
            };
        }

        if let Err(e) = check_access_scope(&spec, args, &cfg) {
            let msg = e.to_string();
            self.audit("scope_denied", "tool", &format!("tool={tool_name} err={msg}"));
            return ToolExecResult {
                ok: false,
                output: msg,
                approval_ticket: None,
            };
        }

        // Approval Gate for `ask` policy
        if policy == PolicyAction::Ask {
            let args_canonical = args.to_string();
            let now = unix_secs();
            let mut approved = false;

            if let Some(tid) = approval_ticket
                && let Ok(db_g) = self.db.lock()
                && ApprovalStore::consume_approved_ticket(
                    &db_g,
                    tid,
                    tool_name,
                    &args_canonical,
                    now,
                )
                .unwrap_or(false)
            {
                approved = true;
            }

            if !approved {
                let appr_id = format!("appr_{}", &Uuid::new_v4().simple().to_string()[..10]);
                let risk_str = format!("{:?}", spec.risk_tier).to_ascii_lowercase();
                if let Ok(db_g) = self.db.lock() {
                    let _ = ApprovalStore::create_pending(
                        &db_g,
                        &appr_id,
                        tool_name,
                        &args_canonical,
                        &risk_str,
                        now,
                        cfg.security.approval_timeout_seconds as i64,
                    );
                }

                let (tx, rx) = oneshot::channel::<bool>();
                {
                    let mut waiters = self.approval_waiters.lock().await;
                    waiters.insert(appr_id.clone(), tx);
                }
                if let Some(ref cb) = self.on_approval_created {
                    cb(
                        appr_id.clone(),
                        tool_name.to_owned(),
                        args_canonical.clone(),
                    );
                }

                let wait_dur = Duration::from_secs(cfg.security.approval_timeout_seconds.max(1));
                let decision = tokio::time::timeout(wait_dur, rx).await;
                {
                    let mut waiters = self.approval_waiters.lock().await;
                    waiters.remove(&appr_id);
                }

                match decision {
                    Ok(Ok(true)) => {
                        if let Ok(db_g) = self.db.lock() {
                            let _ = ApprovalStore::consume_approved_ticket(
                                &db_g,
                                &appr_id,
                                tool_name,
                                &args_canonical,
                                unix_secs(),
                            );
                        }
                    }
                    Ok(Ok(false)) => {
                        return ToolExecResult {
                            ok: false,
                            output: format!(
                                "ERROR: Tool '{tool_name}' denied by admin ({appr_id})."
                            ),
                            approval_ticket: None,
                        };
                    }
                    _ => {
                        if let Ok(db_g) = self.db.lock() {
                            let _ = ApprovalStore::mark_pending_ticket(
                                &db_g,
                                &appr_id,
                                300,
                                unix_secs(),
                            );
                        }
                        return ToolExecResult {
                            ok: false,
                            output: format!(
                                "APPROVAL_PENDING: Tool '{tool_name}' requires approval. Approve ticket '{appr_id}' in Dashboard/Telegram and retry with approval_ticket='{appr_id}'."
                            ),
                            approval_ticket: Some(appr_id),
                        };
                    }
                }
            }
        }

        let raw_res = self.dispatch(&spec, args, &cfg).await;
        let scrubber = self.scrubber_snapshot();
        match raw_res {
            Ok(out) => {
                let sanitized = scrubber.sanitize(&out);
                let final_out = if cfg.features.output_compaction_threshold_bytes > 0
                    && sanitized.len() > cfg.features.output_compaction_threshold_bytes
                    && !matches!(
                        tool_name,
                        "read_image"
                            | "take_screenshot"
                            | "browser_screenshot"
                            | "clipboard_image"
                            | "agent_bootstrap"
                    ) {
                    if let Ok(db_g) = self.db.lock() {
                        compact_tool_output(
                            &db_g,
                            "default",
                            tool_name,
                            &sanitized,
                            cfg.features.output_compaction_threshold_bytes,
                        )
                        .map(|c| c.preview)
                        .unwrap_or(sanitized)
                    } else {
                        sanitized
                    }
                } else {
                    sanitized
                };
                self.audit("tool_ok", "tool", &format!("tool={tool_name}"));
                ToolExecResult {
                    ok: true,
                    output: final_out,
                    approval_ticket: None,
                }
            }
            Err(err) => {
                let sanitized_err = scrubber.sanitize(&err);
                self.audit(
                    "tool_err",
                    "tool",
                    &format!("tool={tool_name} err={sanitized_err}"),
                );
                ToolExecResult {
                    ok: false,
                    output: sanitized_err,
                    approval_ticket: None,
                }
            }
        }
    }

    async fn dispatch(
        &self,
        spec: &ToolSpec,
        args: &Value,
        cfg: &OmniConfig,
    ) -> Result<String, String> {
        let scrubber = self.scrubber_snapshot();
        if spec.source == ToolSource::ExternalMcp {
            return self
                .mcp_hub
                .call_external(&spec.name, args, &scrubber)
                .await;
        }

        match spec.name.as_str() {
            // File tools
            "read_file" => handle_read_file(args, &self.base_dir, cfg, &self.read_cache),
            "write_file" => handle_write_file(args, &self.base_dir, cfg, &self.undo, &self.db),
            "write_template_file" => handle_write_template_file(
                args,
                &self.base_dir,
                cfg,
                &scrubber,
                &self.undo,
                &self.db,
            ),
            "edit_file" => handle_edit_file(args, &self.base_dir, cfg, &self.undo, &self.db),
            "list_directory" => handle_list_directory(args, &self.base_dir, cfg),
            "search_files" => handle_search_files(args, &self.base_dir, cfg),
            "delete_path" => handle_delete_path(args, &self.base_dir, cfg, &self.undo, &self.db),
            "move_path" => handle_move_path(args, &self.base_dir, cfg, &self.undo, &self.db),
            "read_image" => handle_read_image(args, &self.base_dir, cfg),

            // Shell / Jobs
            "run_command" => {
                let cmd = args.get("command").and_then(Value::as_str).unwrap_or("");
                let cwd_raw = args.get("cwd").and_then(Value::as_str).unwrap_or(".");
                let guard = CommandGuard::new(&cfg.security.command_denylist_regex)
                    .map_err(|e| format!("ERROR: {e}"))?;
                guard.check(cmd).map_err(|e| e.to_string())?;
                let cwd = check_path_access(cwd_raw, &self.base_dir, cfg, false)
                    .map_err(|e| e.to_string())?;
                let timeout_sec = args.get("timeout").and_then(Value::as_u64).unwrap_or(120);
                let res = self
                    .supervisor
                    .run_command_with_soft_timeout(
                        cmd,
                        &cwd,
                        cfg.server.sync_command_soft_timeout,
                        timeout_sec,
                        Arc::clone(&scrubber),
                        Some(Arc::clone(&self.db)),
                    )
                    .await
                    .map_err(|e| format!("ERROR: {e}"))?;
                serde_json::to_string_pretty(&res).map_err(|e| format!("ERROR: {e}"))
            }
            "start_job" => {
                let cmd = args.get("command").and_then(Value::as_str).unwrap_or("");
                let cwd_raw = args.get("cwd").and_then(Value::as_str).unwrap_or(".");
                let guard = CommandGuard::new(&cfg.security.command_denylist_regex)
                    .map_err(|e| format!("ERROR: {e}"))?;
                guard.check(cmd).map_err(|e| e.to_string())?;
                let cwd = check_path_access(cwd_raw, &self.base_dir, cfg, false)
                    .map_err(|e| e.to_string())?;
                let jid = self
                    .supervisor
                    .start_job(
                        cmd,
                        &cwd,
                        900,
                        Arc::clone(&scrubber),
                        Some(Arc::clone(&self.db)),
                    )
                    .map_err(|e| format!("ERROR: {e}"))?;
                Ok(json!({"job_id": jid, "status": "running"}).to_string())
            }
            "get_job_output" => {
                let jid = args.get("job_id").and_then(Value::as_str).unwrap_or("");
                let rec = self
                    .supervisor
                    .get_job(jid)
                    .ok_or_else(|| format!("ERROR: Job '{jid}' not found."))?;
                let out = self
                    .supervisor
                    .get_job_output(jid, 32_000)
                    .unwrap_or_default();
                Ok(json!({"job": rec, "output": out}).to_string())
            }
            "list_jobs" => serde_json::to_string_pretty(&self.supervisor.list_jobs())
                .map_err(|e| format!("ERROR: {e}")),
            "stop_job" => {
                let jid = args.get("job_id").and_then(Value::as_str).unwrap_or("");
                if self.supervisor.stop_job(jid) {
                    Ok(format!("Stop requested for job {jid}"))
                } else {
                    Err(format!("ERROR: Job '{jid}' is not running."))
                }
            }

            // Git & Obsidian
            "git_status" | "git_diff" | "git_branch" | "git_commit" => {
                handle_git(&spec.name, args, &self.base_dir, cfg)
            }
            "obsidian_list" | "obsidian_search" | "obsidian_read" | "obsidian_write" => {
                handle_obsidian(&spec.name, args, &self.base_dir, cfg, &self.undo, &self.db)
            }

            // System & Context
            "get_system_info" | "list_processes" | "kill_process" | "get_battery_info"
            | "open_application" | "set_volume" | "lock_screen" | "prevent_sleep"
            | "notify_user" | "memory_read" | "memory_write" | "prompt_list" | "prompt_get" => {
                handle_sys_tool(&spec.name, args, &self.base_dir, cfg, &scrubber, 0)
            }
            "agent_bootstrap" => {
                let count = self
                    .db
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.conn()
                            .query_row("SELECT count(*) FROM skills_meta", [], |r| {
                                r.get::<_, i64>(0)
                            })
                            .ok()
                    })
                    .unwrap_or(0) as usize;
                handle_sys_tool(&spec.name, args, &self.base_dir, cfg, &scrubber, count)
            }

            // GUI / UIA (blocking desktop operations run in spawn_blocking)
            "take_screenshot" | "get_screen_info" | "list_windows" | "focus_window"
            | "close_window" | "wait_for_window" | "resize_move_window" | "set_window_state"
            | "sleep_seconds" | "mouse_move" | "mouse_click" | "mouse_drag" | "mouse_scroll"
            | "type_text" | "press_key" | "clipboard_read" | "clipboard_write"
            | "clipboard_history" | "clipboard_image" | "inspect_ui" | "click_element" => {
                let tname = spec.name.clone();
                let a = args.clone();
                let shots = self.base_dir.join("shots");
                let sc = Arc::clone(&scrubber);
                tokio::task::spawn_blocking(move || handle_gui_tool(&tname, &a, &shots, &sc))
                    .await
                    .map_err(|e| format!("ERROR: {e}"))?
            }

            // Browser (CDP)
            "browser_open" | "browser_click" | "browser_type" | "browser_read"
            | "browser_screenshot" | "browser_close" => self.browser.handle(&spec.name, args).await,

            // Skills & Dynamic Discovery meta-tools
            "skill_search" => {
                let q = args.get("query").and_then(Value::as_str).unwrap_or("");
                let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(5) as usize;
                let db_g = self.db.lock().map_err(|_| "db lock".to_owned())?;
                let hits =
                    SkillIndex::search(&db_g, q, limit).map_err(|e| format!("ERROR: {e}"))?;
                serde_json::to_string_pretty(&hits).map_err(|e| format!("ERROR: {e}"))
            }
            "skill_load" => {
                let name = args.get("name").and_then(Value::as_str).unwrap_or("");
                let db_g = self.db.lock().map_err(|_| "db lock".to_owned())?;
                let skill = SkillIndex::load(&db_g, name, cfg.skills.max_skill_bytes)
                    .map_err(|e| format!("ERROR: {e}"))?;
                serde_json::to_string_pretty(&skill).map_err(|e| format!("ERROR: {e}"))
            }
            "skill_read_resource" => {
                let name = args.get("name").and_then(Value::as_str).unwrap_or("");
                let rel = args.get("rel_path").and_then(Value::as_str).unwrap_or("");
                let db_g = self.db.lock().map_err(|_| "db lock".to_owned())?;
                SkillIndex::read_resource(&db_g, name, rel, cfg.skills.max_skill_bytes)
                    .map_err(|e| format!("ERROR: {e}"))
            }
            "tool_search" => {
                let q = args.get("query").and_then(Value::as_str).unwrap_or("");
                let top_k = args.get("limit").and_then(Value::as_u64).unwrap_or(6) as usize;
                let hits = ToolSearchIndex::search(&self.registry.list_all(), q, top_k);
                let out: Vec<Value> = hits
                    .into_iter()
                    .map(|t| {
                        json!({
                            "name": t.name,
                            "category": t.category,
                            "risk_tier": t.risk_tier,
                            "description": t.description,
                        })
                    })
                    .collect();
                Ok(serde_json::to_string_pretty(&out).unwrap())
            }
            "ctx_query" => {
                let ref_id = args.get("ref_id").and_then(Value::as_str).unwrap_or("");
                let query = args.get("query").and_then(Value::as_str).unwrap_or("");
                let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(5) as usize;
                let db_g = self.db.lock().map_err(|_| "db lock".to_owned())?;
                let hits =
                    ctx_query(&db_g, ref_id, query, limit).map_err(|e| format!("ERROR: {e}"))?;
                serde_json::to_string_pretty(&hits).map_err(|e| format!("ERROR: {e}"))
            }

            other => Err(format!("ERROR: Tool '{other}' has no handler.")),
        }
    }

    fn audit(&self, action: &str, actor: &str, detail: &str) {
        if let Ok(g) = self.db.lock() {
            let _ = g.conn().execute(
                "INSERT INTO audit_events (ts, action, actor, detail) VALUES (?1, ?2, ?3, ?4)",
                params![unix_secs(), action, actor, detail],
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use omni_core::config::ScopeMode;

    #[tokio::test]
    async fn test_executor_pipeline_read_write_undo_and_approval_ticket() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("omni_exec_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&base);

        let mut cfg = OmniConfig::default();
        cfg.security.path_denylist.clear();
        cfg.security.access_scope.mode = ScopeMode::Project;
        cfg.security.access_scope.allowed_projects = vec![base.display().to_string()];
        cfg.security.approval_timeout_seconds = 1;

        let db = Arc::new(Mutex::new(OmniDb::open_in_memory().unwrap()));
        let reg = Arc::new(ToolRegistry::new());
        let sup = Arc::new(ProcessSupervisor::new(base.join("logs")));
        let scrubber = Arc::new(RwLock::new(Arc::new(SecretScrubber::new(&[]))));
        let waiters: ApprovalWaiters = Arc::new(AsyncMutex::new(HashMap::new()));

        let exec = ToolExecutor::new(
            base.clone(),
            Arc::new(RwLock::new(cfg)),
            Arc::clone(&db),
            reg,
            sup,
            scrubber,
            Arc::new(EgressPolicy::default()),
            waiters,
        );

        let file_p = base.join("demo.txt").to_string_lossy().into_owned();
        let w_args = json!({"path": file_p, "content": "hello omni"});

        // First call times out into pending_ticket
        let r1 = exec.execute("write_file", &w_args, None).await;
        assert!(!r1.ok);
        let ticket = r1.approval_ticket.expect("ticket issued");

        // Admin approves ticket
        {
            let db_g = db.lock().unwrap();
            assert!(ApprovalStore::decide(&db_g, &ticket, true, "admin", unix_secs()).unwrap());
        }

        // Retry with ticket succeeds!
        let r2 = exec.execute("write_file", &w_args, Some(&ticket)).await;
        assert!(r2.ok, "expected ok, got: {}", r2.output);

        // Read back via read_file
        let r3 = exec
            .execute(
                "read_file",
                &json!({"path": base.join("demo.txt").to_string_lossy()}),
                None,
            )
            .await;
        assert!(r3.ok);
        assert!(r3.output.contains("hello omni"));

        // Undo removes newly created file
        assert_eq!(exec.undo.list(&db).len(), 1);
        let _ = std::fs::remove_dir_all(&base);
    }
}
