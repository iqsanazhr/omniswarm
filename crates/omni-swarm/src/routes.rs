use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, get, post};
use futures_util::Stream;
use rust_embed::Embed;
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

use crate::SwarmState;
use crate::harness::{
    git_diff, git_revert_file, git_status, list_workspace_tree, read_settings, read_workspace_file,
    resolve_workspace_dir, save_settings,
};
use crate::worker::{
    compact_session, dispatch_confirmation_response, dispatch_coordinator_prompt, execute_tool,
    post_message_with_p2p, session_path, spawn_worker_chat,
};

#[derive(Embed)]
#[folder = "assets/"]
struct SwarmAssets;

const ALLOWED_AVATARS: &[&str] = &[
    "coordinator.png",
    "writer.png",
    "verifier.png",
    "researcher.png",
    "blocked.png",
    "user.png",
    "coordinator.svg",
    "writer.svg",
    "verifier.svg",
    "researcher.svg",
    "blocked.svg",
    "user.svg",
];

fn json_resp(status: StatusCode, body: Value) -> Response {
    let raw = serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(raw))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn err_status(e: &str) -> (StatusCode, String) {
    if let Some(msg) = e.strip_prefix("NOT_FOUND:") {
        (StatusCode::NOT_FOUND, msg.to_owned())
    } else if let Some(msg) = e.strip_prefix("FORBIDDEN:") {
        (StatusCode::FORBIDDEN, msg.to_owned())
    } else {
        (StatusCode::BAD_REQUEST, e.to_owned())
    }
}

pub fn swarm_router(state: Arc<SwarmState>) -> Router {
    Router::new()
        .route("/", get(get_index))
        .route("/index.html", get(get_index))
        .route("/assets/avatars/{name}", get(get_avatar))
        .route("/api/events", get(get_events_sse))
        .route("/api/settings", get(get_settings).post(post_settings))
        .route("/api/services/status", get(get_services_status))
        .route("/api/gateway/status", get(get_gateway_health))
        .route("/api/gateway/health", get(get_gateway_health))
        .route("/api/open-external", post(post_open_external))
        .route("/api/file-preview", get(handle_file_preview).post(handle_file_preview))
        // Swarms & Workers
        .route("/api/swarms", get(list_swarms).post(create_swarm))
        .route("/api/swarms/{sid}", get(get_swarm))
        .route("/api/swarms/{sid}/pin", post(pin_swarm))
        .route("/api/swarms/{sid}/archive", post(archive_swarm))
        .route("/api/swarms/{sid}/delete", post(delete_swarm))
        .route("/api/swarms/{sid}/workspace", post(set_workspace))
        .route("/api/swarms/{sid}/post", post(post_swarm_message))
        .route("/api/swarms/{sid}/confirm", post(confirm_swarm_tool))
        .route("/api/swarms/{sid}/spawn", post(spawn_swarm_worker))
        .route("/api/swarms/{sid}/compact", post(compact_swarm_session))
        .route("/api/swarms/{sid}/undo", post(undo_swarm_file))
        .route("/api/swarms/{sid}/workers/{wname}/session", get(get_worker_session))
        .route("/api/swarms/{sid}/workers/{wname}/stop", post(stop_swarm_worker))
        // Workspace, Git, Terminal
        .route("/api/workspace/tree", get(get_workspace_tree))
        .route("/api/workspace/file", get(get_workspace_file))
        .route("/api/workspace/rules", get(get_workspace_rules).post(post_workspace_rules))
        .route("/api/workspace/browse", post(post_workspace_browse))
        .route("/api/workspace/git-status", get(get_git_status))
        .route("/api/workspace/git-diff", get(get_git_diff))
        .route("/api/workspace/git-revert", post(post_git_revert))
        .route("/api/terminal/sessions", get(get_terminal_sessions))
        .route("/api/terminal/run", post(post_terminal_run))
        .route("/api/terminal/{tid}/kill", post(post_terminal_kill))
        // Automations
        .route("/api/automations", get(list_automations).post(create_automation))
        .route("/api/automations/{aid}/update", post(update_automation))
        .route("/api/automations/{aid}/run", post(run_automation_now))
        .route("/api/automations/{aid}/toggle", post(toggle_automation))
        .route("/api/automations/{aid}/delete", post(delete_automation))
        // Unified Omni Admin Proxy (in-process Admin API)
        .route("/api/omni/raw/{*sub}", any(proxy_omni_raw))
        .route("/api/omni/usage", get(get_omni_usage))
        .route("/api/omni/native-status", get(get_omni_native_status))
        .route("/api/omni/native-warm", post(post_omni_native_warm))
        .route("/api/omni/native-login", post(post_omni_native_login))
        .route("/api/omni/native-sync", post(post_omni_native_sync))
        .route("/api/omni/accounts", get(get_omni_accounts))
        .route("/api/omni/accounts/{aid}/patch", post(patch_omni_account))
        .route("/api/omni/accounts/{aid}/delete", post(delete_omni_account))
        .route("/api/omni/plugins", get(get_omni_plugins))
        .route("/api/omni/plugins/sync", post(sync_omni_plugins))
        .route("/api/omni/plugins/{pid}/enable", post(enable_omni_plugin))
        .route("/api/omni/plugins/{pid}/disable", post(disable_omni_plugin))
        .route("/api/omni/skills", get(search_omni_skills))
        .route("/api/omni/skills/sync", post(sync_omni_skills))
        .route("/api/omni/skills/{sname}", get(get_omni_skill))
        .route("/api/omni/jobs", get(get_omni_jobs))
        .route("/api/omni/jobs/{jid}/stop", post(stop_omni_job))
        .route("/api/omni/undo", get(get_omni_undo))
        .route("/api/omni/undo/{uid}/restore", post(restore_omni_undo))
        .with_state(state)
}

async fn get_index() -> impl IntoResponse {
    match SwarmAssets::get("dashboard.html") {
        Some(f) => {
            let html = String::from_utf8_lossy(f.data.as_ref()).into_owned();
            (
                [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
                Html(html),
            )
                .into_response()
        }
        None => (StatusCode::NOT_FOUND, "dashboard.html missing").into_response(),
    }
}

async fn get_avatar(AxumPath(name): AxumPath<String>) -> Response {
    if !ALLOWED_AVATARS.contains(&name.as_str()) {
        return json_resp(StatusCode::NOT_FOUND, json!({"ok": false, "error": "Avatar not found"}));
    }
    let asset_path = format!("avatars/{name}");
    match SwarmAssets::get(&asset_path) {
        Some(f) => {
            let ctype = if name.ends_with(".svg") {
                "image/svg+xml; charset=utf-8"
            } else {
                "image/png"
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, ctype)
                .header(header::CACHE_CONTROL, "public, max-age=3600")
                .body(Body::from(f.data.into_owned()))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        None => json_resp(StatusCode::NOT_FOUND, json!({"ok": false, "error": "Asset missing"})),
    }
}

async fn get_events_sse(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let sid = q.get("swarm_id").cloned().unwrap_or_default().trim().to_owned();
    let rx = state.board.subscribe();

    let make_payload = {
        let st = Arc::clone(&state);
        let sid_c = sid.clone();
        move || -> String {
            let swarms = st
                .board
                .list_swarms()
                .get("swarms")
                .cloned()
                .unwrap_or_else(|| json!([]));
            let mut payload = json!({"swarms": swarms});
            if !sid_c.is_empty()
                && let Ok(snap) = st.board.get_snapshot(&sid_c)
                && let Some(m) = payload.as_object_mut()
            {
                m.insert("snapshot".to_owned(), snap);
            }
            payload.to_string()
        }
    };

    let initial = tokio_stream::once(Ok(Event::default().data(make_payload())));
    let updates = BroadcastStream::new(rx).filter_map(move |item| {
        if item.is_ok() {
            Some(Ok(Event::default().data(make_payload())))
        } else {
            None
        }
    });

    Sse::new(initial.chain(updates)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(5))
            .text("keepalive"),
    )
}

async fn get_settings(State(state): State<Arc<SwarmState>>) -> Response {
    json_resp(StatusCode::OK, json!({"ok": true, "settings": read_settings(&state.settings_path)}))
}

async fn post_settings(State(state): State<Arc<SwarmState>>, axum::Json(body): axum::Json<Value>) -> Response {
    let saved = save_settings(&state.settings_path, &body);
    json_resp(StatusCode::OK, json!({"ok": true, "settings": saved}))
}

async fn check_gateway_health(state: &SwarmState) -> Value {
    let url = state.gateway_url();
    let probe = format!("{}/", url.trim_end_matches('/'));
    let mut req = state.http.get(&probe).timeout(Duration::from_secs(3));
    let gw_key = state.gateway_api_key();
    if !gw_key.is_empty() {
        req = req.header("Authorization", format!("Bearer {gw_key}"));
    }
    match req.send().await {
        Ok(resp) => {
            let code = resp.status().as_u16();
            let online = (200..300).contains(&code);
            let data = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
            json!({
                "ok": online,
                "online": online,
                "url": url,
                "status_code": code,
                "name": data.get("name"),
                "version": data.get("version"),
                "account_tier": data.get("account_tier"),
                "catalog_source": data.get("catalog_source"),
                "models": data.get("models").cloned().unwrap_or_else(|| json!([])),
            })
        }
        Err(e) => json!({
            "ok": false,
            "online": false,
            "url": url,
            "error": e.to_string(),
            "models": [],
        }),
    }
}

async fn get_gateway_health(State(state): State<Arc<SwarmState>>) -> Response {
    json_resp(StatusCode::OK, check_gateway_health(&state).await)
}

async fn get_services_status(State(state): State<Arc<SwarmState>>) -> Response {
    let gw = check_gateway_health(&state).await;
    let settings = read_settings(&state.settings_path);
    json_resp(
        StatusCode::OK,
        json!({
            "ok": true,
            "swarm_board": {"online": true, "url": format!("http://127.0.0.1:{}", state.swarm_port)},
            "gemini_omni": gw,
            "agy_bridge": {"online": true, "port": state.mcp_port, "mcp_url": format!("http://127.0.0.1:{}/mcp", state.mcp_port)},
            "settings": settings,
        }),
    )
}

async fn post_open_external(axum::Json(body): axum::Json<Value>) -> Response {
    let target_url = body.get("url").and_then(|v| v.as_str()).unwrap_or("").trim();
    if !target_url.starts_with("https://gemini.google.com") {
        return json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "URL tidak diizinkan"}));
    }
    #[cfg(windows)]
    let open_res = std::process::Command::new("cmd")
        .args(["/C", "start", "", target_url])
        .spawn();
    #[cfg(not(windows))]
    let open_res = std::process::Command::new("xdg-open").arg(target_url).spawn();
    match open_res {
        Ok(_) => json_resp(StatusCode::OK, json!({"ok": true, "url": target_url})),
        Err(e) => json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({"ok": false, "error": e.to_string()})),
    }
}

async fn handle_file_preview(Query(q): Query<HashMap<String, String>>) -> Response {
    let raw_path = q.get("path").cloned().unwrap_or_default().trim().to_owned();
    if raw_path.is_empty() {
        return json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "path is required"}));
    }
    let target = crate::board::clean_canonical(std::path::Path::new(&raw_path));
    if !target.is_file() {
        return json_resp(StatusCode::NOT_FOUND, json!({"ok": false, "error": "File not found"}));
    }
    let mut mode = "content";
    let mut content = String::new();
    if let Some(parent) = target.parent() {
        let mut cmd = std::process::Command::new("git");
        cmd.args(["-C", &parent.to_string_lossy(), "diff", "--", &target.to_string_lossy()]);
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0800_0000);
        }
        if let Ok(out) = cmd.output()
            && out.status.success()
        {
            let diff_txt = String::from_utf8_lossy(&out.stdout).to_string();
            if !diff_txt.trim().is_empty() {
                mode = "diff";
                content = diff_txt.chars().take(16000).collect();
            }
        }
    }
    if content.is_empty() {
        match fs::read_to_string(&target) {
            Ok(txt) => content = txt.chars().take(16000).collect(),
            Err(e) => return json_resp(StatusCode::OK, json!({"ok": false, "error": e.to_string()})),
        }
    }
    json_resp(
        StatusCode::OK,
        json!({
            "ok": true,
            "path": target.to_string_lossy().to_string(),
            "name": target.file_name().and_then(|s| s.to_str()).unwrap_or(""),
            "mode": mode,
            "content": content,
        }),
    )
}

// ==================== SWARMS & WORKERS ====================

async fn list_swarms(State(state): State<Arc<SwarmState>>) -> Response {
    json_resp(StatusCode::OK, state.board.list_swarms())
}

async fn create_swarm(State(state): State<Arc<SwarmState>>, axum::Json(body): axum::Json<Value>) -> Response {
    let title = body.get("title").and_then(|v| v.as_str()).unwrap_or("New Swarm");
    let ws = body.get("workspace_dir").and_then(|v| v.as_str()).unwrap_or("");
    match state.board.create_swarm(title, "coordinator", ws) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": e})),
    }
}

async fn get_swarm(State(state): State<Arc<SwarmState>>, AxumPath(sid): AxumPath<String>) -> Response {
    match state.board.get_snapshot(&sid) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

async fn pin_swarm(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let pinned = body.get("pinned").and_then(|v| v.as_bool()).unwrap_or(true);
    match state.board.pin_swarm(&sid, pinned) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

async fn archive_swarm(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let archived = body.get("archived").and_then(|v| v.as_bool()).unwrap_or(true);
    match state.board.archive_swarm(&sid, archived) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

async fn delete_swarm(State(state): State<Arc<SwarmState>>, AxumPath(sid): AxumPath<String>) -> Response {
    match state.board.delete_swarm(&sid) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": e})),
    }
}

async fn set_workspace(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let ws = body.get("workspace_dir").and_then(|v| v.as_str()).unwrap_or("");
    match state.board.set_workspace(&sid, ws) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": e})),
    }
}

async fn post_swarm_message(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let send_to_desktop = body.get("send_to_desktop").and_then(|v| v.as_bool()).unwrap_or(false)
        || body.get("auto_dispatch").and_then(|v| v.as_bool()).unwrap_or(false);

    if send_to_desktop {
        let cfg = read_settings(&state.settings_path);
        let raw_msg = body.get("text").and_then(|v| v.as_str()).unwrap_or("");
        if let Some(imgs) = body.get("images").and_then(|v| v.as_array())
            && !imgs.is_empty()
            && let Ok(sdir) = state.board.swarm_dir(&sid)
        {
            let clean_imgs: Vec<String> = imgs
                .iter()
                .take(4)
                .filter_map(|v| v.as_str())
                .filter(|s| s.starts_with("data:image/"))
                .map(|s| s.to_owned())
                .collect();
            let _ = fs::write(
                sdir.join("pending_images.json"),
                serde_json::to_string(&clean_imgs).unwrap_or_default(),
            );
        }
        let eff_mode = body
            .get("mode")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| cfg.get("default_worker_mode").and_then(|v| v.as_str()))
            .unwrap_or("web2api")
            .to_owned();
        let mut eff_model = body
            .get("model")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| cfg.get("default_model").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_owned();
        let mut eff_think = body
            .get("thinking_level")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| cfg.get("thinking_level").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_owned();
        let mut eff_steps = body
            .get("max_steps")
            .and_then(|v| v.as_u64())
            .or_else(|| cfg.get("max_steps").and_then(|v| v.as_u64()))
            .unwrap_or(12) as usize;
        let mut eff_task_mode = body
            .get("task_mode")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let low = raw_msg.to_ascii_lowercase();
        if low.contains("/goal") {
            eff_steps = eff_steps.max(24);
        }
        if low.starts_with("/task") || low.contains(" /task ") {
            eff_task_mode = true;
            eff_steps = eff_steps.max(20);
        }
        if low.contains("/boost") {
            eff_model = "gemini-4-neon".to_owned();
            eff_think = "high".to_owned();
            eff_steps = eff_steps.max(20);
        }
        if eff_task_mode
            && !eff_model.is_empty()
            && !eff_model.to_ascii_lowercase().ends_with("-task")
            && !eff_model.eq_ignore_ascii_case("gemini-auto")
        {
            eff_model = format!("{eff_model}-task");
        }
        let ch = body.get("channel").and_then(|v| v.as_str()).unwrap_or("main");
        let acc = body.get("account_id").and_then(|v| v.as_str()).unwrap_or("");
        let dry = body.get("dry_run").and_then(|v| v.as_bool()).unwrap_or(false);
        match dispatch_coordinator_prompt(
            &state, &sid, raw_msg, ch, &eff_mode, &eff_model, &eff_think, acc, eff_steps, dry,
        ) {
            Ok(v) => json_resp(StatusCode::OK, v),
            Err(e) => {
                let (st, msg) = err_status(&e);
                json_resp(st, json!({"ok": false, "error": msg}))
            }
        }
    } else {
        let sender = body.get("sender").and_then(|v| v.as_str()).unwrap_or("coordinator");
        let text = body.get("text").and_then(|v| v.as_str()).unwrap_or("");
        let ch = body.get("channel").and_then(|v| v.as_str()).unwrap_or("main");
        match post_message_with_p2p(&state, &sid, sender, text, ch, true) {
            Ok(v) => json_resp(StatusCode::OK, v),
            Err(e) => {
                let (st, msg) = err_status(&e);
                json_resp(st, json!({"ok": false, "error": msg}))
            }
        }
    }
}

async fn confirm_swarm_tool(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let worker = body
        .get("worker")
        .and_then(|v| v.as_str())
        .unwrap_or("coordinator");
    let decision = body
        .get("decision")
        .and_then(|v| v.as_str())
        .unwrap_or("allow");
    match dispatch_confirmation_response(&state, &sid, worker, decision) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

async fn spawn_swarm_worker(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("worker");
    let role = body.get("role").and_then(|v| v.as_str()).unwrap_or("worker");
    let brief = body
        .get("brief")
        .or_else(|| body.get("text"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let mode = body.get("mode").and_then(|v| v.as_str()).unwrap_or("web2api");
    let mut model = body.get("model").and_then(|v| v.as_str()).unwrap_or("").to_owned();
    let task_mode = body.get("task_mode").and_then(|v| v.as_bool()).unwrap_or(false);
    if task_mode
        && !model.is_empty()
        && !model.to_ascii_lowercase().ends_with("-task")
        && !model.eq_ignore_ascii_case("gemini-auto")
    {
        model = format!("{model}-task");
    }
    let acc = body.get("account_id").and_then(|v| v.as_str()).unwrap_or("");
    let repo = body.get("repo_path").and_then(|v| v.as_str()).unwrap_or("");
    let steps = body.get("max_steps").and_then(|v| v.as_u64()).unwrap_or(12) as usize;
    let dry = body.get("dry_run").and_then(|v| v.as_bool()).unwrap_or(false);
    let initial_tasks = body.get("tasks").and_then(|v| v.as_array());
    match spawn_worker_chat(
        &state,
        &sid,
        name,
        role,
        brief,
        mode,
        &model,
        acc,
        repo,
        steps,
        dry,
        initial_tasks,
    ) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

async fn compact_swarm_session(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let wname = body.get("name").and_then(|v| v.as_str()).unwrap_or("coordinator");
    match compact_session(&state.board, &sid, wname) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": e})),
    }
}

async fn undo_swarm_file(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let mut args = serde_json::Map::new();
    if let Some(p) = body.get("path").and_then(|v| v.as_str())
        && !p.trim().is_empty()
    {
        args.insert("path".to_owned(), json!(p.trim()));
    }
    let res = execute_tool(&state, "undo_file", &args, &sid, "coordinator", "").await;
    json_resp(StatusCode::OK, res)
}

async fn get_worker_session(
    State(state): State<Arc<SwarmState>>,
    AxumPath((sid, wname)): AxumPath<(String, String)>,
) -> Response {
    let sp = match session_path(&state.board, &sid, &wname) {
        Ok(p) => p,
        Err(e) => return json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": e})),
    };
    if !sp.is_file() {
        return json_resp(
            StatusCode::OK,
            json!({"ok": true, "swarm_id": sid, "worker": wname, "exists": false, "messages": [], "meta": {}}),
        );
    }
    let data = crate::board::read_json_or(&sp, json!({}));
    json_resp(
        StatusCode::OK,
        json!({
            "ok": true,
            "swarm_id": sid,
            "worker": wname,
            "exists": true,
            "updated_at": data.get("updated_at"),
            "meta": data.get("meta").cloned().unwrap_or_else(|| json!({})),
            "messages": data.get("messages").cloned().unwrap_or_else(|| json!([])),
        }),
    )
}

async fn stop_swarm_worker(
    State(state): State<Arc<SwarmState>>,
    AxumPath((sid, wname)): AxumPath<(String, String)>,
) -> Response {
    match state.board.stop_worker(&sid, &wname) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

// ==================== WORKSPACE, GIT, TERMINAL ====================

async fn get_workspace_tree(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let sid = q.get("swarm_id").map(|s| s.as_str()).unwrap_or("");
    let sub = q.get("sub").map(|s| s.as_str()).unwrap_or("");
    let Some(ws) = resolve_workspace_dir(&state.board, sid) else {
        return json_resp(
            StatusCode::OK,
            json!({"ok": true, "workspace": "", "entries": [], "note": "Belum ada workspace dipilih"}),
        );
    };
    match list_workspace_tree(&ws, sub, 300) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

async fn get_workspace_file(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let sid = q.get("swarm_id").map(|s| s.as_str()).unwrap_or("");
    let rel = q.get("path").map(|s| s.as_str()).unwrap_or("");
    let Some(ws) = resolve_workspace_dir(&state.board, sid) else {
        return json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "Workspace belum diatur"}));
    };
    match read_workspace_file(&ws, rel) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

async fn get_workspace_rules(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let sid = q.get("swarm_id").map(|s| s.as_str()).unwrap_or("");
    let Some(ws) = resolve_workspace_dir(&state.board, sid) else {
        return json_resp(StatusCode::OK, json!({"ok": true, "path": "", "content": ""}));
    };
    let rp = ws.join("AGENTS.md");
    let content = fs::read_to_string(&rp).unwrap_or_default();
    json_resp(
        StatusCode::OK,
        json!({"ok": true, "path": rp.to_string_lossy().to_string(), "content": content}),
    )
}

async fn post_workspace_rules(
    State(state): State<Arc<SwarmState>>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let sid = body.get("swarm_id").and_then(|v| v.as_str()).unwrap_or("");
    let content = body.get("content").and_then(|v| v.as_str()).unwrap_or("");
    let Some(ws) = resolve_workspace_dir(&state.board, sid) else {
        return json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "Workspace belum diatur"}));
    };
    let rp = ws.join("AGENTS.md");
    match fs::write(&rp, content.as_bytes()) {
        Ok(_) => json_resp(StatusCode::OK, json!({"ok": true, "path": rp.to_string_lossy().to_string()})),
        Err(e) => json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({"ok": false, "error": e.to_string()})),
    }
}

async fn post_workspace_browse() -> Response {
    // Pure Rust fallback folder picker via native Windows WinForms FolderBrowserDialog (no Python!)
    #[cfg(windows)]
    {
        let script = r#"
Add-Type -AssemblyName System.Windows.Forms
$d = New-Object System.Windows.Forms.FolderBrowserDialog
$d.Description = 'Pilih Folder Workspace Proyek'
$d.ShowNewFolderButton = $true
if ($d.ShowDialog() -eq [System.Windows.Forms.DialogResult]::OK) { Write-Output $d.SelectedPath }
"#;
        let out = tokio::task::spawn_blocking(move || {
            use std::os::windows::process::CommandExt;
            std::process::Command::new("powershell")
                .args(["-NoProfile", "-STA", "-Command", script])
                .creation_flags(0x0800_0000)
                .output()
        })
        .await;
        if let Ok(Ok(res)) = out {
            let chosen = String::from_utf8_lossy(&res.stdout).trim().to_owned();
            return json_resp(
                StatusCode::OK,
                json!({"ok": true, "canceled": chosen.is_empty(), "path": chosen}),
            );
        }
    }
    json_resp(StatusCode::OK, json!({"ok": true, "canceled": true, "path": ""}))
}

async fn get_git_status(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let sid = q.get("swarm_id").map(|s| s.as_str()).unwrap_or("");
    let Some(ws) = resolve_workspace_dir(&state.board, sid) else {
        return json_resp(
            StatusCode::OK,
            json!({"ok": true, "is_git": false, "workspace": "", "files": [], "note": "Pilih folder workspace dulu"}),
        );
    };
    let res = tokio::task::spawn_blocking(move || git_status(&ws))
        .await
        .unwrap_or_else(|_| json!({"ok": false, "is_git": false, "files": []}));
    json_resp(StatusCode::OK, res)
}

async fn get_git_diff(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let sid = q.get("swarm_id").map(|s| s.as_str()).unwrap_or("");
    let rel = q.get("path").cloned().unwrap_or_default();
    let Some(ws) = resolve_workspace_dir(&state.board, sid) else {
        return json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "Workspace belum diatur"}));
    };
    match tokio::task::spawn_blocking(move || git_diff(&ws, &rel)).await {
        Ok(Ok(v)) => json_resp(StatusCode::OK, v),
        Ok(Err(e)) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
        Err(e) => json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({"ok": false, "error": e.to_string()})),
    }
}

async fn post_git_revert(
    State(state): State<Arc<SwarmState>>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let sid = body.get("swarm_id").and_then(|v| v.as_str()).unwrap_or("");
    let rel = body.get("path").and_then(|v| v.as_str()).unwrap_or("").to_owned();
    let Some(ws) = resolve_workspace_dir(&state.board, sid) else {
        return json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": "Workspace belum diatur"}));
    };
    match tokio::task::spawn_blocking(move || git_revert_file(&ws, &rel)).await {
        Ok(Ok(v)) => json_resp(StatusCode::OK, v),
        Ok(Err(e)) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
        Err(e) => json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({"ok": false, "error": e.to_string()})),
    }
}

async fn get_terminal_sessions(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let sid = q.get("swarm_id").map(|s| s.as_str()).unwrap_or("");
    json_resp(StatusCode::OK, json!({"ok": true, "sessions": state.terminal.list_sessions(sid)}))
}

async fn post_terminal_run(
    State(state): State<Arc<SwarmState>>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let sid = body.get("swarm_id").and_then(|v| v.as_str()).unwrap_or("");
    let cmd = body.get("command").and_then(|v| v.as_str()).unwrap_or("");
    let ws = resolve_workspace_dir(&state.board, sid).unwrap_or_else(|| {
        std::env::var_os("USERPROFILE")
            .or_else(|| std::env::var_os("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
    });
    match state.terminal.run_command(sid, &ws, cmd) {
        Ok(sess) => json_resp(StatusCode::OK, json!({"ok": true, "session": sess})),
        Err(e) => json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": e})),
    }
}

async fn post_terminal_kill(
    State(state): State<Arc<SwarmState>>,
    AxumPath(tid): AxumPath<String>,
) -> Response {
    json_resp(StatusCode::OK, state.terminal.kill_session(&tid))
}

// ==================== AUTOMATIONS ====================

async fn list_automations(State(state): State<Arc<SwarmState>>) -> Response {
    json_resp(StatusCode::OK, json!({"ok": true, "automations": state.automations.list()}))
}

async fn create_automation(
    State(state): State<Arc<SwarmState>>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    match state.automations.create(&body) {
        Ok(item) => json_resp(StatusCode::OK, json!({"ok": true, "automation": item})),
        Err(e) => json_resp(StatusCode::BAD_REQUEST, json!({"ok": false, "error": e})),
    }
}

async fn update_automation(
    State(state): State<Arc<SwarmState>>,
    AxumPath(aid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    match state.automations.update(&aid, &body) {
        Some(item) => json_resp(StatusCode::OK, json!({"ok": true, "automation": item})),
        None => json_resp(StatusCode::NOT_FOUND, json!({"ok": false, "automation": Value::Null})),
    }
}

async fn toggle_automation(
    State(state): State<Arc<SwarmState>>,
    AxumPath(aid): AxumPath<String>,
) -> Response {
    match state.automations.toggle(&aid) {
        Some(item) => json_resp(StatusCode::OK, json!({"ok": true, "automation": item})),
        None => json_resp(StatusCode::NOT_FOUND, json!({"ok": false, "automation": Value::Null})),
    }
}

async fn delete_automation(
    State(state): State<Arc<SwarmState>>,
    AxumPath(aid): AxumPath<String>,
) -> Response {
    let ok = state.automations.delete(&aid);
    json_resp(
        if ok { StatusCode::OK } else { StatusCode::NOT_FOUND },
        json!({"ok": ok}),
    )
}

async fn run_automation_now(
    State(state): State<Arc<SwarmState>>,
    AxumPath(aid): AxumPath<String>,
) -> Response {
    match crate::execute_automation_now(&state, &aid) {
        Ok(v) => json_resp(StatusCode::OK, v),
        Err(e) => {
            let (st, msg) = err_status(&e);
            json_resp(st, json!({"ok": false, "error": msg}))
        }
    }
}

// ==================== OMNI ADMIN PROXY ROUTES ====================

async fn proxy_omni_raw(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sub): AxumPath<String>,
    method: axum::http::Method,
    Query(q): Query<HashMap<String, String>>,
    body: axum::body::Bytes,
) -> Response {
    let sub_clean = sub.trim_start_matches('/');
    let mut effective_method = method.as_str().to_owned();
    if effective_method == "POST"
        && let Some(m) = q.get("method")
    {
        let up = m.to_ascii_uppercase();
        if matches!(up.as_str(), "POST" | "PUT" | "PATCH" | "DELETE") {
            effective_method = up;
        }
    }
    let qs_pairs: Vec<String> = q
        .iter()
        .filter(|(k, _)| k.as_str() != "method")
        .map(|(k, v)| {
            format!(
                "{}={}",
                percent_encoding::utf8_percent_encode(k, percent_encoding::NON_ALPHANUMERIC),
                percent_encoding::utf8_percent_encode(v, percent_encoding::NON_ALPHANUMERIC),
            )
        })
        .collect();
    let target = if qs_pairs.is_empty() {
        format!("/api/{sub_clean}")
    } else {
        format!("/api/{sub_clean}?{}", qs_pairs.join("&"))
    };
    let payload: Option<Value> = if body.is_empty() {
        None
    } else {
        serde_json::from_slice(&body).ok()
    };

    let (status, ctype, raw_bytes) = state.admin_raw(&effective_method, &target, payload, 45).await;
    let mut rb = Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY))
        .header(header::CONTENT_TYPE, ctype)
        .header(header::CACHE_CONTROL, "no-store");
    if sub_clean.starts_with("usage/export") && status == 200 {
        rb = rb.header(
            header::CONTENT_DISPOSITION,
            "attachment; filename=\"omniswarm-usage.csv\"",
        );
    }
    rb.body(Body::from(raw_bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn get_omni_usage(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let rng = q.get("range").map(|s| s.as_str()).unwrap_or("24h");
    let refresh = q.get("refresh").map(|s| s.as_str()).unwrap_or("0");
    let (code, val) = state
        .admin_json("GET", &format!("/api/usage?range={rng}&refresh={refresh}"), None, 25)
        .await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), val)
}

async fn get_omni_native_status(State(state): State<Arc<SwarmState>>) -> Response {
    let (code, val) = state.admin_json("GET", "/api/native-engine/status", None, 6).await;
    if (200..300).contains(&code) {
        json_resp(StatusCode::OK, val)
    } else {
        json_resp(StatusCode::OK, json!({"ok": false, "error": val.get("error").cloned().unwrap_or(val)}))
    }
}

async fn post_omni_native_warm(
    State(state): State<Arc<SwarmState>>,
    body: axum::body::Bytes,
) -> Response {
    let p = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let (code, val) = state.admin_json("POST", "/api/native-engine/warm", Some(p), 30).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), val)
}

async fn post_omni_native_login(
    State(state): State<Arc<SwarmState>>,
    body: axum::body::Bytes,
) -> Response {
    let p = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let (code, val) = state.admin_json("POST", "/api/native-engine/login", Some(p), 310).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), val)
}

async fn post_omni_native_sync(
    State(state): State<Arc<SwarmState>>,
    body: axum::body::Bytes,
) -> Response {
    let p = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let (code, val) = state.admin_json("POST", "/api/native-engine/sync", Some(p), 30).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), val)
}

async fn get_omni_accounts(State(state): State<Arc<SwarmState>>) -> Response {
    let (code, data) = state.admin_json("GET", "/api/accounts", None, 6).await;
    if !(200..300).contains(&code) {
        return json_resp(
            StatusCode::OK,
            json!({"ok": false, "accounts": [], "error": data.get("error").cloned().unwrap_or_else(|| json!(format!("HTTP {code}")))}),
        );
    }
    let mut acc_list = data
        .get("accounts")
        .and_then(|v| v.as_array())
        .cloned()
        .or_else(|| data.as_array().cloned())
        .unwrap_or_default();

    let (u_code, u_data) = state.admin_json("GET", "/api/usage?range=24h", None, 12).await;
    if (200..300).contains(&u_code)
        && let Some(u_accs) = u_data.get("accounts").and_then(|v| v.as_array())
    {
        let mut qmap: HashMap<String, Value> = HashMap::new();
        for ua in u_accs {
            if let Some(id) = ua.get("account_id").and_then(|v| v.as_str())
                && let Some(rq) = ua.get("realtime_quota")
            {
                qmap.insert(id.to_owned(), rq.clone());
            }
        }
        for acc in acc_list.iter_mut() {
            if let Some(obj) = acc.as_object_mut()
                && let Some(id) = obj.get("id").and_then(|v| v.as_str())
                && let Some(rq) = qmap.get(id)
            {
                obj.insert("realtime_quota".to_owned(), rq.clone());
            }
        }
    }
    json_resp(StatusCode::OK, json!({"ok": true, "accounts": acc_list}))
}

async fn patch_omni_account(
    State(state): State<Arc<SwarmState>>,
    AxumPath(aid): AxumPath<String>,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    let enc = percent_encoding::utf8_percent_encode(&aid, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state.admin_json("PATCH", &format!("/api/accounts/{enc}"), Some(body), 8).await;
    json_resp(StatusCode::OK, json!({"ok": (200..300).contains(&code), "status": code, "data": data}))
}

async fn delete_omni_account(
    State(state): State<Arc<SwarmState>>,
    AxumPath(aid): AxumPath<String>,
) -> Response {
    let enc = percent_encoding::utf8_percent_encode(&aid, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state.admin_json("DELETE", &format!("/api/accounts/{enc}"), None, 8).await;
    json_resp(StatusCode::OK, json!({"ok": (200..300).contains(&code), "status": code, "data": data}))
}

async fn get_omni_plugins(State(state): State<Arc<SwarmState>>) -> Response {
    let (code, data) = state.admin_json("GET", "/api/plugins", None, 8).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn sync_omni_plugins(State(state): State<Arc<SwarmState>>) -> Response {
    let (code, data) = state.admin_json("POST", "/api/plugins/sync", Some(json!({})), 12).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn enable_omni_plugin(
    State(state): State<Arc<SwarmState>>,
    AxumPath(pid): AxumPath<String>,
) -> Response {
    let enc = percent_encoding::utf8_percent_encode(&pid, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state
        .admin_json("POST", &format!("/api/plugins/{enc}/enable"), Some(json!({})), 10)
        .await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn disable_omni_plugin(
    State(state): State<Arc<SwarmState>>,
    AxumPath(pid): AxumPath<String>,
) -> Response {
    let enc = percent_encoding::utf8_percent_encode(&pid, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state
        .admin_json("POST", &format!("/api/plugins/{enc}/disable"), Some(json!({})), 10)
        .await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn search_omni_skills(
    State(state): State<Arc<SwarmState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let query = q.get("q").map(|s| s.as_str()).unwrap_or("");
    let enc = percent_encoding::utf8_percent_encode(query, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state.admin_json("GET", &format!("/api/skills/search?q={enc}"), None, 8).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn sync_omni_skills(State(state): State<Arc<SwarmState>>) -> Response {
    let (code, data) = state.admin_json("POST", "/api/skills/sync", Some(json!({})), 12).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn get_omni_skill(
    State(state): State<Arc<SwarmState>>,
    AxumPath(sname): AxumPath<String>,
) -> Response {
    let enc = percent_encoding::utf8_percent_encode(&sname, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state.admin_json("GET", &format!("/api/skills/{enc}"), None, 8).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn get_omni_jobs(State(state): State<Arc<SwarmState>>) -> Response {
    let (code, data) = state.admin_json("GET", "/api/jobs", None, 6).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn stop_omni_job(
    State(state): State<Arc<SwarmState>>,
    AxumPath(jid): AxumPath<String>,
) -> Response {
    let enc = percent_encoding::utf8_percent_encode(&jid, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state
        .admin_json("POST", &format!("/api/jobs/{enc}/stop"), Some(json!({})), 8)
        .await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn get_omni_undo(State(state): State<Arc<SwarmState>>) -> Response {
    let (code, data) = state.admin_json("GET", "/api/undo", None, 6).await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}

async fn restore_omni_undo(
    State(state): State<Arc<SwarmState>>,
    AxumPath(uid): AxumPath<String>,
) -> Response {
    let enc = percent_encoding::utf8_percent_encode(&uid, percent_encoding::NON_ALPHANUMERIC).to_string();
    let (code, data) = state
        .admin_json("POST", &format!("/api/undo/{enc}"), Some(json!({})), 8)
        .await;
    json_resp(StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY), data)
}
