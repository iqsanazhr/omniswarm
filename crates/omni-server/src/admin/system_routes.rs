use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use omni_core::VERSION;
use omni_core::config::OmniConfig;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_skills::{SkillIndex, discover_skill_roots};
use omni_tools::plugins::ensure_enabled_servers_allowed;
use omni_tools::{ExternalMcpServerCfg, current_process_rss_mb, get_system_snapshot};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

use super::common::{authorize, home_dir_opt, to_pretty_json_or_500, with_security_headers};
use crate::connect::{ConnectTarget, build_connect_context, render_snippet};
use crate::state::AppState;

const CHANGELOG_MD: &str = include_str!("../../../../CHANGELOG.md");

#[derive(Deserialize, Default)]
pub(super) struct MaintenanceQuery {
    vacuum: Option<String>,
}

#[derive(Deserialize, Default)]
pub(super) struct SkillSearchQuery {
    q: Option<String>,
    limit: Option<usize>,
}


#[derive(Deserialize, Default)]
pub(super) struct ConnectSnippetsQuery {
    target: Option<String>,
    show_secrets: Option<bool>,
}


pub(super) async fn api_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let skills_indexed = state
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
        .unwrap_or(0);
    Json(json!({
        "version": VERSION,
        "skills_indexed": skills_indexed,
        "accounts": state.account_pool.len(),
        "jobs_count": state.supervisor.list_jobs().len(),
        "tunnel": state.tunnel.status(),
    }))
    .into_response()
}


pub(super) async fn api_system(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    Json(get_system_snapshot()).into_response()
}


pub(super) async fn api_changelog(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    Json(json!({
        "version": VERSION,
        "changelog": CHANGELOG_MD,
    }))
    .into_response()
}


pub(super) async fn api_events(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let rx = state.sse_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|res| match res {
        Ok(v) => Some(Ok::<Event, Infallible>(
            Event::default().data(v.to_string()),
        )),
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}


pub(super) async fn api_config_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let cfg = state.config_snapshot();
    Json(cfg).into_response()
}


pub(super) async fn api_config_put(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(new_cfg): Json<OmniConfig>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    if let Err(e) = new_cfg.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": e.to_string()})),
        )
            .into_response();
    }
    let raw = match to_pretty_json_or_500(&new_cfg) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let _ = atomic_write_text(
        &state.base_dir.join("config.json"),
        &raw,
        false,
        true,
        NewlineMode::Lf,
        10 * 1024 * 1024,
    );
    let strat = new_cfg.gateway.routing_strategy.clone();
    let pinned = new_cfg.gateway.pinned_account_id.clone();
    *state.config_write() = new_cfg;
    state.apply_routing_config(&strat, pinned);
    Json(json!({"ok": true})).into_response()
}


pub(super) async fn api_jobs_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    Json(json!({"jobs": state.supervisor.list_jobs()})).into_response()
}


pub(super) async fn api_job_stop(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    Json(json!({"ok": state.supervisor.stop_job(&id)})).into_response()
}


pub(super) async fn api_memory_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let content = std::fs::read_to_string(state.base_dir.join("memory.md")).unwrap_or_default();
    Json(json!({"content": content})).into_response()
}


pub(super) async fn api_memory_put(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let content = body.get("content").and_then(Value::as_str).unwrap_or("");
    if let Some(reason) = state.scrubber_snapshot().detect_secret_reason(content) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": format!("blocked secret in memory.md: {reason}")})),
        )
            .into_response();
    }
    let _ = atomic_write_text(
        &state.base_dir.join("memory.md"),
        content,
        false,
        true,
        NewlineMode::Preserve,
        10 * 1024 * 1024,
    );
    Json(json!({"ok": true})).into_response()
}


pub(super) async fn api_rules_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let content =
        std::fs::read_to_string(state.base_dir.join("AGENT_RULES.md")).unwrap_or_default();
    Json(json!({"content": content})).into_response()
}


pub(super) async fn api_rules_put(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let content = body.get("content").and_then(Value::as_str).unwrap_or("");
    let _ = atomic_write_text(
        &state.base_dir.join("AGENT_RULES.md"),
        content,
        false,
        true,
        NewlineMode::Preserve,
        10 * 1024 * 1024,
    );
    Json(json!({"ok": true})).into_response()
}


pub(super) async fn api_mcp_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    Json(json!({"servers": state.executor.mcp_hub.load_servers()})).into_response()
}


pub(super) async fn api_mcp_add(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(entry): Json<ExternalMcpServerCfg>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let entry_enabled = entry.enabled;
    let cfg = state.config_snapshot();
    let mut servers = state.executor.mcp_hub.load_servers();
    servers.retain(|s| s.id != entry.id);
    servers.push(entry);
    if let Err(e) = state.executor.mcp_hub.save_servers(&servers, &cfg) {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response();
    }
    state.executor.mcp_hub.sync_registry(&state.registry).await;
    if entry_enabled {
        let mut live = state.config_write();
        ensure_enabled_servers_allowed(&state.base_dir, &mut live, &servers);
    }
    Json(json!({"ok": true})).into_response()
}


pub(super) async fn api_mcp_delete(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let cfg = state.config_snapshot();
    let mut servers = state.executor.mcp_hub.load_servers();
    servers.retain(|s| s.id != id);
    let _ = state.executor.mcp_hub.save_servers(&servers, &cfg);
    state.executor.mcp_hub.close_server(&id).await;
    state.registry.set_external_enabled(&id, false);
    Json(json!({"ok": true})).into_response()
}


pub(super) async fn api_control_maintenance(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<MaintenanceQuery>,
) -> Response {
    let has_token =
        headers.get("x-admin-token").is_some() || headers.get(header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let (pruned_usage, compacted_rows, pruned_logs) = state.run_maintenance_compact_detailed();
    let want_vacuum = q
        .vacuum
        .as_deref()
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let mut vacuumed = false;
    let mut freelist_before = None;
    let mut freelist_after = None;
    if want_vacuum && let Ok((before, after)) = state.run_full_vacuum() {
        vacuumed = true;
        freelist_before = Some(before);
        freelist_after = Some(after);
    }
    let daemon_rss_mb = current_process_rss_mb();
    Json(json!({
        "ok": true,
        "pruned_usage": pruned_usage,
        "compacted_rows": compacted_rows,
        "pruned_logs": pruned_logs,
        "vacuumed": vacuumed,
        "freelist_before": freelist_before,
        "freelist_after": freelist_after,
        "daemon_rss_mb": daemon_rss_mb,
    }))
    .into_response()
}

pub(super) async fn api_skills_sync(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let home = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(std::path::PathBuf::from);
    let extra_roots: Vec<std::path::PathBuf> = state.config_snapshot()
        .skills
        .extra_roots
        .iter()
        .map(std::path::PathBuf::from)
        .collect();
    let roots = discover_skill_roots(&state.base_dir, home.as_deref(), &extra_roots);
    let res = state
        .db
        .lock()
        .map_err(|_| "db lock".to_owned())
        .and_then(|g| SkillIndex::sync(&g, &roots).map_err(|e| e.to_string()));
    match res {
        Ok(stats) => Json(stats).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_skills_search(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<SkillSearchQuery>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let query = q.q.unwrap_or_default();
    let limit = q.limit.unwrap_or(10).min(50);
    let res = state
        .db
        .lock()
        .map_err(|_| "db lock".to_owned())
        .and_then(|g| SkillIndex::search(&g, &query, limit).map_err(|e| e.to_string()));
    match res {
        Ok(hits) => Json(json!({"hits": hits})).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_skills_load(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let max_bytes = state.config_snapshot().skills.max_skill_bytes;
    let res = state
        .db
        .lock()
        .map_err(|_| "db lock".to_owned())
        .and_then(|g| SkillIndex::load(&g, &name, max_bytes).map_err(|e| e.to_string()));
    match res {
        Ok(skill) => Json(skill).into_response(),
        Err(e) => (StatusCode::NOT_FOUND, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_connect_snippets(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ConnectSnippetsQuery>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }

    let targets: Vec<ConnectTarget> = match q.target.as_deref().map(str::trim) {
        None | Some("") | Some("all") => ConnectTarget::all().to_vec(),
        Some(raw) => match ConnectTarget::parse_str(raw) {
            Ok(t) => vec![t],
            Err(e) => {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
            }
        },
    };

    let cfg = state.config_snapshot();
    let catalog = state.model_catalog.snapshot();
    let mcp_tok = state.mcp_token_value();
    let tunnel_status = state.tunnel.status();
    let show_secrets = q.show_secrets.unwrap_or(false);

    let ctx = build_connect_context(
        &cfg,
        Some(&catalog),
        &mcp_tok,
        tunnel_status.public_url.as_deref(),
        show_secrets,
    );
    let home = home_dir_opt();
    let snippets: Vec<_> = targets
        .into_iter()
        .map(|t| render_snippet(t, &ctx, home.as_deref()))
        .collect();

    with_security_headers(
        Json(json!({
            "context": ctx,
            "snippets": snippets,
        }))
        .into_response(),
    )
}

