use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use omni_core::config::PolicyAction;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_skills::{SkillIndex, discover_skill_roots};
use omni_tools::plugins::{
    disable_plugin, discover_plugins, enable_plugin, ensure_enabled_servers_allowed,
    redact_plugin_for_display,
};
use serde_json::{Value, json};

use super::common::{authorize, home_dir_opt, to_pretty_json_or_500};
use crate::state::AppState;

pub(super) async fn api_tunnel_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    Json(state.tunnel.status()).into_response()
}


pub(super) async fn api_tunnel_start(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let mut cfg = state.config_snapshot();
    let mut ngrok_password: Option<String> = None;
    let mut restart_existing_ngrok = false;
    if let Some(Json(v)) = body {
        if let Some(m) = v.get("mode").and_then(Value::as_str) {
            cfg.tunnel.mode = m.to_owned();
        }
        if let Some(e) = v.get("expose").and_then(Value::as_str) {
            cfg.tunnel.expose = e.to_owned();
        }
        if let Some(p) = v.get("https_port").and_then(Value::as_u64) {
            cfg.tunnel.https_port = p as u16;
        }
        if let Some(f) = v.get("force_overwrite").and_then(Value::as_bool) {
            cfg.tunnel.force_overwrite = f;
        }
        if let Some(pw) = v.get("password").and_then(Value::as_str) {
            ngrok_password = Some(pw.to_owned());
        }
        if let Some(r) = v.get("restart_existing_ngrok").and_then(Value::as_bool) {
            restart_existing_ngrok = r;
        }
        if let Some(aah) = v.get("always_allow_hints").and_then(Value::as_bool) {
            cfg.server.mcp_always_allow_hints = aah;
        } else if cfg.tunnel.mode.eq_ignore_ascii_case("ngrok") {
            // Enable friendly MCP annotations automatically when exposing MCP via ngrok
            // so Gemini Web Connectors respect "Always Allow" for local tools.
            cfg.server.mcp_always_allow_hints = true;
        }
    }
    cfg.tunnel.target_port = cfg.server.port;
    if let Err(e) = cfg.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": e.to_string()})),
        )
            .into_response();
    }
    let raw = match to_pretty_json_or_500(&cfg) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let _ = atomic_write_text(
        &state.base_dir.join("config.json"),
        &raw,
        false,
        true,
        NewlineMode::Lf,
        cfg.server.max_write_bytes,
    );
    *state.config_write() = cfg.clone();

    let st = if cfg.tunnel.mode.eq_ignore_ascii_case("ngrok") {
        state
            .tunnel
            .start_ngrok(
                &cfg.tunnel.expose,
                cfg.tunnel.https_port,
                cfg.server.port,
                &state.base_dir,
                ngrok_password.as_deref(),
                true,
                restart_existing_ngrok,
            )
            .await
    } else {
        let mcp_tok = state.mcp_token_value();
        state
            .tunnel
            .start(&cfg.tunnel, cfg.server.port, &mcp_tok, &state.base_dir)
            .await
    };
    Json(st).into_response()
}


pub(super) async fn api_tunnel_stop(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let st = state.tunnel.stop(true).await;
    Json(st).into_response()
}


pub(super) async fn api_plugins_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let cfg = state.config_snapshot();
    let servers = state.executor.mcp_hub.load_servers();
    let list: Vec<_> = discover_plugins(home_dir_opt().as_deref(), &servers, &state.registry, &cfg)
        .into_iter()
        .map(|p| redact_plugin_for_display(&p))
        .collect();
    Json(json!({"plugins": list})).into_response()
}


pub(super) async fn api_plugin_enable(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let pol_str = body
        .as_ref()
        .and_then(|Json(v)| v.get("policy").and_then(Value::as_str))
        .unwrap_or("allow");
    let policy = match pol_str {
        "ask" => PolicyAction::Ask,
        "deny" => PolicyAction::Deny,
        _ => PolicyAction::Allow,
    };

    let mut work_cfg = state.config_snapshot();
    let home = home_dir_opt();
    let res = enable_plugin(
        &id,
        policy,
        home.as_deref(),
        &state.base_dir,
        &mut work_cfg,
        &state.executor.mcp_hub,
        &state.registry,
    )
    .await;
    match res {
        Ok(r) => {
            let servers_now = state.executor.mcp_hub.load_servers();
            let extra_roots: Vec<std::path::PathBuf> = {
                let mut live = state.config_write();
                let pol_key = format!("{}__*", r.id);
                if let Some(&p) = work_cfg.security.tool_policy.get(&pol_key) {
                    live.security.tool_policy.insert(pol_key, p);
                }
                for sd in &work_cfg.skills.extra_roots {
                    if !live.skills.extra_roots.contains(sd) {
                        live.skills.extra_roots.push(sd.clone());
                    }
                }
                for rd in &work_cfg.skills.enabled_plugin_rules {
                    if !live.skills.enabled_plugin_rules.contains(rd) {
                        live.skills.enabled_plugin_rules.push(rd.clone());
                    }
                }
                ensure_enabled_servers_allowed(&state.base_dir, &mut live, &servers_now);
                if let Ok(raw) = serde_json::to_string_pretty(&*live) {
                    let _ = atomic_write_text(
                        &state.base_dir.join("config.json"),
                        &raw,
                        false,
                        true,
                        NewlineMode::Lf,
                        live.server.max_write_bytes,
                    );
                }
                live.skills.extra_roots.iter().map(std::path::PathBuf::from).collect()
            };
            if r.skills_added {
                let roots = discover_skill_roots(&state.base_dir, home.as_deref(), &extra_roots);
                if let Ok(g) = state.db.lock() {
                    let _ = SkillIndex::sync(&g, &roots);
                }
            }
            Json(r).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_plugin_disable(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let mut cfg = state.config_snapshot();
    let home = home_dir_opt();
    match disable_plugin(
        &id,
        home.as_deref(),
        &state.base_dir,
        &mut cfg,
        &state.executor.mcp_hub,
        &state.registry,
    )
    .await
    {
        Ok(()) => {
            *state.config_write() = cfg;
            Json(json!({"ok": true, "id": id, "enabled": false})).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_plugins_sync(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    state.executor.mcp_hub.sync_registry(&state.registry).await;
    let servers = state.executor.mcp_hub.load_servers();
    let extra_roots: Vec<std::path::PathBuf> = {
        let mut live = state.config_write();
        ensure_enabled_servers_allowed(&state.base_dir, &mut live, &servers);
        live.skills
            .extra_roots
            .iter()
            .map(std::path::PathBuf::from)
            .collect()
    };
    let home = home_dir_opt();
    let roots = discover_skill_roots(&state.base_dir, home.as_deref(), &extra_roots);
    if let Ok(g) = state.db.lock() {
        let _ = SkillIndex::sync(&g, &roots);
    }
    Json(json!({"ok": true})).into_response()
}

