use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use omni_core::config::PolicyAction;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::security::{McpTokenScope, issue_mcp_ttl_token, parse_ttl_spec};
use rusqlite::params;
use serde_json::{Value, json};

use super::common::{authorize, to_pretty_json_or_500, with_security_headers};
use crate::auth::unix_now;
use crate::state::AppState;

pub(super) async fn api_tools_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let cfg = state.config_snapshot();
    let tools: Vec<Value> = state
        .registry
        .list_all()
        .into_iter()
        .map(|t| {
            let pol = state.registry.effective_policy(&t.name, &cfg);
            json!({
                "name": t.name,
                "category": t.category,
                "risk_tier": t.risk_tier,
                "source": t.source,
                "policy": pol,
            })
        })
        .collect();
    Json(json!({
        "tools": tools,
        "mcp_exposure_mode": cfg.server.mcp_exposure_mode,
        "meta_tools_count": omni_tools::meta_tool_specs().len(),
    }))
    .into_response()
}


pub(super) async fn api_mcp_exposure_mode_put(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let mode = body
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !matches!(mode.as_str(), "compact" | "curated" | "full") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "mode must be 'compact', 'curated', or 'full'"})),
        )
            .into_response();
    }
    let (raw, visible_count) = {
        let mut cfg = state.config_write();
        cfg.server.mcp_exposure_mode = mode.clone();
        let visible = state
            .registry
            .list_all()
            .into_iter()
            .filter(|t| state.registry.effective_policy(&t.name, &cfg) != PolicyAction::Deny)
            .count();
        let exposed = match mode.as_str() {
            "compact" => omni_tools::meta_tool_specs().len(),
            "curated" => omni_tools::meta_tool_specs().len() + 15.min(visible),
            _ => omni_tools::meta_tool_specs().len() + visible,
        };
        let raw = match to_pretty_json_or_500(&*cfg) {
            Ok(r) => r,
            Err(resp) => return resp,
        };
        (raw, exposed)
    };
    let _ = atomic_write_text(
        &state.base_dir.join("config.json"),
        &raw,
        false,
        true,
        NewlineMode::Lf,
        10 * 1024 * 1024,
    );
    Json(json!({
        "ok": true,
        "mcp_exposure_mode": mode,
        "tools_exposed_mcp": visible_count,
    }))
    .into_response()
}


pub(super) async fn api_tools_policy_put(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let name = body.get("name").and_then(Value::as_str).unwrap_or("");
    if state.registry.get(name).is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": format!("unknown tool '{name}'")})),
        )
            .into_response();
    }
    let Ok(pol) =
        serde_json::from_value::<PolicyAction>(body.get("policy").cloned().unwrap_or(Value::Null))
    else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid policy"})),
        )
            .into_response();
    };
    let raw = {
        let mut cfg = state.config_write();
        cfg.security.tool_policy.insert(name.to_owned(), pol);
        match to_pretty_json_or_500(&*cfg) {
            Ok(r) => r,
            Err(resp) => return resp,
        }
    };
    let _ = atomic_write_text(
        &state.base_dir.join("config.json"),
        &raw,
        false,
        true,
        NewlineMode::Lf,
        10 * 1024 * 1024,
    );
    Json(json!({"ok": true})).into_response()
}


pub(super) async fn api_approvals_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let list: Vec<Value> = state
        .db
        .lock()
        .ok()
        .and_then(|g| {
            let mut stmt = g
                .conn()
                .prepare("SELECT id, tool_name, args_json, status, created_at FROM approvals ORDER BY created_at DESC LIMIT 50")
                .ok()?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "tool_name": r.get::<_, String>(1)?,
                        "args_json": r.get::<_, String>(2)?,
                        "status": r.get::<_, String>(3)?,
                        "created_at": r.get::<_, i64>(4)?,
                    }))
                })
                .ok()?;
            Some(rows.flatten().collect())
        })
        .unwrap_or_default();
    Json(json!({"approvals": list})).into_response()
}


pub(super) async fn api_approval_decide(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let approve = body
        .get("approve")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match state.decide_approval(&id, approve, "admin").await {
        Ok(ok) => Json(json!({"ok": ok})).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_undo_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let snaps = state.executor.undo.list(&state.db);
    Json(json!({"snapshots": snaps})).into_response()
}


pub(super) async fn api_undo_restore(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    match state.executor.undo.restore(&state.db, &id) {
        Ok(msg) => Json(json!({"ok": true, "message": msg})).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_audit_logs(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let events: Vec<Value> = state
        .db
        .lock()
        .ok()
        .and_then(|g| {
            let mut stmt = g
                .conn()
                .prepare(
                    "SELECT ts, action, actor, detail FROM audit_events ORDER BY id DESC LIMIT 100",
                )
                .ok()?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(json!({
                        "ts": r.get::<_, i64>(0)?,
                        "action": r.get::<_, String>(1)?,
                        "actor": r.get::<_, String>(2)?,
                        "detail": r.get::<_, String>(3)?,
                    }))
                })
                .ok()?;
            Some(rows.flatten().collect())
        })
        .unwrap_or_default();
    Json(json!({"events": events})).into_response()
}


pub(super) async fn api_emergency(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    if let Err(e) = state.rotate_tokens_emergency() {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e}))).into_response();
    }
    Json(json!({"ok": true, "message": "Tokens rotated and all active jobs stopped."}))
        .into_response()
}


pub(super) async fn api_security_mcp_token(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }

    let payload = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    let ttl_raw = payload
        .get("ttl")
        .and_then(Value::as_str)
        .unwrap_or("30m");
    let scope_raw = payload
        .get("scope")
        .and_then(Value::as_str)
        .unwrap_or("full");
    let ip = payload
        .get("ip")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let ttl_secs = match parse_ttl_spec(ttl_raw) {
        Ok(v) => v,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
        }
    };
    let scope = match McpTokenScope::parse_str(scope_raw) {
        Ok(s) => s,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
        }
    };

    let master_secret = state.mcp_token_value();
    let token = match issue_mcp_ttl_token(&master_secret, ttl_secs, scope, ip.clone()) {
        Ok(t) => t,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };

    let now = unix_now();
    let expires_at = now.saturating_add(ttl_secs);
    let _ = state.db.lock().map(|g| {
        g.conn().execute(
            "INSERT INTO audit_log (ts, actor, action, target, status, details_json)
             VALUES (?1, 'admin', 'security.mcp_token.issue', ?2, 'ok', ?3)",
            params![
                now as i64,
                scope.as_str(),
                json!({ "ttl_secs": ttl_secs, "ip": ip, "expires_at": expires_at }).to_string(),
            ],
        )
    });

    with_security_headers(
        Json(json!({
            "token": token,
            "ttl_secs": ttl_secs,
            "scope": scope.as_str(),
            "ip": ip,
            "expires_at": expires_at,
        }))
        .into_response(),
    )
}


pub(super) async fn api_security_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }

    let cfg = state.config_snapshot();
    let entries = state.fail2ban.list_entries();
    let banned_count = entries.iter().filter(|e| e.banned).count();
    let tracked_count = state.fail2ban.tracked_count();
    let tunnel = state.tunnel.status();

    let cdp_profiles: Vec<Value> = state
        .account_pool
        .list_sessions()
        .into_iter()
        .map(|acc| {
            let has_profile = state.cdp_renewer.has_profile(&acc.id);
            let in_cooldown = state.cdp_renewer.is_in_cooldown(&acc.id);
            json!({
                "account_id": acc.id,
                "label": acc.label,
                "has_profile": has_profile,
                "in_cooldown": in_cooldown,
            })
        })
        .collect();

    with_security_headers(
        Json(json!({
            "fail2ban": {
                "tracked_count": tracked_count,
                "banned_count": banned_count,
                "entries": entries,
            },
            "tunnel": tunnel,
            "mcp_hardening": {
                "exposure_mode": cfg.server.mcp_exposure_mode,
                "always_allow_hints": cfg.server.mcp_always_allow_hints,
                "allow_legacy_query_master_token": cfg.server.mcp_allow_legacy_query_master_token,
                "allowed_origins": cfg.server.mcp_allowed_origins,
                "tunnel_idle_timeout_minutes": cfg.tunnel.tunnel_idle_timeout_minutes,
            },
            "cdp_profiles": cdp_profiles,
        }))
        .into_response(),
    )
}


pub(super) async fn api_security_fail2ban_unban(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }

    let clear_all = body
        .get("clear_all")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let removed = if clear_all {
        state.fail2ban.clear_all()
    } else if let Some(ip) = body
        .get("ip")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        usize::from(state.fail2ban.clear_ip(ip))
    } else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "provide 'ip' or 'clear_all': true" })),
        )
            .into_response();
    };

    with_security_headers(
        Json(json!({
            "ok": true,
            "removed": removed,
            "remaining": state.fail2ban.tracked_count(),
        }))
        .into_response(),
    )
}
