use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::Json;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_gemini::{AccountSession, compute_cookie_hash};
use rusqlite::params;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::common::{authorize, with_security_headers};
use crate::accounts::{
    AccountPatch, build_account_public_views, build_usage_report, delete_account_in_db,
    find_existing_account_meta, format_usage_csv, insert_or_update_account, patch_account_in_db,
    persist_clear_cooldown,
};
use crate::state::AppState;

#[derive(Deserialize, Default)]
pub(super) struct UsageQuery {
    range: Option<String>,
    account_id: Option<String>,
    status: Option<u16>,
    limit: Option<usize>,
    format: Option<String>,
    refresh: Option<String>,
}


pub(super) async fn api_accounts_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let cfg = state.config_snapshot();
    let views = match state.db.lock() {
        Ok(g) => build_account_public_views(&g, &state.account_pool, &state.model_catalog),
        Err(_) => Vec::new(),
    };
    Json(json!({
        "accounts": views,
        "total": views.len(),
        "routing_strategy": cfg.gateway.routing_strategy,
        "pinned_account_id": cfg.gateway.pinned_account_id,
    }))
    .into_response()
}


pub(super) async fn api_accounts_create(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let has_token =
        headers.get("x-admin-token").is_some() || headers.get(header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let raw = body
        .get("raw")
        .or_else(|| body.get("cookie"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| body.to_string());
    let auth_user = body
        .get("auth_user")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let label = body
        .get("label")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(64).collect::<String>());
    let priority = body
        .get("priority")
        .and_then(Value::as_i64)
        .map(|v| (v as i32).clamp(1, 9999));
    let soft_h = body
        .get("soft_limit_hourly")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u32;
    let soft_d = body
        .get("soft_limit_daily")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u32;
    let auto_sw = body
        .get("auto_switch_soft")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let max_conc = body
        .get("max_concurrency")
        .and_then(Value::as_u64)
        .map(|v| (v as usize).clamp(1, 16))
        .unwrap_or_else(|| {
            state
                .config
                .read()
                .map(|c| c.gateway.default_max_concurrency.max(1))
                .unwrap_or(2)
        });
    let skip_sync = body
        .get("skip_sync")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut parsed = AccountSession::from_json_or_raw(&raw, auth_user);
    if parsed.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "no valid cookie entries parsed"})),
        )
            .into_response();
    }

    let existing_count = state.account_pool.len();
    let mut created_ids = Vec::with_capacity(parsed.len());
    {
        let Ok(db_g) = state.db.lock() else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "db lock error"})),
            )
                .into_response();
        };
        for (i, acc) in parsed.iter_mut().enumerate() {
            let hash = if acc.cookie_hash.is_empty() {
                compute_cookie_hash(&acc.cookie_str, acc.auth_user.as_deref())
            } else {
                acc.cookie_hash.clone()
            };
            acc.cookie_hash = hash.clone();
            if let Ok(Some((meta, _))) = find_existing_account_meta(&db_g, None, &hash) {
                acc.id = meta.id;
                acc.label = if i == 0 && let Some(ref l) = label {
                    l.clone()
                } else {
                    meta.label
                };
                acc.enabled = meta.enabled;
                acc.priority = priority.unwrap_or(meta.priority);
                acc.max_concurrency = body
                    .get("max_concurrency")
                    .and_then(Value::as_u64)
                    .map(|v| (v as usize).clamp(1, 16))
                    .unwrap_or(meta.max_concurrency);
                acc.soft_limit_hourly = body
                    .get("soft_limit_hourly")
                    .and_then(Value::as_u64)
                    .map(|v| v as u32)
                    .unwrap_or(meta.soft_limit_hourly);
                acc.soft_limit_daily = body
                    .get("soft_limit_daily")
                    .and_then(Value::as_u64)
                    .map(|v| v as u32)
                    .unwrap_or(meta.soft_limit_daily);
                acc.auto_switch_soft = body
                    .get("auto_switch_soft")
                    .and_then(Value::as_bool)
                    .unwrap_or(meta.auto_switch_soft);
                acc.tier = meta.tier;
                acc.status = if acc.enabled {
                    "active".to_owned()
                } else {
                    "disabled".to_owned()
                };
            } else {
                acc.id = format!("acc-{}", &Uuid::new_v4().simple().to_string()[..12]);
                acc.label = if i == 0 && let Some(ref l) = label {
                    l.clone()
                } else {
                    format!("Account {}", existing_count + i + 1)
                };
                acc.priority = priority.unwrap_or(((existing_count + i + 1) as i32) * 10);
                acc.max_concurrency = max_conc;
                acc.soft_limit_hourly = soft_h;
                acc.soft_limit_daily = soft_d;
                acc.auto_switch_soft = auto_sw;
            }
            match insert_or_update_account(&db_g, acc, None) {
                Ok(saved) => created_ids.push(saved.id),
                Err(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": e})),
                    )
                        .into_response();
                }
            }
        }
        let _ = db_g.conn().execute(
            "INSERT INTO audit_events (ts, action, actor, detail) VALUES (?1, 'account_added', 'admin', ?2)",
            params![
                crate::auth::unix_now() as i64,
                format!("created={}", created_ids.len())
            ],
        );
    }

    state.reload_accounts_from_db();
    if !skip_sync {
        for id in &created_ids {
            let _ = state.sync_account_by_id(id).await;
        }
    }

    let views = state
        .db
        .lock()
        .map(|g| build_account_public_views(&g, &state.account_pool, &state.model_catalog))
        .unwrap_or_default();
    let created: Vec<_> = views
        .iter()
        .filter(|v| created_ids.contains(&v.id))
        .cloned()
        .collect();
    Json(json!({
        "ok": true,
        "created_ids": created_ids,
        "created": created,
        "total": views.len(),
    }))
    .into_response()
}


pub(super) async fn api_accounts_patch(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(patch_req): Json<AccountPatch>,
) -> Response {
    let has_token =
        headers.get("x-admin-token").is_some() || headers.get(header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let updated = match state.db.lock() {
        Ok(g) => match patch_account_in_db(&g, &id, &patch_req) {
            Ok(u) => u,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e})),
                )
                    .into_response();
            }
        },
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "db lock error"})),
            )
                .into_response();
        }
    };
    if !updated {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "account not found"})),
        )
            .into_response();
    }
    state.reload_accounts_from_db();
    let view = state.db.lock().ok().and_then(|g| {
        build_account_public_views(&g, &state.account_pool, &state.model_catalog)
            .into_iter()
            .find(|v| v.id == id)
    });
    Json(json!({"ok": true, "account": view})).into_response()
}


pub(super) async fn api_accounts_delete(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let has_token =
        headers.get("x-admin-token").is_some() || headers.get(header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let deleted = match state.db.lock() {
        Ok(g) => match delete_account_in_db(&g, &id) {
            Ok(d) => {
                if d {
                    let _ = g.conn().execute(
                        "INSERT INTO audit_events (ts, action, actor, detail) VALUES (?1, 'account_deleted', 'admin', ?2)",
                        params![crate::auth::unix_now() as i64, format!("id={id}")],
                    );
                }
                d
            }
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e})),
                )
                    .into_response();
            }
        },
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "db lock error"})),
            )
                .into_response();
        }
    };
    if !deleted {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "account not found"})),
        )
            .into_response();
    }
    state.account_pool.remove_account(&id);
    state.model_catalog.remove_account(&id);
    // Clear pinned_account_id if deleted
    {
        let mut cfg = state.config_write();
        if cfg.gateway.pinned_account_id.as_deref() == Some(id.as_str()) {
            cfg.gateway.pinned_account_id = None;
            let strat = cfg.gateway.routing_strategy.clone();
            state.apply_routing_config(&strat, None);
            if let Ok(raw) = serde_json::to_string_pretty(&*cfg) {
                let _ = atomic_write_text(
                    &state.base_dir.join("config.json"),
                    &raw,
                    false,
                    true,
                    NewlineMode::Lf,
                    cfg.server.max_write_bytes,
                );
            }
        }
    }
    Json(json!({"ok": true, "deleted_id": id})).into_response()
}


pub(super) async fn api_accounts_sync(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let has_token =
        headers.get("x-admin-token").is_some() || headers.get(header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    match state.sync_account_by_id(&id).await {
        Ok((cat, warn)) => Json(json!({
            "ok": true,
            "account_id": id,
            "tier": cat.tier,
            "authenticated": cat.authenticated,
            "available_models_count": cat.available_models.len(),
            "warning": warn,
        }))
        .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    }
}


pub(super) async fn api_accounts_clear_cooldown(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let has_token =
        headers.get("x-admin-token").is_some() || headers.get(header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    if !state.account_pool.clear_cooldown(&id) {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "account not found"})),
        )
            .into_response();
    }
    if let Ok(g) = state.db.lock() {
        persist_clear_cooldown(&g, &id);
    }
    let _ = state.sse_tx.send(json!({
        "type": "account_health_changed",
        "account_id": id,
        "status": "active",
        "reason": "cooldown cleared manually",
        "ts": crate::auth::unix_now() as i64,
    }));
    Json(json!({"ok": true, "account_id": id})).into_response()
}


pub(super) async fn api_accounts_verify_all(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let has_token =
        headers.get("x-admin-token").is_some() || headers.get(header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let results = state.verify_all_accounts().await;
    Json(json!({
        "ok": true,
        "checked": results.len(),
        "results": results,
    }))
    .into_response()
}


pub(super) async fn api_usage_get(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<UsageQuery>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let now_secs = crate::auth::unix_now();
    let force_refresh = matches!(
        q.refresh.as_deref().map(str::trim),
        Some("1" | "true" | "yes")
    );
    let stale_ids: Vec<(String, String)> = state
        .account_pool
        .list_sessions()
        .into_iter()
        .filter(|a| {
            if !a.enabled || a.status == "disabled" {
                return false;
            }
            if a.provider == "gemini" {
                let has_native = state
                    .native_engine
                    .resolve_profile_for_account(Some(&a.id))
                    .is_some();
                if !has_native && a.cookie_str.trim().is_empty() {
                    return false;
                }
            }
            if let Some(ref af) = q.account_id
                && !af.is_empty()
                && a.id != *af
            {
                return false;
            }
            if force_refresh {
                return true;
            }
            match state.account_pool.get_realtime_quota(&a.id) {
                Some(rq) => rq.is_stale(now_secs),
                None => true,
            }
        })
        .map(|a| (a.id, a.provider))
        .collect();
    if !stale_ids.is_empty() {
        let mut handles = Vec::with_capacity(stale_ids.len());
        for (aid, prov) in stale_ids {
            let st = Arc::clone(&state);
            handles.push(tokio::spawn(async move {
                if prov == "openai" || prov == "muse" || prov == "claude" {
                    let kind = omni_gemini::WebProviderKind::from_str_lossy(&prov);
                    if let Ok(Ok(sync_res)) = tokio::time::timeout(
                        std::time::Duration::from_secs(18),
                        st.web_provider_engine.sync_profile(&aid, kind),
                    )
                    .await
                        && let Some(q) = sync_res.quota
                    {
                        st.account_pool.set_realtime_quota(&aid, q);
                    }
                } else {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(12),
                        st.web_client.sync_account_usage_quota_for(&aid),
                    )
                    .await;
                }
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }
    let report = match state.db.lock() {
        Ok(g) => build_usage_report(
            &g,
            &state.account_pool,
            q.range.as_deref(),
            q.account_id.as_deref(),
            q.status,
            q.limit.unwrap_or(100),
        ),
        Err(_) => Err("db lock error".to_owned()),
    };
    match report {
        Ok(rep) => Json(rep).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e})),
        )
            .into_response(),
    }
}


pub(super) async fn api_usage_export(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<UsageQuery>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let fmt = q
        .format
        .as_deref()
        .unwrap_or("json")
        .trim()
        .to_ascii_lowercase();
    let report = match state.db.lock() {
        Ok(g) => build_usage_report(
            &g,
            &state.account_pool,
            q.range.as_deref(),
            q.account_id.as_deref(),
            q.status,
            q.limit.unwrap_or(500),
        ),
        Err(_) => Err("db lock error".to_owned()),
    };
    match report {
        Ok(rep) => {
            if fmt == "csv" {
                let csv = format_usage_csv(&rep);
                let mut resp = (StatusCode::OK, csv).into_response();
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/csv; charset=utf-8"),
                );
                resp.headers_mut().insert(
                    header::CONTENT_DISPOSITION,
                    HeaderValue::from_static("attachment; filename=\"gemini-omni-usage.csv\""),
                );
                with_security_headers(resp)
            } else {
                let mut resp = Json(rep).into_response();
                resp.headers_mut().insert(
                    header::CONTENT_DISPOSITION,
                    HeaderValue::from_static("attachment; filename=\"gemini-omni-usage.json\""),
                );
                with_security_headers(resp)
            }
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e})),
        )
            .into_response(),
    }
}

