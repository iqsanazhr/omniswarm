use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream;
use omni_gemini::{AccountSession, DEFAULT_NATIVE_PROFILE_ID, PageTokens, compute_cookie_hash};
use serde::Deserialize;
use serde_json::json;

use super::common::authorize;
use crate::accounts::{
    find_existing_account_meta, insert_or_update_account, persist_account_sync_result,
};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub(super) struct RelayChunkBody {
    pub job_id: String,
    pub data: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct RelayDoneBody {
    pub job_id: String,
    #[serde(default = "default_ok_status")]
    pub status: u16,
}

#[derive(Debug, Deserialize)]
pub(super) struct RelayErrorBody {
    pub job_id: String,
    #[serde(default = "default_err_status")]
    pub status: u16,
    #[serde(default)]
    pub message: String,
}

fn default_ok_status() -> u16 {
    200
}

fn default_err_status() -> u16 {
    502
}

pub(super) async fn api_relay_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let stats = state.extension_relay.stats_snapshot();
    Json(json!({
        "ok": true,
        "connected": stats.connected,
        "clients": stats.clients,
        "jobs_dispatched": stats.jobs_dispatched,
        "jobs_succeeded": stats.jobs_succeeded,
        "jobs_failed": stats.jobs_failed,
        "last_error": stats.last_error,
        "last_model": stats.last_model,
    }))
    .into_response()
}

pub(super) async fn api_relay_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let (client_id, rx, guard) = state.extension_relay.register_client();
    let _ = state.sse_tx.send(json!({
        "type": "extension_relay_status",
        "connected": true,
        "clients": state.extension_relay.connected_count(),
    }));

    // Initial hello event so the extension immediately knows the SSE stream is live.
    let hello = stream::once(async move {
        Ok::<Event, Infallible>(
            Event::default()
                .event("ready")
                .data(json!({ "client_id": client_id }).to_string()),
        )
    });

    let jobs = stream::unfold((rx, guard), |(mut rx, guard)| async move {
        let job = rx.recv().await?;
        let data = serde_json::to_string(&job).unwrap_or_else(|_| "{}".to_owned());
        Some((
            Ok::<Event, Infallible>(Event::default().event("job").data(data)),
            (rx, guard),
        ))
    });

    let combined = futures_util::StreamExt::chain(hello, jobs);
    Sse::new(combined)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("ping"))
        .into_response()
}

pub(super) async fn api_relay_chunk(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<RelayChunkBody>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let accepted = state.extension_relay.push_chunk(&body.job_id, body.data);
    Json(json!({ "ok": accepted })).into_response()
}

pub(super) async fn api_relay_done(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<RelayDoneBody>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let accepted = state.extension_relay.finish_job(&body.job_id, body.status);
    Json(json!({ "ok": accepted })).into_response()
}

pub(super) async fn api_relay_error(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<RelayErrorBody>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let accepted = state
        .extension_relay
        .fail_job(&body.job_id, body.status, body.message);
    Json(json!({ "ok": accepted })).into_response()
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct NativeLoginBody {
    #[serde(default)]
    pub profile_id: Option<String>,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub auth_user: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub new_account: Option<bool>,
}

pub(super) async fn api_native_engine_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let stats = state.native_engine.stats_snapshot().await;
    Json(json!({
        "ok": true,
        "engine": stats,
    }))
    .into_response()
}

pub(super) async fn api_native_engine_warm(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<NativeLoginBody>>,
) -> Response {
    let has_token = headers.get("x-admin-token").is_some()
        || headers.get(axum::http::header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let req = body.map(|b| b.0).unwrap_or_default();
    let profile_id = req
        .profile_id
        .or_else(|| {
            state
                .native_engine
                .resolve_profile_for_account(req.account_id.as_deref())
        })
        .unwrap_or_else(|| DEFAULT_NATIVE_PROFILE_ID.to_owned());
    match state
        .native_engine
        .warm_profile(&profile_id, req.auth_user.as_deref())
        .await
    {
        Ok(()) => {
            let stats = state.native_engine.stats_snapshot().await;
            Json(json!({ "ok": true, "profile_id": profile_id, "engine": stats })).into_response()
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": e })),
        )
            .into_response(),
    }
}

pub(super) async fn api_native_engine_login(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<NativeLoginBody>>,
) -> Response {
    let has_token = headers.get("x-admin-token").is_some()
        || headers.get(axum::http::header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let req = body.map(|b| b.0).unwrap_or_default();
    let provider_kind = omni_gemini::WebProviderKind::from_str_lossy(
        req.provider.as_deref().unwrap_or("gemini"),
    );

    if provider_kind != omni_gemini::WebProviderKind::Gemini {
        let prefix = provider_kind.as_str();
        let profile_id = req
            .profile_id
            .as_deref()
            .or(req.account_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                format!(
                    "{prefix}-{}",
                    &uuid::Uuid::new_v4().simple().to_string()[..10]
                )
            });
        let timeout = Duration::from_secs(req.timeout_secs.unwrap_or(300).clamp(30, 900));
        let sync_res = match state
            .web_provider_engine
            .interactive_login_and_sync(&profile_id, provider_kind, timeout)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "ok": false, "error": e })),
                )
                    .into_response();
            }
        };

        let mut acc = AccountSession::from_cookie_str("", None);
        acc.id = profile_id.clone();
        acc.provider = prefix.to_owned();
        acc.cookie_hash = format!("{prefix}:{profile_id}");
        acc.tier = sync_res.tier.clone();
        acc.status = if sync_res.authenticated {
            "active".to_owned()
        } else {
            "auth_error".to_owned()
        };
        acc.label = req
            .label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| sync_res.label_hint.clone())
            .unwrap_or_else(|| match provider_kind {
                omni_gemini::WebProviderKind::OpenAi => format!("OpenAI ChatGPT ({})", sync_res.tier),
                omni_gemini::WebProviderKind::Muse => "Muse.ai (Atlas)".to_owned(),
                omni_gemini::WebProviderKind::Claude => format!("Claude ({})", sync_res.tier),
                omni_gemini::WebProviderKind::Gemini => "Gemini".to_owned(),
            });
        acc.priority = 10;

        let cat_json = serde_json::to_string(&sync_res.catalog).ok();
        let saved_id = if let Ok(db_g) = state.db.lock() {
            insert_or_update_account(&db_g, &acc, cat_json.as_deref())
                .ok()
                .map(|s| {
                    persist_account_sync_result(&db_g, &s.id, &sync_res.catalog, None);
                    s.id
                })
        } else {
            None
        };
        state.reload_accounts_from_db();
        if let Some(ref aid) = saved_id {
            if let Some(q) = sync_res.quota.clone() {
                state.account_pool.set_realtime_quota(aid, q);
            }
            state
                .model_catalog
                .update_for_account(aid, sync_res.catalog.clone());
            let agg = state.model_catalog.snapshot();
            state.persist_catalog(&agg);
        }
        let _ = state.sse_tx.send(json!({
            "type": "native_login_completed",
            "provider": prefix,
            "profile_id": profile_id,
            "account_id": saved_id,
            "authenticated": sync_res.authenticated,
        }));
        return Json(json!({
            "ok": true,
            "provider": prefix,
            "profile_id": profile_id,
            "account_id": saved_id,
            "authenticated": sync_res.authenticated,
            "tier": sync_res.tier,
            "models_count": sync_res.catalog.available_models.len(),
        }))
        .into_response();
    }

    let explicit_profile = req
        .profile_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let explicit_account = req
        .account_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let existing_accounts_count = state.account_pool.len();
    let wants_new_account = req.new_account == Some(true)
        || (req.new_account.is_none() && existing_accounts_count > 0);
    let (profile_id, target_account_id) = if wants_new_account
        && explicit_profile.is_none()
        && explicit_account.is_none()
    {
        let fresh_id = format!("acc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        (fresh_id.clone(), Some(fresh_id))
    } else {
        let pid = explicit_profile
            .or_else(|| explicit_account.clone())
            .unwrap_or_else(|| DEFAULT_NATIVE_PROFILE_ID.to_owned());
        (pid, explicit_account)
    };
    let timeout = Duration::from_secs(req.timeout_secs.unwrap_or(300).clamp(30, 900));
    let auth_user_req = req
        .auth_user
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let sync_res = match state
        .native_engine
        .interactive_login_and_sync(&profile_id, auth_user_req.as_deref(), timeout)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": e })),
            )
                .into_response();
        }
    };

    let saved_id = persist_native_sync_to_pool_and_db(
        &state,
        &sync_res,
        target_account_id.as_deref(),
        req.label.as_deref(),
    );
    let stats = state.native_engine.stats_snapshot().await;
    let _ = state.sse_tx.send(json!({
        "type": "native_login_completed",
        "profile_id": sync_res.profile_id,
        "account_id": saved_id,
        "authenticated": sync_res.authenticated,
    }));

    Json(json!({
        "ok": true,
        "profile_id": sync_res.profile_id,
        "account_id": saved_id,
        "auth_user": sync_res.auth_user,
        "authenticated": sync_res.authenticated,
        "tier": sync_res.catalog.as_ref().map(|c| c.tier.as_str()).unwrap_or("unknown"),
        "models_count": sync_res.catalog.as_ref().map(|c| c.available_models.len()).unwrap_or(0),
        "engine": stats,
    }))
    .into_response()
}

pub(super) async fn api_native_engine_sync(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<NativeLoginBody>>,
) -> Response {
    let has_token = headers.get("x-admin-token").is_some()
        || headers.get(axum::http::header::AUTHORIZATION).is_some();
    if let Err(r) = authorize(&state, &headers, !has_token) {
        return r;
    }
    let req = body.map(|b| b.0).unwrap_or_default();
    let sig = state.model_catalog.query_signature();
    let explicit_pid = req
        .profile_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            req.account_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|aid| state.native_engine.resolve_profile_for_account(Some(aid)))
        });

    let profiles_to_sync: Vec<String> = if let Some(pid) = explicit_pid {
        vec![pid]
    } else {
        let bound = state.native_engine.list_bound_profiles();
        if bound.is_empty() {
            vec![DEFAULT_NATIVE_PROFILE_ID.to_owned()]
        } else {
            bound
        }
    };

    let mut synced_ids: Vec<String> = Vec::new();
    let mut last_res: Option<omni_gemini::NativeCatalogSyncResult> = None;
    let mut last_err: Option<String> = None;

    for pid in profiles_to_sync {
        match state
            .native_engine
            .sync_catalog_and_cookies(&pid, req.auth_user.as_deref(), Some(&sig))
            .await
        {
            Ok(sync_res) => {
                let tid_owned = req.account_id.clone().or_else(|| {
                    if pid.starts_with("acc-") {
                        Some(pid.clone())
                    } else {
                        None
                    }
                });
                if let Some(saved_id) = persist_native_sync_to_pool_and_db(
                    &state,
                    &sync_res,
                    tid_owned.as_deref(),
                    req.label.as_deref(),
                ) {
                    synced_ids.push(saved_id);
                }
                last_res = Some(sync_res);
            }
            Err(e) => {
                last_err = Some(e);
            }
        }
    }

    if let Some(sync_res) = last_res {
        let stats = state.native_engine.stats_snapshot().await;
        Json(json!({
            "ok": true,
            "profile_id": sync_res.profile_id,
            "account_id": synced_ids.last().cloned(),
            "synced_account_ids": synced_ids,
            "authenticated": sync_res.authenticated,
            "tier": sync_res.catalog.as_ref().map(|c| c.tier.as_str()).unwrap_or("unknown"),
            "models_count": sync_res.catalog.as_ref().map(|c| c.available_models.len()).unwrap_or(0),
            "engine": stats,
        }))
        .into_response()
    } else {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": last_err.unwrap_or_else(|| "sync failed".to_owned()) })),
        )
            .into_response()
    }
}

fn persist_native_sync_to_pool_and_db(
    state: &Arc<AppState>,
    sync_res: &omni_gemini::NativeCatalogSyncResult,
    target_account_id: Option<&str>,
    label_opt: Option<&str>,
) -> Option<String> {
    if !sync_res.authenticated && target_account_id.is_none() {
        return None;
    }
    let cookie_str = sync_res
        .cookies
        .as_ref()
        .map(|c| c.cookie_str.clone())
        .unwrap_or_default();
    if cookie_str.is_empty() && target_account_id.is_none() {
        return None;
    }
    let au = if sync_res.auth_user == "0" {
        None
    } else {
        Some(sync_res.auth_user.clone())
    };
    let mut acc = AccountSession::from_cookie_str(&cookie_str, au.clone());
    acc.xsrf_token = sync_res.xsrf_token.clone();
    acc.gemini_bl = sync_res.gemini_bl.clone();
    acc.cookie_hash = compute_cookie_hash(&acc.cookie_str, au.as_deref());
    if let Some(ref cat) = sync_res.catalog {
        acc.tier = cat.tier.clone();
    }
    acc.status = if sync_res.authenticated {
        "active".to_owned()
    } else {
        "auth_error".to_owned()
    };

    let cat_json = sync_res
        .catalog
        .as_ref()
        .and_then(|c| serde_json::to_string(c).ok());

    let saved_id = if let Ok(db_g) = state.db.lock() {
        let mut matched_meta =
            find_existing_account_meta(&db_g, target_account_id, &acc.cookie_hash)
                .ok()
                .flatten()
                .map(|(m, _)| m);
        if matched_meta.is_none()
            && target_account_id.is_none()
            && sync_res.profile_id == DEFAULT_NATIVE_PROFILE_ID
        {
            // Only match existing default Native Google row when syncing the shared default profile
            // without an explicit target_account_id so new isolated profiles never overwrite existing accounts.
            let default_label = format!("Native Google (u/{})", sync_res.auth_user);
            let existing_native_id: Option<String> = db_g
                .conn()
                .query_row(
                    "SELECT id FROM accounts WHERE label = ?1 ORDER BY updated_at DESC LIMIT 1",
                    rusqlite::params![&default_label],
                    |r| r.get(0),
                )
                .ok();
            if let Some(ref eid) = existing_native_id {
                matched_meta = find_existing_account_meta(&db_g, Some(eid), "")
                    .ok()
                    .flatten()
                    .map(|(m, _)| m);
            }
        }
        if let Some(meta) = matched_meta {
            acc.id = meta.id;
            acc.label = label_opt
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or(meta.label);
            acc.enabled = meta.enabled;
            acc.priority = meta.priority;
            acc.max_concurrency = meta.max_concurrency;
            acc.soft_limit_hourly = meta.soft_limit_hourly;
            acc.soft_limit_daily = meta.soft_limit_daily;
            acc.auto_switch_soft = meta.auto_switch_soft;
        } else {
            acc.id = target_account_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    format!("acc-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
                });
            let tier_title = match acc.tier.as_str() {
                "ultra" => "Ultra",
                "pro" => "Pro",
                "plus" => "Plus",
                "free" => "Free",
                _ => "Google",
            };
            acc.label = label_opt
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    if sync_res.profile_id == DEFAULT_NATIVE_PROFILE_ID {
                        format!("Native {tier_title} (u/{})", sync_res.auth_user)
                    } else {
                        format!("Native {tier_title} (#{})", &acc.id[acc.id.len().saturating_sub(4)..])
                    }
                });
            acc.priority = 10;
        }
        insert_or_update_account(&db_g, &acc, cat_json.as_deref())
            .ok()
            .map(|s| {
                if let Some(ref cat) = sync_res.catalog {
                    persist_account_sync_result(&db_g, &s.id, cat, None);
                }
                s.id
            })
    } else {
        None
    };

    state.reload_accounts_from_db();
    if let Some(ref aid) = saved_id {
        if sync_res.xsrf_token.is_some() || sync_res.gemini_bl.is_some() {
            state.account_pool.update_page_tokens_by_id(
                aid,
                &PageTokens {
                    xsrf_token: sync_res.xsrf_token.clone(),
                    gemini_bl: sync_res.gemini_bl.clone(),
                    ..Default::default()
                },
            );
        }
        if let Some(ref cat) = sync_res.catalog {
            state.model_catalog.update_for_account(aid, cat.clone());
            let agg = state.model_catalog.snapshot();
            state.persist_catalog(&agg);
        }
        if let Some(ref q) = sync_res.quota {
            state.account_pool.set_realtime_quota(aid, q.clone());
        }
    }
    saved_id
}
