use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

use super::common::authorize;
use crate::muse_bridge::{MuseBridgeEvent, unix_now_ms};
use crate::state::AppState;

fn collect_muse_accounts(state: &AppState, tunnel: &crate::tunnel::TunnelStatus) -> Vec<Value> {
    let mcp_url = state.muse_bridge.effective_mcp_url(tunnel);
    state
        .account_pool
        .list_sessions()
        .into_iter()
        .filter(|s| s.provider.eq_ignore_ascii_case("muse"))
        .map(|s| {
            let paired_at = state.muse_bridge.paired_at_for_account(&s.id);
            let paired = state
                .muse_bridge
                .is_account_paired(&s.id, mcp_url.as_deref());
            json!({
                "id": s.id,
                "label": s.label,
                "enabled": s.enabled,
                "paired": paired,
                "paired_at": paired_at,
            })
        })
        .collect()
}

fn sync_approved_bridge_host(state: &AppState, tunnel: &crate::tunnel::TunnelStatus) {
    if !state.muse_bridge.is_enabled() {
        state.web_provider_engine.set_muse_approved_bridge_host(None);
        return;
    }
    let host = state
        .muse_bridge
        .effective_mcp_url(tunnel)
        .and_then(|u| url::Url::parse(&u).ok())
        .and_then(|u| u.host_str().map(str::to_owned));
    state.web_provider_engine.set_muse_approved_bridge_host(host);
}

pub(super) async fn api_muse_bridge_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let tunnel = state.tunnel.status();
    sync_approved_bridge_host(&state, &tunnel);
    let accounts = collect_muse_accounts(&state, &tunnel);
    Json(
        state
            .muse_bridge
            .status_json_with_accounts(&tunnel, accounts)
            .await,
    )
    .into_response()
}

async fn ensure_bridge_transport(
    state: &Arc<AppState>,
    cfg: &crate::muse_bridge::MuseBridgeConfig,
) -> Result<(), (StatusCode, Value)> {
    let app_cfg = state.config_snapshot();
    let mcp_port = app_cfg.server.port;

    match cfg.transport.as_str() {
        "edge_wss" => {
            if cfg.edge_relay_url.trim().is_empty() {
                state.muse_bridge.set_enabled(false);
                return Err((
                    StatusCode::BAD_REQUEST,
                    json!({
                        "ok": false,
                        "error": "Edge Relay WSS URL is required when transport is 'edge_wss'."
                    }),
                ));
            }
            state.muse_bridge.start_edge_relay(Arc::clone(state)).await;
        }
        "custom_url" => {
            state.muse_bridge.stop_edge_relay().await;
            if cfg.custom_public_url.trim().is_empty() {
                state.muse_bridge.set_enabled(false);
                return Err((
                    StatusCode::BAD_REQUEST,
                    json!({
                        "ok": false,
                        "error": "Custom Public URL (e.g. https://your-host/muse-mcp) is required when transport is 'custom_url'."
                    }),
                ));
            }
        }
        "cloudflare" | "ngrok" | "tailscale" => {
            state.muse_bridge.stop_edge_relay().await;
            let cur_tunnel = state.tunnel.status();
            let needs_start = !cur_tunnel.active
                || !cur_tunnel.mode.eq_ignore_ascii_case(&cfg.transport);
            if needs_start {
                let mut tun_cfg = app_cfg.tunnel.clone();
                tun_cfg.mode = cfg.transport.clone();
                tun_cfg.expose = "public".to_owned();
                tun_cfg.target_port = mcp_port;
                let st = if cfg.transport == "ngrok" {
                    state
                        .tunnel
                        .start_ngrok(
                            "public",
                            tun_cfg.https_port,
                            mcp_port,
                            &state.base_dir,
                            None,
                            false,
                            false,
                        )
                        .await
                } else {
                    let mcp_tok = state.mcp_token_value();
                    state
                        .tunnel
                        .start(&tun_cfg, mcp_port, &mcp_tok, &state.base_dir)
                        .await
                };
                if !st.active {
                    state.muse_bridge.set_enabled(false);
                    return Err((
                        StatusCode::BAD_GATEWAY,
                        json!({
                            "ok": false,
                            "error": st.error.clone().unwrap_or_else(|| format!("Failed to start {} tunnel", cfg.transport)),
                            "tunnel": st,
                        }),
                    ));
                }
                state.muse_bridge.set_started_tunnel_by_bridge(true);
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) async fn api_muse_bridge_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let cfg = state.muse_bridge.update_config(&body);
    if cfg.enabled {
        if let Err((status, val)) = ensure_bridge_transport(&state, &cfg).await {
            return (status, Json(val)).into_response();
        }
    } else if cfg.transport != "edge_wss" {
        state.muse_bridge.stop_edge_relay().await;
    }
    let tunnel = state.tunnel.status();
    sync_approved_bridge_host(&state, &tunnel);
    let accounts = collect_muse_accounts(&state, &tunnel);
    Json(
        state
            .muse_bridge
            .status_json_with_accounts(&tunnel, accounts)
            .await,
    )
    .into_response()
}

pub(super) async fn api_muse_bridge_enable(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    if let Some(Json(v)) = body {
        state.muse_bridge.update_config(&v);
    }
    let cfg = state.muse_bridge.config();
    state.muse_bridge.set_enabled(true);

    if let Err((status, val)) = ensure_bridge_transport(&state, &cfg).await {
        return (status, Json(val)).into_response();
    }

    state.muse_bridge.emit_event(MuseBridgeEvent {
        ts_ms: unix_now_ms(),
        kind: "bridge_enabled".to_owned(),
        call_id: None,
        tool_name: None,
        summary: format!(
            "Muse MCP Bridge enabled (mode={}, transport={})",
            cfg.execution_mode, cfg.transport
        ),
        arguments: None,
        elapsed_ms: None,
        used_sse: None,
        heartbeats: None,
        ok: Some(true),
    });

    let tunnel = state.tunnel.status();
    sync_approved_bridge_host(&state, &tunnel);
    let accounts = collect_muse_accounts(&state, &tunnel);
    Json(
        state
            .muse_bridge
            .status_json_with_accounts(&tunnel, accounts)
            .await,
    )
    .into_response()
}

pub(super) async fn api_muse_bridge_disable(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    state.muse_bridge.set_enabled(false);
    state.muse_bridge.reset_pairing_state();
    state.web_provider_engine.set_muse_approved_bridge_host(None);
    state
        .muse_bridge
        .cancel_all_pending("Disabled by user kill switch in Security Settings")
        .await;
    state.muse_bridge.stop_edge_relay().await;
    if state.muse_bridge.started_tunnel_by_bridge() {
        let _ = state.tunnel.stop(true).await;
        state.muse_bridge.set_started_tunnel_by_bridge(false);
    }
    state.muse_bridge.emit_event(MuseBridgeEvent {
        ts_ms: unix_now_ms(),
        kind: "bridge_disabled".to_owned(),
        call_id: None,
        tool_name: None,
        summary: "Muse MCP Bridge disabled (kill switch)".to_owned(),
        arguments: None,
        elapsed_ms: None,
        used_sse: None,
        heartbeats: None,
        ok: Some(true),
    });

    let tunnel = state.tunnel.status();
    let accounts = collect_muse_accounts(&state, &tunnel);
    Json(
        state
            .muse_bridge
            .status_json_with_accounts(&tunnel, accounts)
            .await,
    )
    .into_response()
}

pub(super) async fn api_muse_bridge_auto_pair(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    if !state.muse_bridge.is_enabled() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "Muse MCP Bridge is offline. Click Enable Muse Bridge first."
            })),
        )
            .into_response();
    }
    let tunnel = state.tunnel.status();
    let Some(mcp_url) = state.muse_bridge.effective_mcp_url(&tunnel) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "No public MCP URL available yet. Ensure the tunnel or custom URL is active."
            })),
        )
            .into_response();
    };
    let allowed_host = url::Url::parse(&mcp_url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .unwrap_or_default();
    state
        .web_provider_engine
        .set_muse_approved_bridge_host((!allowed_host.is_empty()).then(|| allowed_host.clone()));
    let pairing_prompt = state.muse_bridge.build_pairing_prompt(&mcp_url);
    let bearer_token = state.mcp_token_value();
    if bearer_token.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "MCP Bearer token is not configured."
            })),
        )
            .into_response();
    }

    let req_body = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    let pair_all = req_body
        .get("pair_all")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let requested_account_id = req_body
        .get("account_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let enabled_muse_accounts: Vec<(String, String)> = state
        .account_pool
        .list_sessions()
        .into_iter()
        .filter(|s| s.enabled && s.provider.eq_ignore_ascii_case("muse"))
        .map(|s| {
            let lbl = if s.label.trim().is_empty() {
                s.id.clone()
            } else {
                s.label.clone()
            };
            (s.id, lbl)
        })
        .collect();

    if enabled_muse_accounts.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "No enabled Muse account found in AI Accounts. Login to Muse first."
            })),
        )
            .into_response();
    }

    let targets: Vec<(String, String)> = if pair_all {
        enabled_muse_accounts
    } else if let Some(ref target_id) = requested_account_id {
        let found: Vec<(String, String)> = enabled_muse_accounts
            .into_iter()
            .filter(|(id, _)| id == target_id)
            .collect();
        if found.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "ok": false,
                    "error": format!("Muse account '{target_id}' was not found or is disabled.")
                })),
            )
                .into_response();
        }
        found
    } else {
        vec![enabled_muse_accounts[0].clone()]
    };

    let total_targets = targets.len();
    let initial_stage = if total_targets > 1 {
        format!("1/5 Starting Auto-Pair for {total_targets} Muse accounts…")
    } else {
        "1/5 Starting 1-click Auto-Pair to Muse…".to_owned()
    };

    // Anti-double-click guard: if Auto-Pair is already running, return current live status immediately
    if !state.muse_bridge.try_begin_pairing(&initial_stage) {
        let accounts = collect_muse_accounts(&state, &tunnel);
        let mut st = state
            .muse_bridge
            .status_json_with_accounts(&tunnel, accounts)
            .await;
        if let Some(obj) = st.as_object_mut() {
            obj.insert("already_running".to_owned(), json!(true));
        }
        return Json(st).into_response();
    }

    let target_ids: Vec<String> = targets.iter().map(|(id, _)| id.clone()).collect();
    state.muse_bridge.emit_event(MuseBridgeEvent {
        ts_ms: unix_now_ms(),
        kind: "auto_pair_started".to_owned(),
        call_id: None,
        tool_name: None,
        summary: if total_targets > 1 {
            format!("Starting Auto-Pair for {total_targets} Muse accounts")
        } else {
            format!("Starting 1-click Auto-Pair to Muse ({})", targets[0].1)
        },
        arguments: None,
        elapsed_ms: None,
        used_sse: None,
        heartbeats: None,
        ok: None,
    });

    // Run Auto-Pair in background so HTTP responds immediately and UI polls live step progress
    let state_bg = Arc::clone(&state);
    let prompt_bg = pairing_prompt.clone();
    let token_bg = bearer_token.clone();
    let host_bg = allowed_host.clone();
    let mcp_url_bg = mcp_url.clone();
    tokio::spawn(async move {
        let mut succeeded = 0usize;
        let mut failed_msgs: Vec<String> = Vec::new();
        let mut total_approvals = 0u64;

        for (idx, (pid, label)) in targets.iter().enumerate() {
            let prefix = if total_targets > 1 {
                format!("[{}/{}: {}] ", idx + 1, total_targets, label)
            } else {
                String::new()
            };
            let state_prog = Arc::clone(&state_bg);
            let state_hs = Arc::clone(&state_bg);
            let prefix_cb = prefix.clone();
            let outcome = state_bg
                .web_provider_engine
                .auto_pair_muse_mcp(
                    pid,
                    &prompt_bg,
                    &token_bg,
                    &host_bg,
                    move |stage| {
                        let formatted = format!("{prefix_cb}{stage}");
                        state_prog.muse_bridge.set_pairing_stage(&formatted);
                        state_prog.muse_bridge.emit_event(MuseBridgeEvent {
                            ts_ms: unix_now_ms(),
                            kind: "auto_pair_progress".to_owned(),
                            call_id: None,
                            tool_name: None,
                            summary: formatted,
                            arguments: None,
                            elapsed_ms: None,
                            used_sse: None,
                            heartbeats: None,
                            ok: None,
                        });
                    },
                    move || state_hs.muse_bridge.has_seen_muse(),
                )
                .await;

            match outcome {
                Ok(result) => {
                    let ok = result.get("ok").and_then(Value::as_bool).unwrap_or(false);
                    let approved = result
                        .get("approved_count")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    total_approvals += approved;
                    if ok {
                        succeeded += 1;
                        state_bg.muse_bridge.mark_account_paired(pid, Some(&mcp_url_bg));
                    } else {
                        let msg = result
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("Auto-Pair did not finish")
                            .to_owned();
                        failed_msgs.push(format!("{label}: {msg}"));
                    }
                }
                Err(err) => {
                    failed_msgs.push(format!("{label}: {err}"));
                }
            }
        }

        let all_ok = succeeded == total_targets && failed_msgs.is_empty();
        let summary = if all_ok {
            if total_targets > 1 {
                format!(
                    "Paired all {succeeded}/{total_targets} Muse accounts ({total_approvals} approval(s) granted)."
                )
            } else if state_bg.muse_bridge.has_seen_muse() {
                format!(
                    "Muse MCP handshake verified ({total_approvals} host approval(s) granted)."
                )
            } else {
                format!(
                    "Vault submitted & {total_approvals} host approval(s) granted. Waiting for Muse handshake…"
                )
            }
        } else if succeeded > 0 {
            format!(
                "Paired {succeeded}/{total_targets} Muse accounts; failed: {}",
                failed_msgs.join(" | ")
            )
        } else {
            failed_msgs
                .into_iter()
                .next()
                .unwrap_or_else(|| "Auto-Pair did not finish".to_owned())
        };

        let ok_flag = all_ok || succeeded > 0;
        state_bg.muse_bridge.finish_pairing(
            ok_flag,
            &summary,
            if all_ok { None } else { Some(summary.clone()) },
        );
        state_bg.muse_bridge.emit_event(MuseBridgeEvent {
            ts_ms: unix_now_ms(),
            kind: if all_ok {
                "auto_pair_completed".to_owned()
            } else {
                "auto_pair_failed".to_owned()
            },
            call_id: None,
            tool_name: None,
            summary,
            arguments: None,
            elapsed_ms: None,
            used_sse: None,
            heartbeats: None,
            ok: Some(all_ok),
        });
    });

    let accounts = collect_muse_accounts(&state, &tunnel);
    let mut st = state
        .muse_bridge
        .status_json_with_accounts(&tunnel, accounts)
        .await;
    if let Some(obj) = st.as_object_mut() {
        obj.insert("started".to_owned(), json!(true));
        obj.insert("profile_id".to_owned(), json!(target_ids.first().cloned()));
        obj.insert("target_ids".to_owned(), json!(target_ids));
        obj.insert("pair_all".to_owned(), json!(pair_all));
        obj.insert("allowed_host".to_owned(), json!(allowed_host));
    }
    (StatusCode::ACCEPTED, Json(st)).into_response()
}

pub(super) async fn api_muse_bridge_events(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let rx = state.muse_bridge.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|res| match res {
        Ok(ev) => {
            let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_owned());
            Some(Ok::<Event, Infallible>(
                Event::default().event(ev.kind).data(data),
            ))
        }
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}
