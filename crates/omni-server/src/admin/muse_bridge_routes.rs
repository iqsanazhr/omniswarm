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

pub(super) async fn api_muse_bridge_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, false) {
        return r;
    }
    let tunnel = state.tunnel.status();
    Json(state.muse_bridge.status_json(&tunnel).await).into_response()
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
    Json(state.muse_bridge.status_json(&tunnel).await).into_response()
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
    Json(state.muse_bridge.status_json(&tunnel).await).into_response()
}

pub(super) async fn api_muse_bridge_disable(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    state.muse_bridge.set_enabled(false);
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
    Json(state.muse_bridge.status_json(&tunnel).await).into_response()
}

pub(super) async fn api_muse_bridge_auto_pair(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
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

    // Find active Muse account ID from AccountPool
    let muse_account_id: Option<String> = state
        .account_pool
        .list_sessions()
        .into_iter()
        .find(|s| s.enabled && s.provider.eq_ignore_ascii_case("muse"))
        .map(|s| s.id);
    let Some(profile_id) = muse_account_id else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "No enabled Muse account found in AI Accounts. Login to Muse first."
            })),
        )
            .into_response();
    };

    state.muse_bridge.emit_event(MuseBridgeEvent {
        ts_ms: unix_now_ms(),
        kind: "auto_pair_started".to_owned(),
        call_id: None,
        tool_name: None,
        summary: format!("Starting 1-click Auto-Pair to Muse ({profile_id})"),
        arguments: None,
        elapsed_ms: None,
        used_sse: None,
        heartbeats: None,
        ok: None,
    });

    match state
        .web_provider_engine
        .auto_pair_muse_mcp(&profile_id, &pairing_prompt, &bearer_token, &allowed_host)
        .await
    {
        Ok(result) => {
            let ok = result.get("ok").and_then(Value::as_bool).unwrap_or(false);
            let approved = result
                .get("approved_count")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            state.muse_bridge.emit_event(MuseBridgeEvent {
                ts_ms: unix_now_ms(),
                kind: if ok {
                    "auto_pair_completed".to_owned()
                } else {
                    "auto_pair_failed".to_owned()
                },
                call_id: None,
                tool_name: None,
                summary: if ok {
                    format!("Auto-Pair finished (vault submitted, {approved} host approvals)")
                } else {
                    result
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("Auto-Pair did not finish")
                        .to_owned()
                },
                arguments: None,
                elapsed_ms: None,
                used_sse: None,
                heartbeats: None,
                ok: Some(ok),
            });
            Json(json!({
                "ok": ok,
                "profile_id": profile_id,
                "mcp_url": mcp_url,
                "allowed_host": allowed_host,
                "result": result,
            }))
            .into_response()
        }
        Err(err) => {
            state.muse_bridge.emit_event(MuseBridgeEvent {
                ts_ms: unix_now_ms(),
                kind: "auto_pair_failed".to_owned(),
                call_id: None,
                tool_name: None,
                summary: format!("Auto-Pair error: {err}"),
                arguments: None,
                elapsed_ms: None,
                used_sse: None,
                heartbeats: None,
                ok: Some(false),
            });
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": err })),
            )
                .into_response()
        }
    }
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
