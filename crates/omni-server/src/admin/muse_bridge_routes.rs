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

pub(super) async fn api_muse_bridge_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(r) = authorize(&state, &headers, true) {
        return r;
    }
    let cfg = state.muse_bridge.update_config(&body);
    if cfg.enabled && cfg.transport == "edge_wss" {
        state.muse_bridge.start_edge_relay(Arc::clone(&state)).await;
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

    let app_cfg = state.config_snapshot();
    let mcp_port = app_cfg.server.port;

    match cfg.transport.as_str() {
        "edge_wss" => {
            if cfg.edge_relay_url.trim().is_empty() {
                state.muse_bridge.set_enabled(false);
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "ok": false,
                        "error": "Edge Relay WSS URL is required when transport is 'edge_wss'."
                    })),
                )
                    .into_response();
            }
            state.muse_bridge.start_edge_relay(Arc::clone(&state)).await;
        }
        "custom_url" => {
            state.muse_bridge.stop_edge_relay().await;
            if cfg.custom_public_url.trim().is_empty() {
                state.muse_bridge.set_enabled(false);
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "ok": false,
                        "error": "Custom Public URL (e.g. https://your-host/muse-mcp) is required when transport is 'custom_url'."
                    })),
                )
                    .into_response();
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
                    return (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({
                            "ok": false,
                            "error": st.error.clone().unwrap_or_else(|| format!("Failed to start {} tunnel", cfg.transport)),
                            "tunnel": st,
                        })),
                    )
                        .into_response();
                }
                state.muse_bridge.set_started_tunnel_by_bridge(true);
            }
        }
        _ => {}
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
