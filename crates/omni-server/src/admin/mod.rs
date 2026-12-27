use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use axum::{Json, Router};
use omni_core::VERSION;
use rust_embed::Embed;
use serde_json::{Value, json};

use crate::state::AppState;

mod accounts_routes;
mod auth_routes;
mod common;
mod gateway_routes;
mod muse_bridge_routes;
mod plugins_tunnel_routes;
mod relay_routes;
mod security_routes;
mod system_routes;

use accounts_routes::*;
use auth_routes::*;
use common::with_security_headers;
use gateway_routes::*;
use muse_bridge_routes::*;
use plugins_tunnel_routes::*;
use relay_routes::*;
use security_routes::*;
use system_routes::*;

#[derive(Embed)]
#[folder = "../../web"]
struct WebAssets;

pub fn admin_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/static/{*path}", get(serve_static))
        .route("/health", get(admin_health))
        .route("/api/auth/info", get(auth_info))
        .route("/api/login", post(login))
        .route("/api/logout", post(logout))
        .route("/api/me", get(me))
        .route("/api/status", get(api_status))
        .route("/api/system", get(api_system))
        .route("/api/changelog", get(api_changelog))
        .route("/api/events", get(api_events))
        .route("/api/config", get(api_config_get).put(api_config_put))
        .route("/api/tools", get(api_tools_get))
        .route("/api/tools/policy", put(api_tools_policy_put))
        .route("/api/mcp/exposure-mode", put(api_mcp_exposure_mode_put))
        .route("/api/approvals", get(api_approvals_get))
        .route("/api/approvals/{id}", post(api_approval_decide))
        .route("/api/undo", get(api_undo_get))
        .route("/api/undo/{id}", post(api_undo_restore))
        .route("/api/jobs", get(api_jobs_get))
        .route("/api/jobs/{id}/stop", post(api_job_stop))
        .route("/api/memory", get(api_memory_get).put(api_memory_put))
        .route("/api/agent-rules", get(api_rules_get).put(api_rules_put))
        .route("/api/mcp-servers", get(api_mcp_list).post(api_mcp_add))
        .route("/api/mcp-servers/{id}", delete(api_mcp_delete))
        .route("/api/logs/audit", get(api_audit_logs))
        .route("/api/control/emergency", post(api_emergency))
        .route("/api/control/maintenance", post(api_control_maintenance))
        .route("/api/gateway/status", get(api_gateway_status))
        .route("/api/gateway/routing", put(api_gateway_routing_put))
        .route("/api/gateway/models/sync", post(api_gateway_models_sync))
        .route("/api/gateway/cookies", post(api_gateway_cookies))
        .route(
            "/api/custom-providers",
            get(api_custom_providers_list).post(api_custom_providers_upsert),
        )
        .route(
            "/api/custom-providers/scan",
            post(api_custom_providers_scan),
        )
        .route(
            "/api/custom-providers/{id}",
            delete(api_custom_providers_delete),
        )
        .route("/api/relay/status", get(api_relay_status))
        .route("/api/relay/stream", get(api_relay_stream))
        .route(
            "/api/relay/chunk",
            post(api_relay_chunk).layer(DefaultBodyLimit::max(16 * 1024 * 1024)),
        )
        .route("/api/relay/done", post(api_relay_done))
        .route("/api/relay/error", post(api_relay_error))
        .route("/api/native-engine/status", get(api_native_engine_status))
        .route("/api/native-engine/login", post(api_native_engine_login))
        .route("/api/native-engine/sync", post(api_native_engine_sync))
        .route("/api/native-engine/warm", post(api_native_engine_warm))
        .route("/api/accounts", get(api_accounts_list).post(api_accounts_create))
        .route("/api/accounts/verify-all", post(api_accounts_verify_all))
        .route(
            "/api/accounts/{id}",
            patch(api_accounts_patch).delete(api_accounts_delete),
        )
        .route("/api/accounts/{id}/sync", post(api_accounts_sync))
        .route(
            "/api/accounts/{id}/clear-cooldown",
            post(api_accounts_clear_cooldown),
        )
        .route("/api/usage", get(api_usage_get))
        .route("/api/usage/export", get(api_usage_export))
        .route("/api/skills/sync", post(api_skills_sync))
        .route("/api/skills/search", get(api_skills_search))
        .route("/api/skills/{name}", get(api_skills_load))
        .route(
            "/api/agent/chat",
            post(api_agent_chat).layer(DefaultBodyLimit::max(32 * 1024 * 1024)),
        )
        .route("/api/tunnel/status", get(api_tunnel_status))
        .route("/api/tunnel/start", post(api_tunnel_start))
        .route("/api/tunnel/stop", post(api_tunnel_stop))
        .route("/api/muse-bridge/status", get(api_muse_bridge_status))
        .route("/api/muse-bridge/config", post(api_muse_bridge_config))
        .route("/api/muse-bridge/enable", post(api_muse_bridge_enable))
        .route("/api/muse-bridge/disable", post(api_muse_bridge_disable))
        .route("/api/muse-bridge/auto-pair", post(api_muse_bridge_auto_pair))
        .route("/api/muse-bridge/events", get(api_muse_bridge_events))
        .route("/api/plugins", get(api_plugins_list))
        .route("/api/plugins/sync", post(api_plugins_sync))
        .route("/api/plugins/{id}/enable", post(api_plugin_enable))
        .route("/api/plugins/{id}/disable", post(api_plugin_disable))
        .route("/api/connect/snippets", get(api_connect_snippets))
        .route("/api/security/mcp-token", post(api_security_mcp_token))
        .route("/api/security/status", get(api_security_status))
        .route(
            "/api/security/fail2ban/unban",
            post(api_security_fail2ban_unban),
        )
        .with_state(state)
}

async fn serve_index() -> Response {
    match WebAssets::get("index.html") {
        Some(f) => with_security_headers(
            (
                [
                    (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                    (header::CACHE_CONTROL, "no-cache, must-revalidate"),
                ],
                f.data.into_owned(),
            )
                .into_response(),
        ),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn serve_static(Path(path): Path<String>) -> Response {
    let clean = path.trim_start_matches('/');
    match WebAssets::get(clean) {
        Some(f) => {
            let mime = mime_guess::from_path(clean).first_or_octet_stream();
            with_security_headers(
                (
                    [
                        (header::CONTENT_TYPE, mime.as_ref().to_owned()),
                        (header::CACHE_CONTROL, "no-cache, must-revalidate".to_owned()),
                    ],
                    f.data.into_owned(),
                )
                    .into_response(),
            )
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

pub(super) async fn admin_health() -> Json<Value> {
    Json(json!({"status": "ok", "version": VERSION, "host": "127.0.0.1"}))
}

