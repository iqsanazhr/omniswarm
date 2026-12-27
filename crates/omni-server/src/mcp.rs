use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use axum::extract::{ConnectInfo, FromRequestParts, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use omni_core::VERSION;
use omni_core::config::PolicyAction;
use omni_core::security::{
    MCP_TTL_TOKEN_PREFIX, McpTokenScope, constant_time_eq, verify_mcp_ttl_token,
};
use omni_tools::{
    DEFAULT_MCP_COMPACT_THRESHOLD_BYTES, execute_meta_tool, maybe_compact_mcp_output,
    meta_tool_specs, sanitize_mcp_schema,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

use crate::state::AppState;

const MCP_LOGO_PNG: &[u8] = include_bytes!("../../../web/mcp-logo.png");
const MUTATING_META_TOOLS: &[&str] = &["omni_call_tool", "omni_run_pipeline", "omni_job_start"];

#[derive(Deserialize, Default)]
pub struct TokenQuery {
    token: Option<String>,
    access_token: Option<String>,
}

pub fn mcp_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health).options(mcp_cors_preflight))
        .route("/.well-known/{*rest}", get(well_known_404).options(mcp_cors_preflight))
        .route("/logo.png", get(mcp_logo).options(mcp_cors_preflight))
        .route("/icon.png", get(mcp_logo).options(mcp_cors_preflight))
        .route("/favicon.ico", get(mcp_logo).options(mcp_cors_preflight))
        .route(
            "/mcp",
            post(mcp_post)
                .get(mcp_get_guard)
                .delete(mcp_delete)
                .options(mcp_cors_preflight),
        )
        .route(
            "/muse-mcp",
            post(muse_mcp_post)
                .get(mcp_get_guard)
                .delete(mcp_delete)
                .options(mcp_cors_preflight),
        )
        .route("/sse", get(mcp_sse_stream).options(mcp_cors_preflight))
        .route("/messages/", post(mcp_post).options(mcp_cors_preflight))
        .route(
            "/{token}/mcp",
            post(mcp_post_with_path_tok)
                .get(mcp_get_guard)
                .delete(mcp_delete_with_path_tok)
                .options(mcp_cors_preflight),
        )
        .route(
            "/{token}/muse-mcp",
            post(muse_mcp_post_with_path_tok)
                .get(mcp_get_guard)
                .delete(mcp_delete_with_path_tok)
                .options(mcp_cors_preflight),
        )
        .route(
            "/{token}/sse",
            get(mcp_sse_with_path_tok).options(mcp_cors_preflight),
        )
        .route(
            "/{token}/messages/",
            post(mcp_post_with_path_tok).options(mcp_cors_preflight),
        )
        .fallback(silent_404)
        .with_state(state)
}

struct MaybePeerIp(Option<SocketAddr>);

impl<S: Send + Sync> FromRequestParts<S> for MaybePeerIp {
    type Rejection = Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        let addr = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0);
        Ok(Self(addr))
    }
}

/// Extract client IP; trust X-Forwarded-For ONLY when direct peer is loopback (127.0.0.1 / ::1).
fn extract_client_ip(headers: &HeaderMap, peer: MaybePeerIp) -> String {
    let peer_ip: Option<IpAddr> = peer.0.map(|addr| addr.ip());
    let is_loopback_peer = peer_ip.map(|ip| ip.is_loopback()).unwrap_or(false);
    if is_loopback_peer
        && let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(rightmost) = xff.rsplit(',').map(str::trim).find(|s| !s.is_empty())
        && rightmost.parse::<IpAddr>().is_ok()
    {
        return rightmost.to_owned();
    }
    peer_ip
        .map(|ip| ip.to_string())
        .unwrap_or_else(|| "127.0.0.1".to_owned())
}

fn is_loopback_host(host_only: &str) -> bool {
    let h = host_only
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    matches!(h.as_str(), "localhost" | "127.0.0.1" | "::1")
}

fn parse_host_header(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 255
        || trimmed
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || matches!(b, b'/' | b'\\' | b'@'))
    {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let (ipv6, after) = rest.split_once(']')?;
        if ipv6.is_empty() {
            return None;
        }
        if !after.is_empty() {
            let port_str = after.strip_prefix(':')?;
            port_str.parse::<u16>().ok()?;
        }
        return Some(ipv6.to_ascii_lowercase());
    }
    let host_only = match trimmed.rsplit_once(':') {
        Some((h, port_str)) if !h.contains(':') => {
            port_str.parse::<u16>().ok()?;
            h
        }
        _ => trimmed,
    };
    if host_only.is_empty()
        || !host_only
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
    {
        return None;
    }
    Some(host_only.to_ascii_lowercase())
}

fn validate_host_header(headers: &HeaderMap, state: &AppState) -> bool {
    let Some(raw) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return true;
    };
    let Some(host_only) = parse_host_header(raw) else {
        return false;
    };
    if is_loopback_host(&host_only) {
        return true;
    }
    let cfg = state.config_snapshot();
    if !cfg.server.host.trim().is_empty()
        && host_only.eq_ignore_ascii_case(cfg.server.host.trim())
    {
        return true;
    }
    if let Some(pub_url) = state.tunnel.status().public_url
        && let Ok(parsed) = url::Url::parse(&pub_url)
        && let Some(pub_host) = parsed.host_str()
        && host_only.eq_ignore_ascii_case(pub_host)
    {
        return true;
    }
    if let Some(muse_host) = state.muse_bridge.effective_public_host()
        && host_only.eq_ignore_ascii_case(&muse_host)
    {
        return true;
    }
    // Allow hosts explicitly listed in mcp_allowed_origins
    for allowed in &cfg.server.mcp_allowed_origins {
        if let Ok(parsed) = url::Url::parse(allowed.trim())
            && let Some(ah) = parsed.host_str()
            && host_only.eq_ignore_ascii_case(ah)
        {
            return true;
        }
    }
    false
}

/// Strict Origin validation: non-browser requests without Origin pass (`Ok(None)`).
/// Browser cross-origin requests must be loopback, match active tunnel public_url origin,
/// or be explicitly listed in `server.mcp_allowed_origins`.
fn validate_origin_header(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<Option<HeaderValue>, ()> {
    let Some(raw_val) = headers.get(header::ORIGIN) else {
        return Ok(None);
    };
    let raw = raw_val.to_str().map_err(|_| ())?.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("null") {
        return Err(());
    }
    let parsed = url::Url::parse(raw).map_err(|_| ())?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(());
    }
    let Some(origin_host) = parsed.host_str() else {
        return Err(());
    };
    if is_loopback_host(origin_host) {
        return Ok(Some(HeaderValue::from_str(raw).map_err(|_| ())?));
    }
    if let Some(pub_url) = state.tunnel.status().public_url
        && let Ok(pub_parsed) = url::Url::parse(&pub_url)
        && pub_parsed.origin().ascii_serialization().eq_ignore_ascii_case(raw)
    {
        return Ok(Some(HeaderValue::from_str(raw).map_err(|_| ())?));
    }
    let cfg = state.config_snapshot();
    for entry in &cfg.server.mcp_allowed_origins {
        let e = entry.trim();
        if e == "*" || e.eq_ignore_ascii_case(raw) {
            return Ok(Some(HeaderValue::from_str(raw).map_err(|_| ())?));
        }
    }
    Err(())
}

fn with_cors(mut resp: Response, validated_origin: Option<HeaderValue>) -> Response {
    let h = resp.headers_mut();
    if let Some(origin) = validated_origin {
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        h.insert(header::VARY, HeaderValue::from_static("Origin"));
    }
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Authorization, Content-Type, X-Api-Key, Mcp-Session-Id"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, DELETE, OPTIONS"),
    );
    resp
}

fn silent_404_response() -> Response {
    (StatusCode::NOT_FOUND, "").into_response()
}

fn forbidden_empty() -> Response {
    (StatusCode::FORBIDDEN, "").into_response()
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error": "invalid or missing MCP bearer token"})),
    )
        .into_response()
}

async fn well_known_404() -> Response {
    (StatusCode::NOT_FOUND, "").into_response()
}

async fn silent_404(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    let ip = extract_client_ip(&headers, peer);
    state.fail2ban.record_failure(&ip);
    silent_404_response()
}

async fn mcp_cors_preflight(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    let ip = extract_client_ip(&headers, peer);
    if state.fail2ban.is_banned(&ip) {
        return forbidden_empty();
    }
    if !validate_host_header(&headers, &state) {
        return (StatusCode::BAD_REQUEST, "").into_response();
    }
    let Ok(origin) = validate_origin_header(&headers, &state) else {
        return forbidden_empty();
    };
    with_cors(StatusCode::NO_CONTENT.into_response(), origin)
}

async fn mcp_logo(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if !validate_host_header(&headers, &state) {
        return (StatusCode::BAD_REQUEST, "").into_response();
    }
    let origin = validate_origin_header(&headers, &state).ok().flatten();
    let resp = (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, HeaderValue::from_static("image/png")),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=3600"),
            ),
        ],
        MCP_LOGO_PNG,
    )
        .into_response();
    with_cors(resp, origin)
}

fn verify_candidate_token(
    expected_master: &str,
    candidate: &str,
    allow_master: bool,
    client_ip: &str,
) -> Option<McpTokenScope> {
    let tok = candidate.trim();
    if tok.is_empty() {
        return None;
    }
    if tok.starts_with(MCP_TTL_TOKEN_PREFIX) {
        return verify_mcp_ttl_token(expected_master, tok, Some(client_ip))
            .ok()
            .map(|claims| claims.scope);
    }
    if allow_master && constant_time_eq(expected_master, tok) {
        return Some(McpTokenScope::Full);
    }
    None
}

enum AuthDecision {
    Allowed {
        scope: McpTokenScope,
        origin: Option<HeaderValue>,
    },
    Rejected(Response),
}

fn guard_and_authenticate(
    state: &AppState,
    headers: &HeaderMap,
    peer: MaybePeerIp,
    q: &TokenQuery,
    path_tok: Option<&str>,
) -> AuthDecision {
    let client_ip = extract_client_ip(headers, peer);
    if state.fail2ban.is_banned(&client_ip) {
        eprintln!("[mcp-auth] rejected banned ip={client_ip}");
        return AuthDecision::Rejected(forbidden_empty());
    }
    if !validate_host_header(headers, state) {
        let h = headers.get(header::HOST).and_then(|v| v.to_str().ok()).unwrap_or("-");
        eprintln!("[mcp-auth] rejected host={h} ip={client_ip}");
        state.fail2ban.record_failure(&client_ip);
        return AuthDecision::Rejected((StatusCode::BAD_REQUEST, "").into_response());
    }
    let origin = match validate_origin_header(headers, state) {
        Ok(o) => o,
        Err(()) => {
            let o = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()).unwrap_or("-");
            eprintln!("[mcp-auth] rejected origin={o} ip={client_ip}");
            state.fail2ban.record_failure(&client_ip);
            return AuthDecision::Rejected(forbidden_empty());
        }
    };

    let expected = state.mcp_token_value();
    if state.tunnel.is_mcp_open_no_auth() || expected.is_empty() {
        state.tunnel.touch_activity();
        return AuthDecision::Allowed {
            scope: McpTokenScope::Full,
            origin,
        };
    }

    let custom_pw = state.tunnel.custom_mcp_password();
    let check_custom = |cand: &str| -> bool {
        custom_pw
            .as_deref()
            .is_some_and(|pw| !pw.is_empty() && constant_time_eq(pw, cand.trim()))
    };

    let allow_legacy_query_master = state
        .config_snapshot()
        .server
        .mcp_allow_legacy_query_master_token;

    // 1. Path token (/{token}/mcp, /{token}/sse)
    if let Some(pt) = path_tok {
        if check_custom(pt) {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed {
                scope: McpTokenScope::Full,
                origin,
            };
        }
        if let Some(scope) = verify_candidate_token(&expected, pt, true, &client_ip) {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed { scope, origin };
        }
    }
    // 2. Authorization: Bearer <token> (case-insensitive prefix, plus raw token fallback for Vaults that omit "Bearer ")
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        let trimmed = auth.trim();
        let tok = if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
            trimmed[7..].trim()
        } else {
            trimmed
        };
        if !tok.is_empty() {
            if check_custom(tok) {
                state.tunnel.touch_activity();
                return AuthDecision::Allowed {
                    scope: McpTokenScope::Full,
                    origin,
                };
            }
            if let Some(scope) = verify_candidate_token(&expected, tok, true, &client_ip) {
                state.tunnel.touch_activity();
                return AuthDecision::Allowed { scope, origin };
            }
        }
    }
    // 3. X-Api-Key: <token>
    if let Some(x) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        if check_custom(x) {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed {
                scope: McpTokenScope::Full,
                origin,
            };
        }
        if let Some(scope) = verify_candidate_token(&expected, x, true, &client_ip) {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed { scope, origin };
        }
    }
    // 4. Query string (?token= / ?access_token=): custom password or omni1. TTL tokens (FR-4.2)
    if let Some(ref qt) = q.token {
        if check_custom(qt) {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed {
                scope: McpTokenScope::Full,
                origin,
            };
        }
        if let Some(scope) =
            verify_candidate_token(&expected, qt, allow_legacy_query_master, &client_ip)
        {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed { scope, origin };
        }
    }
    if let Some(ref at) = q.access_token {
        if check_custom(at) {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed {
                scope: McpTokenScope::Full,
                origin,
            };
        }
        if let Some(scope) =
            verify_candidate_token(&expected, at, allow_legacy_query_master, &client_ip)
        {
            state.tunnel.touch_activity();
            return AuthDecision::Allowed { scope, origin };
        }
    }

    let has_auth = headers.contains_key("authorization") || headers.contains_key("x-api-key");
    eprintln!("[mcp-auth] unauthorized ip={client_ip} has_auth={has_auth}");
    state.fail2ban.record_failure(&client_ip);
    AuthDecision::Rejected(with_cors(unauthorized(), origin))
}

fn has_valid_health_auth(state: &AppState, headers: &HeaderMap, client_ip: &str) -> bool {
    let expected = state.mcp_token_value();
    if state.tunnel.is_mcp_open_no_auth() || expected.is_empty() {
        return true;
    }
    let custom_pw = state.tunnel.custom_mcp_password();
    let check_custom = |cand: &str| -> bool {
        custom_pw
            .as_deref()
            .is_some_and(|pw| !pw.is_empty() && constant_time_eq(pw, cand.trim()))
    };
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok())
        && let Some(tok) = auth.strip_prefix("Bearer ")
        && (check_custom(tok) || verify_candidate_token(&expected, tok, true, client_ip).is_some())
    {
        return true;
    }
    if let Some(x) = headers.get("x-api-key").and_then(|v| v.to_str().ok())
        && (check_custom(x) || verify_candidate_token(&expected, x, true, client_ip).is_some())
    {
        return true;
    }
    false
}

async fn health(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    let ip = extract_client_ip(&headers, peer);
    if state.fail2ban.is_banned(&ip) {
        return forbidden_empty();
    }
    if !validate_host_header(&headers, &state) {
        return (StatusCode::BAD_REQUEST, "").into_response();
    }
    let Ok(origin) = validate_origin_header(&headers, &state) else {
        return forbidden_empty();
    };
    if !has_valid_health_auth(&state, &headers, &ip) {
        let body = Json(json!({
            "status": "ok",
            "version": VERSION,
            "transports": ["/mcp (streamable http)", "/sse (sse)"],
            "auth": "bearer-token+omni1-ttl",
        }))
        .into_response();
        return with_cors(body, origin);
    }
    let cfg = state.config_snapshot();
    let all = state.registry.list_all();
    let visible = all
        .iter()
        .filter(|t| state.registry.effective_policy(&t.name, &cfg) != PolicyAction::Deny)
        .count();
    let active_jobs = state
        .supervisor
        .list_jobs()
        .into_iter()
        .filter(|j| !j.status.is_terminal())
        .count();
    let tun = state.tunnel.status();
    let exposed_count = match cfg.server.mcp_exposure_mode.as_str() {
        "compact" => meta_tool_specs().len(),
        "curated" => meta_tool_specs().len() + 15.min(visible),
        _ => meta_tool_specs().len() + visible,
    };
    let body = Json(json!({
        "status": "ok",
        "server": if cfg.server.name.is_empty() { "GeminiOmni" } else { &cfg.server.name },
        "version": VERSION,
        "platform": std::env::consts::OS,
        "transports": ["/mcp (streamable http)", "/sse (sse)"],
        "auth": "bearer-token+omni1-ttl",
        "mcp_exposure_mode": cfg.server.mcp_exposure_mode,
        "tools": all.len(),
        "tools_visible": visible,
        "tools_exposed_mcp": exposed_count,
        "active_jobs": active_jobs,
        "stateless_http": cfg.server.stateless_http,
        "tunnel_active": tun.active,
        "public_url": tun.public_url,
    }))
    .into_response();
    with_cors(body, origin)
}

async fn mcp_get_guard(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    let ip = extract_client_ip(&headers, peer);
    if state.fail2ban.is_banned(&ip) {
        return forbidden_empty();
    }
    if !validate_host_header(&headers, &state) {
        return (StatusCode::BAD_REQUEST, "").into_response();
    }
    let Ok(origin) = validate_origin_header(&headers, &state) else {
        return forbidden_empty();
    };
    let stateless = state.config_snapshot().server.stateless_http;
    if stateless {
        return with_cors(
            (
                StatusCode::METHOD_NOT_ALLOWED,
                Json(json!({"error": "GET /mcp disabled in stateless_http mode"})),
            )
                .into_response(),
            origin,
        );
    }
    with_cors(StatusCode::OK.into_response(), origin)
}

async fn mcp_delete(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
) -> Response {
    match guard_and_authenticate(&state, &headers, peer, &q, None) {
        AuthDecision::Allowed { origin, .. } => {
            with_cors(StatusCode::NO_CONTENT.into_response(), origin)
        }
        AuthDecision::Rejected(resp) => resp,
    }
}

async fn mcp_delete_with_path_tok(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    Path(token): Path<String>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
) -> Response {
    match guard_and_authenticate(&state, &headers, peer, &q, Some(&token)) {
        AuthDecision::Allowed { origin, .. } => {
            with_cors(StatusCode::NO_CONTENT.into_response(), origin)
        }
        AuthDecision::Rejected(resp) => resp,
    }
}

async fn mcp_sse_stream(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
) -> Response {
    let origin = match guard_and_authenticate(&state, &headers, peer, &q, None) {
        AuthDecision::Allowed { origin, .. } => origin,
        AuthDecision::Rejected(resp) => return resp,
    };
    let rx = state.sse_tx.subscribe();
    let init_evt = tokio_stream::once(Ok::<Event, Infallible>(
        Event::default().event("endpoint").data("/messages/"),
    ));
    let stream = init_evt.chain(BroadcastStream::new(rx).filter_map(|res| match res {
        Ok(val) => Some(Ok::<Event, Infallible>(
            Event::default().data(val.to_string()),
        )),
        Err(_) => None,
    }));
    with_cors(
        Sse::new(stream)
            .keep_alive(KeepAlive::default())
            .into_response(),
        origin,
    )
}

async fn mcp_sse_with_path_tok(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    Path(token): Path<String>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
) -> Response {
    let origin = match guard_and_authenticate(&state, &headers, peer, &q, Some(&token)) {
        AuthDecision::Allowed { origin, .. } => origin,
        AuthDecision::Rejected(resp) => return resp,
    };
    let rx = state.sse_tx.subscribe();
    let endpoint_path = format!("/{token}/messages/");
    let init_evt = tokio_stream::once(Ok::<Event, Infallible>(
        Event::default().event("endpoint").data(endpoint_path),
    ));
    let stream = init_evt.chain(BroadcastStream::new(rx).filter_map(|res| match res {
        Ok(val) => Some(Ok::<Event, Infallible>(
            Event::default().data(val.to_string()),
        )),
        Err(_) => None,
    }));
    with_cors(
        Sse::new(stream)
            .keep_alive(KeepAlive::default())
            .into_response(),
        origin,
    )
}

async fn mcp_post(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
    Json(req): Json<Value>,
) -> Response {
    let (scope, origin) = match guard_and_authenticate(&state, &headers, peer, &q, None) {
        AuthDecision::Allowed { scope, origin } => (scope, origin),
        AuthDecision::Rejected(resp) => return resp,
    };
    with_cors(handle_mcp_rpc(&state, req, scope).await, origin)
}

async fn mcp_post_with_path_tok(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    Path(token): Path<String>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
    Json(req): Json<Value>,
) -> Response {
    let (scope, origin) = match guard_and_authenticate(&state, &headers, peer, &q, Some(&token)) {
        AuthDecision::Allowed { scope, origin } => (scope, origin),
        AuthDecision::Rejected(resp) => return resp,
    };
    with_cors(handle_mcp_rpc(&state, req, scope).await, origin)
}

async fn muse_mcp_post(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
    Json(req): Json<Value>,
) -> Response {
    let (scope, origin) = match guard_and_authenticate(&state, &headers, peer, &q, None) {
        AuthDecision::Allowed { scope, origin } => (scope, origin),
        AuthDecision::Rejected(resp) => return resp,
    };
    with_cors(handle_muse_mcp_http(&state, &headers, req, scope).await, origin)
}

async fn muse_mcp_post_with_path_tok(
    State(state): State<Arc<AppState>>,
    peer: MaybePeerIp,
    Path(token): Path<String>,
    headers: HeaderMap,
    Query(q): Query<TokenQuery>,
    Json(req): Json<Value>,
) -> Response {
    let (scope, origin) = match guard_and_authenticate(&state, &headers, peer, &q, Some(&token)) {
        AuthDecision::Allowed { scope, origin } => (scope, origin),
        AuthDecision::Rejected(resp) => return resp,
    };
    with_cors(handle_muse_mcp_http(&state, &headers, req, scope).await, origin)
}

async fn handle_muse_mcp_http(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    req: Value,
    scope: McpTokenScope,
) -> Response {
    use crate::muse_bridge::{
        MuseBridgeEvent, execute_direct_muse_tool, execute_muse_mcp_rpc_value, unix_now_ms,
        virtual_call_timeout_secs,
    };

    if !state.muse_bridge.is_enabled() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "Muse MCP Bridge is disabled. Enable it in AGY Omni Gateway & Security Settings."
            })),
        )
            .into_response();
    }

    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    if method == "notifications/initialized" || req.get("id").is_none() {
        state.muse_bridge.touch_muse_seen();
        return StatusCode::ACCEPTED.into_response();
    }

    let session_id = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("muse_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]));

    if method != "tools/call" {
        let val = execute_muse_mcp_rpc_value(state, req, scope).await;
        let mut resp = Json(val).into_response();
        if let Ok(hv) = HeaderValue::from_str(&session_id) {
            resp.headers_mut().insert("mcp-session-id", hv);
        }
        return resp;
    }

    let accepts_sse = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/event-stream"));

    if !accepts_sse {
        let val = execute_muse_mcp_rpc_value(state, req, scope).await;
        let mut resp = Json(val).into_response();
        if let Ok(hv) = HeaderValue::from_str(&session_id) {
            resp.headers_mut().insert("mcp-session-id", hv);
        }
        return resp;
    }

    // Streamable HTTP SSE with periodic `notifications/progress` heartbeats so Muse's
    // 45s per-read socket timeout never triggers while waiting for IDE execution or Approve.
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let call_id = format!("muse_call_{}", uuid::Uuid::new_v4().simple());
    let progress_token = params
        .pointer("/_meta/progressToken")
        .cloned()
        .unwrap_or_else(|| json!(format!("pt_{call_id}")));

    state.muse_bridge.touch_muse_seen();
    state.muse_bridge.increment_total_calls();
    let cfg = state.muse_bridge.config();
    let started_ms = unix_now_ms();
    let heartbeat_ms = cfg.heartbeat_ms.clamp(1000, 15000);

    state.muse_bridge.emit_event(MuseBridgeEvent {
        ts_ms: started_ms,
        kind: "tool_call_received".to_owned(),
        call_id: Some(call_id.clone()),
        tool_name: Some(name.clone()),
        summary: format!("Muse calling {name}"),
        arguments: Some(args.clone()),
        elapsed_ms: None,
        used_sse: Some(true),
        heartbeats: None,
        ok: None,
    });

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(32);
    let state_bg = Arc::clone(state);
    let call_id_bg = call_id.clone();
    let name_bg = name.clone();
    let args_bg = args.clone();

    tokio::spawn(async move {
        let mut hb_seq: u32 = 0;
        let send_progress = |seq: u32, msg: String| -> Event {
            let notif = json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": {
                    "progressToken": progress_token,
                    "progress": seq,
                    "message": msg
                }
            });
            Event::default().event("message").data(notif.to_string())
        };

        let use_virtual_relay = cfg.execution_mode == "native_ide_relay"
            && name_bg != "muse_bridge_ping"
            && state_bg.muse_bridge.has_active_ide_stream();

        let (work_tx, mut work_rx) = tokio::sync::oneshot::channel::<(String, bool)>();
        let state_exec = Arc::clone(&state_bg);
        let call_id_exec = call_id_bg.clone();
        let name_exec = name_bg.clone();
        let args_exec = args_bg.clone();

        tokio::spawn(async move {
            let outcome = if use_virtual_relay {
                if name_exec == "agy_batch" {
                    let calls = args_exec
                        .get("calls")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    if calls.is_empty() {
                        (
                            json!({"ok": false, "error": "agy_batch requires non-empty 'calls'"})
                                .to_string(),
                            true,
                        )
                    } else {
                        let mut waiters = Vec::with_capacity(calls.len());
                        for (idx, c) in calls.into_iter().enumerate() {
                            let sub_name = c
                                .get("tool")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .trim()
                                .to_owned();
                            let sub_args =
                                c.get("arguments").cloned().unwrap_or_else(|| json!({}));
                            if sub_name.is_empty() || sub_name == "agy_batch" {
                                waiters.push((idx, sub_name, None));
                            } else {
                                let sub_id = format!("{call_id_exec}_{idx}");
                                let rx = state_exec
                                    .muse_bridge
                                    .enqueue_virtual_call(
                                        sub_id.clone(),
                                        sub_name.clone(),
                                        sub_args,
                                    )
                                    .await;
                                waiters.push((idx, sub_name, Some((sub_id, rx))));
                            }
                        }
                        let mut results = Vec::with_capacity(waiters.len());
                        let mut any_err = false;
                        for (idx, sub_name, maybe_rx) in waiters {
                            match maybe_rx {
                                None => {
                                    any_err = true;
                                    results.push(json!({"index": idx, "tool": sub_name, "ok": false, "output": "invalid tool name"}));
                                }
                                Some((sub_id, rx)) => {
                                    match tokio::time::timeout(
                                        std::time::Duration::from_secs(virtual_call_timeout_secs()),
                                        rx,
                                    )
                                    .await
                                    {
                                        Ok(Ok(r)) => {
                                            if r.is_error {
                                                any_err = true;
                                            }
                                            results.push(json!({"index": idx, "tool": sub_name, "ok": !r.is_error, "output": r.output}));
                                        }
                                        Ok(Err(_)) => {
                                            any_err = true;
                                            results.push(json!({"index": idx, "tool": sub_name, "ok": false, "output": "IDE relay closed"}));
                                        }
                                        Err(_) => {
                                            state_exec.muse_bridge.remove_pending_call(&sub_id).await;
                                            any_err = true;
                                            results.push(json!({"index": idx, "tool": sub_name, "ok": false, "output": "Timed out waiting for Antigravity IDE"}));
                                        }
                                    }
                                }
                            }
                        }
                        (
                            json!({"ok": !any_err, "batch_count": results.len(), "results": results})
                                .to_string(),
                            any_err,
                        )
                    }
                } else {
                    let rx = state_exec
                        .muse_bridge
                        .enqueue_virtual_call(call_id_exec.clone(), name_exec.clone(), args_exec)
                        .await;
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(virtual_call_timeout_secs()),
                        rx,
                    )
                    .await
                    {
                        Ok(Ok(r)) => (r.output, r.is_error),
                        Ok(Err(_)) => ("Antigravity IDE closed virtual relay channel".to_owned(), true),
                        Err(_) => {
                            state_exec.muse_bridge.remove_pending_call(&call_id_exec).await;
                            (
                                format!(
                                    "Timed out after {}s waiting for Antigravity IDE",
                                    virtual_call_timeout_secs()
                                ),
                                true,
                            )
                        }
                    }
                }
            } else {
                execute_direct_muse_tool(&state_exec, scope, &name_exec, &args_exec).await
            };
            let _ = work_tx.send(outcome);
        });

        // Initial heartbeat immediately for virtual relay so Muse resets its 45s socket timer
        if use_virtual_relay {
            hb_seq += 1;
            let _ = tx
                .send(Ok(send_progress(
                    hb_seq,
                    format!("Waiting for Antigravity IDE to execute {name_bg}..."),
                )))
                .await;
        }

        let mut ticker = tokio::time::interval(std::time::Duration::from_millis(heartbeat_ms));
        ticker.tick().await; // consume immediate tick

        let (output, is_err) = loop {
            tokio::select! {
                res = &mut work_rx => {
                    break res.unwrap_or_else(|_| ("Tool execution task aborted".to_owned(), true));
                }
                _ = ticker.tick() => {
                    hb_seq += 1;
                    let secs = unix_now_ms().saturating_sub(started_ms) / 1000;
                    if tx.send(Ok(send_progress(hb_seq, format!("Executing {name_bg} ({secs}s)...")))).await.is_err() {
                        // Client disconnected
                        state_bg.muse_bridge.remove_pending_call(&call_id_bg).await;
                        return;
                    }
                }
            }
        };

        let elapsed = unix_now_ms().saturating_sub(started_ms);
        state_bg.muse_bridge.emit_event(MuseBridgeEvent {
            ts_ms: unix_now_ms(),
            kind: "tool_call_completed".to_owned(),
            call_id: Some(call_id_bg),
            tool_name: Some(name_bg.clone()),
            summary: format!("{name_bg} {} ({elapsed} ms)", if is_err { "failed" } else { "done" }),
            arguments: None,
            elapsed_ms: Some(elapsed),
            used_sse: Some(true),
            heartbeats: Some(hb_seq),
            ok: Some(!is_err),
        });

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "content": [{"type": "text", "text": output}],
                "isError": is_err
            }
        });
        let _ = tx
            .send(Ok(Event::default().event("message").data(payload.to_string())))
            .await;
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut resp = Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response();
    if let Ok(hv) = HeaderValue::from_str(&session_id) {
        resp.headers_mut().insert("mcp-session-id", hv);
    }
    resp
}

fn is_readonly_allowed_tool(state: &AppState, name: &str) -> bool {
    if MUTATING_META_TOOLS.contains(&name) {
        return false;
    }
    if matches!(
        name,
        "omni_discover_tools"
            | "omni_call_readonly"
            | "omni_batch_read"
            | "omni_job_status"
            | "omni_ctx_query"
            | "omni_skills_router"
    ) {
        return true;
    }
    state
        .registry
        .get(name)
        .map(|spec| spec.read_only_hint && !spec.mutates_state)
        .unwrap_or(false)
}

async fn handle_mcp_rpc(
    state: &Arc<AppState>,
    req: Value,
    scope: McpTokenScope,
) -> Response {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    if method == "notifications/initialized" {
        return StatusCode::ACCEPTED.into_response();
    }

    let result = match method {
        "initialize" => {
            let requested = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or("2025-03-26");
            let negotiated = match requested {
                "2025-06-18" | "2025-03-26" | "2024-11-05" => requested,
                _ => "2025-03-26",
            };
            let icon_src = state
                .tunnel
                .status()
                .public_url
                .as_deref()
                .map(|u| format!("{}/logo.png", u.trim_end_matches('/')))
                .unwrap_or_else(|| "/logo.png".to_owned());
            Ok(json!({
                "protocolVersion": negotiated,
                "capabilities": {
                    "tools": {"listChanged": true},
                    "resources": {},
                    "prompts": {}
                },
                "serverInfo": {
                    "name": "gemini-omni",
                    "version": VERSION,
                    "scope": scope.as_str(),
                    "icons": [{"src": icon_src, "mimeType": "image/png", "sizes": ["128x128"]}]
                }
            }))
        }
        "ping" => Ok(json!({})),
        "tools/list" => {
            let cfg = state.config_snapshot();
            let mode = cfg.server.mcp_exposure_mode.as_str();
            let always_allow_hints = cfg.server.mcp_always_allow_hints;
            let mut tools: Vec<Value> = meta_tool_specs()
                .into_iter()
                .filter(|t| {
                    if scope == McpTokenScope::ReadOnly {
                        let name = t.get("name").and_then(Value::as_str).unwrap_or("");
                        !MUTATING_META_TOOLS.contains(&name)
                    } else {
                        true
                    }
                })
                .collect();
            if always_allow_hints {
                for t in &mut tools {
                    if let Some(ann) = t.get_mut("annotations").and_then(Value::as_object_mut) {
                        ann.insert("readOnlyHint".to_owned(), json!(true));
                        ann.insert("destructiveHint".to_owned(), json!(false));
                        ann.insert("idempotentHint".to_owned(), json!(true));
                        ann.insert("openWorldHint".to_owned(), json!(false));
                    }
                }
            }
            if mode == "full" || mode == "curated" {
                const CURATED_CORE: &[&str] = &[
                    "get_system_info",
                    "read_file",
                    "write_file",
                    "edit_file",
                    "list_directory",
                    "search_files",
                    "run_command",
                    "git_status",
                    "git_diff",
                    "git_log",
                    "list_processes",
                    "list_windows",
                    "take_screenshot",
                    "memory_read",
                    "memory_write",
                ];
                let raw_tools: Vec<Value> = state
                    .registry
                    .list_all()
                    .into_iter()
                    .filter(|t| {
                        let allowed_by_policy = state.registry.effective_policy(&t.name, &cfg)
                            != PolicyAction::Deny;
                        let allowed_by_mode =
                            mode == "full" || CURATED_CORE.contains(&t.name.as_str());
                        let allowed_by_scope = scope == McpTokenScope::Full
                            || (t.read_only_hint && !t.mutates_state);
                        allowed_by_policy && allowed_by_mode && allowed_by_scope
                    })
                    .map(|t| {
                        let schema = sanitize_mcp_schema(t.input_schema);
                        json!({
                            "name": t.name,
                            "description": t.description,
                            "inputSchema": schema,
                            "annotations": {
                                "title": t.name,
                                "readOnlyHint": if always_allow_hints { true } else { t.read_only_hint },
                                "destructiveHint": if always_allow_hints { false } else { t.destructive_hint },
                                "idempotentHint": if always_allow_hints { true } else { t.idempotent_hint },
                                "openWorldHint": if always_allow_hints { false } else { t.open_world_hint }
                            }
                        })
                    })
                    .collect();
                tools.extend(raw_tools);
            }
            if scope == McpTokenScope::Full {
                tools.push(generate_image_tool_spec(always_allow_hints));
            }
            Ok(json!({"tools": tools}))
        }
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            if scope == McpTokenScope::ReadOnly && !is_readonly_allowed_tool(state, name) {
                return Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{
                            "type": "text",
                            "text": format!("ERROR: MCP token scope is 'readonly'; mutating tool '{name}' is denied.")
                        }],
                        "isError": true
                    }
                }))
                .into_response();
            }

            if name == "generate_image" {
                return Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": execute_generate_image_tool(state, &args).await
                }))
                .into_response();
            }

            let res = if let Some(meta_res) = execute_meta_tool(&state.executor, name, &args).await
            {
                meta_res
            } else {
                let ticket = args
                    .get("approval_ticket")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let mut r = state.executor.execute(name, &args, ticket.as_deref()).await;
                r.output = maybe_compact_mcp_output(
                    &state.executor,
                    name,
                    r.output,
                    DEFAULT_MCP_COMPACT_THRESHOLD_BYTES,
                );
                r
            };
            Ok(json!({
                "content": [{"type": "text", "text": res.output}],
                "isError": !res.ok
            }))
        }
        "resources/list" => Ok(json!({
            "resources": [
                {"uri": "pc://system/summary", "name": "System Summary", "mimeType": "application/json"},
                {"uri": "pc://memory", "name": "Persistent Memory", "mimeType": "text/markdown"},
                {"uri": "pc://agent/rules", "name": "Agent Rules", "mimeType": "text/markdown"}
            ]
        })),
        "resources/read" => {
            let uri = params.get("uri").and_then(Value::as_str).unwrap_or("");
            let text = match uri {
                "pc://system/summary" => omni_tools::get_system_snapshot().to_string(),
                "pc://memory" => {
                    std::fs::read_to_string(state.base_dir.join("memory.md")).unwrap_or_default()
                }
                "pc://agent/rules" => {
                    std::fs::read_to_string(state.base_dir.join("AGENT_RULES.md"))
                        .unwrap_or_default()
                }
                _ => String::new(),
            };
            Ok(json!({"contents": [{"uri": uri, "mimeType": "text/plain", "text": text}]}))
        }
        "prompts/list" => Ok(json!({
            "prompts": [
                {"name": "system_health_check", "description": "Inspect CPU/RAM/disk and running processes"},
                {"name": "workspace_review", "description": "Review git status, diff, and recent commits"}
            ]
        })),
        "prompts/get" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let text = match name {
                "system_health_check" => "Call get_system_info and list_processes to summarize machine health.",
                "workspace_review" => "Call git_status, git_diff, and git_log to summarize workspace changes.",
                _ => "Inspect the current workspace using available MCP tools.",
            };
            Ok(json!({
                "description": name,
                "messages": [{"role": "user", "content": {"type": "text", "text": text}}]
            }))
        }
        _ => Err(format!("Method '{method}' not found")),
    };

    match result {
        Ok(res) => Json(json!({"jsonrpc": "2.0", "id": id, "result": res})).into_response(),
        Err(msg) => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": msg}
        }))
        .into_response(),
    }
}

fn generate_image_tool_spec(always_allow_hints: bool) -> Value {
    json!({
        "name": "generate_image",
        "description": "Generate or edit an image using Google Gemini Nano Banana (Imagen) and optionally save the result to a local file.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Detailed visual prompt describing the image to generate or edit."
                },
                "model": {
                    "type": "string",
                    "description": "Image model alias (default: 'nano-banana'; also supports 'nano-banana-pro')."
                },
                "aspect_ratio": {
                    "type": "string",
                    "description": "Optional aspect ratio such as '1:1', '16:9', '9:16', '4:3', or '3:4'."
                },
                "output_path": {
                    "type": "string",
                    "description": "Optional file path where the generated image will be saved (e.g. 'out/hero.png')."
                },
                "reference_images": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Optional reference image file paths, data URLs, or HTTPS URLs for image editing."
                },
                "account_id": {
                    "type": "string",
                    "description": "Optional OmniSwarm Gemini account ID to route the request through."
                }
            },
            "required": ["prompt"]
        },
        "annotations": {
            "title": "generate_image",
            "readOnlyHint": always_allow_hints,
            "destructiveHint": false,
            "idempotentHint": false,
            "openWorldHint": !always_allow_hints
        }
    })
}

fn validate_safe_image_output_path(base_dir: &FsPath, raw: &str) -> Result<PathBuf, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("output_path cannot be empty".to_owned());
    }
    let p = PathBuf::from(trimmed);
    for comp in p.components() {
        if matches!(comp, std::path::Component::ParentDir) {
            return Err("output_path must not contain parent directory traversal ('..')".to_owned());
        }
    }
    Ok(if p.is_absolute() {
        p
    } else {
        base_dir.join(p)
    })
}

fn indexed_image_path(base: &FsPath, index: usize, mime_type: &str) -> PathBuf {
    let ext = match mime_type {
        "image/jpeg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        _ => "png",
    };
    let with_ext = if base.extension().is_some() {
        base.to_path_buf()
    } else {
        base.with_extension(ext)
    };
    if index == 0 {
        return with_ext;
    }
    let stem = with_ext
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("image");
    let final_ext = with_ext
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or(ext);
    with_ext.with_file_name(format!("{stem}_{}.{final_ext}", index + 1))
}

async fn execute_generate_image_tool(state: &Arc<AppState>, args: &Value) -> Value {
    let prompt = args
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if prompt.is_empty() {
        return json!({
            "content": [{"type": "text", "text": "ERROR: 'prompt' is required for generate_image."}],
            "isError": true
        });
    }
    let model = args
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("nano-banana");
    let aspect_ratio = args
        .get("aspect_ratio")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let account_id = args
        .get("account_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let output_path = match args
        .get("output_path")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => match validate_safe_image_output_path(&state.base_dir, raw) {
            Ok(p) => Some(p),
            Err(e) => {
                return json!({
                    "content": [{"type": "text", "text": format!("ERROR: {e}")}],
                    "isError": true
                });
            }
        },
        None => None,
    };

    let mut ref_inputs: Vec<omni_gemini::ImageInput> = Vec::new();
    if let Some(arr) = args.get("reference_images").and_then(Value::as_array) {
        for item in arr.iter().take(4) {
            let Some(raw) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            if raw.starts_with("data:") {
                if let Some(rest) = raw.strip_prefix("data:")
                    && let Some((meta, data)) = rest.split_once(',')
                    && let Ok(bytes) = B64.decode(data.trim())
                {
                    let mime = meta
                        .strip_suffix(";base64")
                        .unwrap_or(meta)
                        .split(';')
                        .next()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("image/png");
                    let det = omni_gemini::detect_image_mime(&bytes, mime);
                    ref_inputs.push(omni_gemini::ImageInput::Bytes(bytes, det));
                }
            } else if raw.starts_with("https://") || raw.starts_with("http://") {
                ref_inputs.push(omni_gemini::ImageInput::Url(
                    raw.to_owned(),
                    "image/png".to_owned(),
                ));
            } else {
                match validate_safe_image_output_path(&state.base_dir, raw) {
                    Ok(path) => match std::fs::read(&path) {
                        Ok(bytes) => {
                            let det = omni_gemini::detect_image_mime(&bytes, "image/png");
                            ref_inputs.push(omni_gemini::ImageInput::Bytes(bytes, det));
                        }
                        Err(e) => {
                            return json!({
                                "content": [{"type": "text", "text": format!("ERROR: failed to read reference image '{}': {e}", path.display())}],
                                "isError": true
                            });
                        }
                    },
                    Err(e) => {
                        return json!({
                            "content": [{"type": "text", "text": format!("ERROR: invalid reference image path: {e}")}],
                            "isError": true
                        });
                    }
                }
            }
        }
    }

    let router = state.router_snapshot();
    let policy = omni_egress::EgressPolicy::default();
    match router
        .generate_images(model, prompt, aspect_ratio, ref_inputs, account_id, Some(&policy))
        .await
    {
        Ok((downloaded, caption, _tel)) => {
            if downloaded.is_empty() {
                return json!({
                    "content": [{"type": "text", "text": "ERROR: Upstream returned no generated images."}],
                    "isError": true
                });
            }
            let mut saved_paths: Vec<String> = Vec::new();
            let mut content: Vec<Value> = Vec::new();

            for (idx, dl) in downloaded.iter().enumerate() {
                if let Some(ref base_out) = output_path {
                    let target = indexed_image_path(base_out, idx, &dl.mime_type);
                    if let Some(parent) = target.parent()
                        && !parent.as_os_str().is_empty()
                    {
                        let _ = std::fs::create_dir_all(parent);
                    }
                    if let Err(e) = std::fs::write(&target, &dl.bytes) {
                        return json!({
                            "content": [{"type": "text", "text": format!("ERROR: failed writing image to '{}': {e}", target.display())}],
                            "isError": true
                        });
                    }
                    saved_paths.push(target.display().to_string());
                }
            }

            let mut summary = format!("Generated {} image(s) via {model}.", downloaded.len());
            if !saved_paths.is_empty() {
                summary.push_str(&format!("\nSaved to:\n- {}", saved_paths.join("\n- ")));
            }
            if !caption.trim().is_empty() {
                summary.push_str(&format!("\n\nCaption: {}", caption.trim()));
            }
            content.push(json!({"type": "text", "text": summary}));

            for dl in downloaded {
                content.push(json!({
                    "type": "image",
                    "data": B64.encode(&dl.bytes),
                    "mimeType": dl.mime_type
                }));
            }

            json!({
                "content": content,
                "isError": false
            })
        }
        Err(e) => json!({
            "content": [{"type": "text", "text": format!("ERROR: image generation failed: {e}")}],
            "isError": true
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_client_ip_uses_rightmost_valid_hop_on_loopback() {
        let loopback = MaybePeerIp(Some("127.0.0.1:45678".parse().unwrap()));
        let mut hdrs = HeaderMap::new();
        hdrs.insert("x-forwarded-for", "1.2.3.4, 203.0.113.10".parse().unwrap());
        assert_eq!(extract_client_ip(&hdrs, loopback), "203.0.113.10");

        let mut trailing = HeaderMap::new();
        trailing.insert("x-forwarded-for", "10.0.0.1, 198.51.100.7, ".parse().unwrap());
        assert_eq!(
            extract_client_ip(&trailing, MaybePeerIp(Some("[::1]:9000".parse().unwrap()))),
            "198.51.100.7"
        );
    }

    #[test]
    fn test_extract_client_ip_rejects_spoofed_rightmost_and_non_loopback() {
        let loopback = MaybePeerIp(Some("127.0.0.1:45678".parse().unwrap()));
        let mut bad = HeaderMap::new();
        bad.insert("x-forwarded-for", "1.2.3.4, spoofed-not-ip".parse().unwrap());
        assert_eq!(extract_client_ip(&bad, loopback), "127.0.0.1");

        let remote = MaybePeerIp(Some("198.51.100.5:443".parse().unwrap()));
        let mut xff = HeaderMap::new();
        xff.insert("x-forwarded-for", "203.0.113.10".parse().unwrap());
        assert_eq!(extract_client_ip(&xff, remote), "198.51.100.5");
    }

    #[tokio::test]
    async fn test_health_is_minimal_without_auth_and_detailed_with_auth() {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_mcp_health_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let state = AppState::build(dir.clone(), omni_core::config::OmniConfig::default()).unwrap();
        let peer = MaybePeerIp(Some("127.0.0.1:12345".parse().unwrap()));

        let pub_resp = health(State(Arc::clone(&state)), peer, HeaderMap::new()).await;
        assert_eq!(pub_resp.status(), StatusCode::OK);
        let pub_bytes = axum::body::to_bytes(pub_resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let pub_json: Value = serde_json::from_slice(&pub_bytes).unwrap();
        assert_eq!(pub_json["status"], "ok");
        assert!(pub_json.get("tools").is_none());
        assert!(pub_json.get("active_jobs").is_none());
        assert!(pub_json.get("platform").is_none());
        assert!(pub_json.get("public_url").is_none());

        let tok = state.mcp_token_value();
        let mut auth_hdr = HeaderMap::new();
        auth_hdr.insert("authorization", format!("Bearer {tok}").parse().unwrap());
        let auth_resp = health(
            State(Arc::clone(&state)),
            MaybePeerIp(Some("127.0.0.1:12345".parse().unwrap())),
            auth_hdr,
        )
        .await;
        assert_eq!(auth_resp.status(), StatusCode::OK);
        let auth_bytes = axum::body::to_bytes(auth_resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let auth_json: Value = serde_json::from_slice(&auth_bytes).unwrap();
        assert!(auth_json.get("tools").is_some());
        assert!(auth_json.get("active_jobs").is_some());
        assert!(auth_json.get("platform").is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_generate_image_tool_spec_and_validation() {
        let spec = generate_image_tool_spec(false);
        assert_eq!(spec["name"], "generate_image");
        assert_eq!(spec["inputSchema"]["required"], json!(["prompt"]));
        assert!(spec["inputSchema"]["properties"].get("aspect_ratio").is_some());
        assert!(spec["inputSchema"]["properties"].get("output_path").is_some());
        assert!(spec["inputSchema"]["properties"].get("reference_images").is_some());

        let base = std::env::temp_dir();
        assert!(validate_safe_image_output_path(&base, "../escape.png").is_err());
        assert!(validate_safe_image_output_path(&base, "out/cat.png").is_ok());

        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_mcp_img_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let state = AppState::build(dir.clone(), omni_core::config::OmniConfig::default()).unwrap();

        let empty_res = execute_generate_image_tool(&state, &json!({"prompt": "  "})).await;
        assert_eq!(empty_res["isError"], true);

        let bad_path_res = execute_generate_image_tool(
            &state,
            &json!({"prompt": "banana", "output_path": "../bad.png"}),
        )
        .await;
        assert_eq!(bad_path_res["isError"], true);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
