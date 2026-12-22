use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::Json;
use omni_core::security::constant_time_eq;
use serde_json::json;

use crate::auth::{AdminClaims, verify_jwt};
use crate::state::AppState;

pub(super) const SESSION_COOKIE: &str = "gemini_admin_session";

pub(super) fn to_pretty_json_or_500<T: serde::Serialize>(val: &T) -> Result<String, Response> {
    serde_json::to_string_pretty(val).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("serialization failed: {e}")})),
        )
            .into_response()
    })
}

pub(super) fn home_dir_opt() -> Option<std::path::PathBuf> {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(std::path::PathBuf::from)
}

pub(super) fn with_security_headers(mut resp: Response) -> Response {
    let h = resp.headers_mut();
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        if let Some((k, v)) = part.trim().split_once('=')
            && k.trim() == name
        {
            return Some(v.trim().to_owned());
        }
    }
    None
}

pub(super) enum AuthResult {
    TokenAuthed,
    CookieAuthed(AdminClaims),
}

pub(super) fn authorize(
    state: &AppState,
    headers: &HeaderMap,
    require_csrf: bool,
) -> Result<AuthResult, Response> {
    let admin_tok = state.admin_token_value();

    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        && let Some(tok) = auth.strip_prefix("Bearer ")
        && constant_time_eq(&admin_tok, tok.trim())
    {
        return Ok(AuthResult::TokenAuthed);
    }
    if let Some(xtok) = headers.get("x-admin-token").and_then(|v| v.to_str().ok())
        && constant_time_eq(&admin_tok, xtok.trim())
    {
        return Ok(AuthResult::TokenAuthed);
    }

    if let Some(cookie_jwt) = extract_cookie(headers, SESSION_COOKIE)
        && let Some(claims) = verify_jwt(&cookie_jwt, &admin_tok, &state.db)
    {
        if require_csrf {
            let csrf = headers
                .get("x-csrf-token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if !constant_time_eq(&claims.csrf, csrf.trim()) {
                return Err(with_security_headers(
                    (
                        StatusCode::FORBIDDEN,
                        Json(json!({"error": "missing or invalid X-CSRF-Token"})),
                    )
                        .into_response(),
                ));
            }
        }
        return Ok(AuthResult::CookieAuthed(claims));
    }

    Err(with_security_headers(
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "unauthorized"})),
        )
            .into_response(),
    ))
}
