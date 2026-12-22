use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::Json;
use omni_core::security::{constant_time_eq, totp};
use serde_json::{Value, json};

use super::common::{AuthResult, SESSION_COOKIE, authorize, with_security_headers};
use crate::auth::{issue_jwt, revoke_jti};
use crate::state::AppState;

pub(super) async fn auth_info(State(state): State<Arc<AppState>>) -> Json<Value> {
    let totp_enabled = state.config_snapshot().admin.totp;
    Json(json!({"totp_enabled": totp_enabled}))
}

pub(super) async fn login(State(state): State<Arc<AppState>>, Json(body): Json<Value>) -> Response {
    let ip = "127.0.0.1";
    if state.login_limiter.is_locked(ip) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"error": "too many failed logins; try again in 5m"})),
        )
            .into_response();
    }

    let supplied = body
        .get("token")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let admin_tok = state.admin_token_value();
    if !constant_time_eq(&admin_tok, supplied) {
        state.login_limiter.record_fail(ip);
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "invalid admin token"})),
        )
            .into_response();
    }

    let cfg = state.config_snapshot();
    if cfg.admin.totp {
        let totp_file = state.base_dir.join("admin-totp.txt");
        let sec = match std::fs::read_to_string(&totp_file) {
            Ok(s) if !s.trim().is_empty() => s,
            _ => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"error": "TOTP is enabled but admin-totp.txt is missing or empty"})),
                )
                    .into_response();
            }
        };
        let code = body.get("totp").and_then(Value::as_str).unwrap_or("");
        let now = crate::auth::unix_now();
        if !totp::verify_at(sec.trim(), code, now, 1) {
            state.login_limiter.record_fail(ip);
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "invalid TOTP code"})),
            )
                .into_response();
        }
    }

    state.login_limiter.clear(ip);
    let (jwt, claims) = match issue_jwt(&admin_tok, cfg.admin.session_minutes * 60) {
        Ok(pair) => pair,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": format!("failed to issue session token: {e}")})),
            )
                .into_response();
        }
    };
    let cookie = format!("{SESSION_COOKIE}={jwt}; HttpOnly; SameSite=Strict; Path=/");
    let Ok(cookie_hdr) = HeaderValue::from_str(&cookie) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": "invalid session cookie header"})),
        )
            .into_response();
    };

    let mut resp = Json(json!({"ok": true, "csrf_token": claims.csrf})).into_response();
    resp.headers_mut().insert(header::SET_COOKIE, cookie_hdr);
    with_security_headers(resp)
}

pub(super) async fn logout(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let auth = match authorize(&state, &headers, true) {
        Ok(a) => a,
        Err(r) => return r,
    };
    if let AuthResult::CookieAuthed(claims) = auth {
        revoke_jti(&state.db, &claims.jti);
    }
    let clear = format!("{SESSION_COOKIE}=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0");
    let Ok(clear_hdr) = HeaderValue::from_str(&clear) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": "invalid clear cookie header"})),
        )
            .into_response();
    };
    let mut resp = Json(json!({"ok": true})).into_response();
    resp.headers_mut().insert(header::SET_COOKIE, clear_hdr);
    with_security_headers(resp)
}

pub(super) async fn me(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    match authorize(&state, &headers, false) {
        Ok(AuthResult::CookieAuthed(c)) => {
            Json(json!({"authenticated": true, "csrf_token": c.csrf})).into_response()
        }
        Ok(AuthResult::TokenAuthed) => {
            Json(json!({"authenticated": true, "csrf_token": ""})).into_response()
        }
        Err(r) => r,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use omni_core::config::OmniConfig;

    #[tokio::test]
    async fn test_login_totp_fail_closed_when_secret_missing_or_empty() {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_admin_totp_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut cfg = OmniConfig::default();
        cfg.admin.totp = true;
        let state = AppState::build(dir.clone(), cfg).unwrap();
        let adm_tok = state.admin_token_value();

        let resp_missing = login(
            State(Arc::clone(&state)),
            Json(json!({"token": adm_tok, "totp": "000000"})),
        )
        .await;
        assert_eq!(resp_missing.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(resp_missing.headers().get(header::SET_COOKIE).is_none());

        std::fs::write(dir.join("admin-totp.txt"), "   \n").unwrap();
        let resp_empty = login(
            State(Arc::clone(&state)),
            Json(json!({"token": adm_tok, "totp": "000000"})),
        )
        .await;
        assert_eq!(resp_empty.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(resp_empty.headers().get(header::SET_COOKIE).is_none());

        let secret = "JBSWY3DPEHPK3PXP";
        std::fs::write(dir.join("admin-totp.txt"), secret).unwrap();
        let resp_wrong = login(
            State(Arc::clone(&state)),
            Json(json!({"token": adm_tok, "totp": "999999"})),
        )
        .await;
        assert_eq!(resp_wrong.status(), StatusCode::UNAUTHORIZED);

        let code = totp::code_at(secret, crate::auth::unix_now()).unwrap();
        let resp_ok = login(
            State(Arc::clone(&state)),
            Json(json!({"token": adm_tok, "totp": code})),
        )
        .await;
        assert_eq!(resp_ok.status(), StatusCode::OK);
        assert!(resp_ok.headers().get(header::SET_COOKIE).is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
