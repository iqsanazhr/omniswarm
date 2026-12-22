use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use omni_core::OmniDb;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::security::constant_time_eq;
use rand::RngCore;
use rusqlite::params;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminClaims {
    pub sub: String,
    pub jti: String,
    pub csrf: String,
    pub exp: u64,
}

pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn random_hex_token(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut buf);
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn load_or_create_token(path: &Path) -> String {
    if let Ok(raw) = fs::read_to_string(path) {
        let t = raw.trim().to_owned();
        if t.len() >= 16 {
            return t;
        }
    }
    let tok = random_hex_token(24);
    let _ = atomic_write_text(path, &tok, false, true, NewlineMode::Lf, 4096);
    tok
}

/// Loads a user-configured admin token/password (minimum 6 chars) or generates a random 48-char hex token.
pub fn load_or_create_admin_token(path: &Path) -> String {
    if let Ok(raw) = fs::read_to_string(path) {
        let t = raw.trim().to_owned();
        if t.len() >= 6 {
            return t;
        }
    }
    let tok = random_hex_token(24);
    let _ = atomic_write_text(path, &tok, false, true, NewlineMode::Lf, 4096);
    tok
}

pub fn jwt_signing_key(admin_token: &str) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"gemini-omni-admin-jwt-v1:");
    h.update(admin_token.as_bytes());
    h.finalize().into()
}

pub fn issue_jwt(admin_token: &str, ttl_secs: u64) -> Result<(String, AdminClaims), String> {
    let claims = AdminClaims {
        sub: "admin".to_owned(),
        jti: Uuid::new_v4().simple().to_string(),
        csrf: random_hex_token(16),
        exp: unix_now() + ttl_secs.max(60),
    };
    let header_b64 = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload_bytes = serde_json::to_vec(&claims).map_err(|e| e.to_string())?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload_bytes);
    let signing_input = format!("{header_b64}.{payload_b64}");

    let mut mac =
        HmacSha256::new_from_slice(&jwt_signing_key(admin_token)).map_err(|e| e.to_string())?;
    mac.update(signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Ok((format!("{signing_input}.{sig_b64}"), claims))
}

pub fn verify_jwt(token: &str, admin_token: &str, db: &Mutex<OmniDb>) -> Option<AdminClaims> {
    let mut parts = token.split('.');
    let h_b64 = parts.next()?;
    let p_b64 = parts.next()?;
    let s_b64 = parts.next()?;
    if parts.next().is_some() {
        return None;
    }

    let signing_input = format!("{h_b64}.{p_b64}");
    let mut mac = HmacSha256::new_from_slice(&jwt_signing_key(admin_token)).ok()?;
    mac.update(signing_input.as_bytes());
    let expected_sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    if !constant_time_eq(&expected_sig, s_b64) {
        return None;
    }

    let payload = URL_SAFE_NO_PAD.decode(p_b64).ok()?;
    let claims: AdminClaims = serde_json::from_slice(&payload).ok()?;
    if claims.exp < unix_now() {
        return None;
    }
    if is_jti_revoked(db, &claims.jti) {
        return None;
    }
    Some(claims)
}

pub fn revoke_jti(db: &Mutex<OmniDb>, jti: &str) {
    if let Ok(g) = db.lock() {
        let key = format!("revoked_jti:{jti}");
        let _ = g.conn().execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
            params![key, unix_now().to_string()],
        );
    }
}

pub fn is_jti_revoked(db: &Mutex<OmniDb>, jti: &str) -> bool {
    let Ok(g) = db.lock() else {
        return true;
    };
    let key = format!("revoked_jti:{jti}");
    g.conn()
        .query_row("SELECT 1 FROM meta WHERE key = ?1", params![key], |_| {
            Ok(1_i64)
        })
        .is_ok()
}

const LOGIN_WINDOW_SECS: u64 = 300;
const MAX_TRACKED_KEYS: usize = 1024;

pub struct LoginLimiter {
    fails: Mutex<HashMap<String, Vec<Instant>>>,
}

impl Default for LoginLimiter {
    fn default() -> Self {
        Self {
            fails: Mutex::new(HashMap::new()),
        }
    }
}

impl LoginLimiter {
    fn prune_expired(map: &mut HashMap<String, Vec<Instant>>, cutoff: Instant) {
        map.retain(|_, list| {
            list.retain(|&t| t >= cutoff);
            !list.is_empty()
        });
    }

    pub fn is_locked(&self, ip: &str) -> bool {
        let Ok(mut guard) = self.fails.lock() else {
            return false;
        };
        let cutoff = Instant::now() - Duration::from_secs(LOGIN_WINDOW_SECS);
        Self::prune_expired(&mut guard, cutoff);
        guard.get(ip).map(|list| list.len() >= 5).unwrap_or(false)
    }

    pub fn record_fail(&self, ip: &str) {
        if let Ok(mut guard) = self.fails.lock() {
            let now = Instant::now();
            let cutoff = now - Duration::from_secs(LOGIN_WINDOW_SECS);
            Self::prune_expired(&mut guard, cutoff);
            if !guard.contains_key(ip)
                && guard.len() >= MAX_TRACKED_KEYS
                && let Some(oldest_key) = guard
                    .iter()
                    .min_by_key(|(_, v)| v.iter().copied().max())
                    .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest_key);
            }
            guard.entry(ip.to_owned()).or_default().push(now);
        }
    }

    pub fn clear(&self, ip: &str) {
        if let Ok(mut guard) = self.fails.lock() {
            guard.remove(ip);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_jwt_issue_verify_and_revoke() {
        let db = Mutex::new(OmniDb::open_in_memory().unwrap());
        let (tok, claims) = issue_jwt("admin-secret-123456", 300).unwrap();
        let verified = verify_jwt(&tok, "admin-secret-123456", &db).expect("valid jwt");
        assert_eq!(verified.jti, claims.jti);
        assert!(verify_jwt(&tok, "wrong-secret", &db).is_none());

        revoke_jti(&db, &claims.jti);
        assert!(verify_jwt(&tok, "admin-secret-123456", &db).is_none());
    }

    #[test]
    fn test_login_limiter_lock_clear_and_bounded_keys() {
        let lim = LoginLimiter::default();
        for _ in 0..5 {
            lim.record_fail("10.0.0.1");
        }
        assert!(lim.is_locked("10.0.0.1"));
        lim.clear("10.0.0.1");
        assert!(!lim.is_locked("10.0.0.1"));

        for i in 0..(MAX_TRACKED_KEYS + 50) {
            lim.record_fail(&format!("192.0.2.{}", i));
        }
        let guard = lim.fails.lock().unwrap();
        assert!(guard.len() <= MAX_TRACKED_KEYS);
    }
}
