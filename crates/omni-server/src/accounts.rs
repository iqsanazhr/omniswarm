use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use omni_core::OmniDb;
use omni_core::config::OmniConfig;
use omni_gemini::{
    AccountCatalog, AccountPool, AccountSession, ModelCatalogStore, UsageEventRecord,
    compute_cookie_hash, compute_initials,
};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::auth::unix_now;

#[derive(Debug, Clone, Serialize)]
pub struct AccountPublicView {
    pub id: String,
    pub provider: String,
    pub label: String,
    pub initials: String,
    pub auth_user: Option<String>,
    pub cookie_fingerprint: String,
    pub tier: String,
    pub status: String,
    pub enabled: bool,
    pub priority: i32,
    pub max_concurrency: usize,
    pub in_flight: usize,
    pub soft_limit_hourly: u32,
    pub soft_limit_daily: u32,
    pub auto_switch_soft: bool,
    pub requests_1h: u32,
    pub requests_24h: u32,
    pub consecutive_429: u32,
    pub cooldown_until: Option<i64>,
    pub cooldown_remaining_secs: u64,
    pub last_synced_at: Option<i64>,
    pub last_health_check_at: Option<i64>,
    pub last_error: Option<String>,
    pub available_models_count: usize,
    pub available_models: Vec<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct AccountPatch {
    pub label: Option<String>,
    pub auth_user: Option<String>,
    pub enabled: Option<bool>,
    pub priority: Option<i32>,
    pub max_concurrency: Option<usize>,
    pub soft_limit_hourly: Option<u32>,
    pub soft_limit_daily: Option<u32>,
    pub auto_switch_soft: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UsageAccountSummary {
    pub account_id: String,
    pub provider: String,
    pub label: String,
    pub initials: String,
    pub tier: String,
    pub status: String,
    pub enabled: bool,
    pub requests_1h: u32,
    pub requests_24h: u32,
    pub requests_range: u64,
    pub success_range: u64,
    pub rate_limited_range: u64,
    pub auth_errors_range: u64,
    pub avg_latency_ms: u64,
    pub chars_in_range: u64,
    pub chars_out_range: u64,
    pub soft_limit_hourly: u32,
    pub soft_limit_daily: u32,
    pub auto_switch_soft: bool,
    pub hourly_pct: Option<u32>,
    pub daily_pct: Option<u32>,
    pub cooldown_until: Option<i64>,
    pub cooldown_remaining_secs: u64,
    pub consecutive_429: u32,
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realtime_quota: Option<omni_gemini::RealtimeUsageQuota>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UsageBucket {
    pub bucket_ts: i64,
    pub total: u64,
    pub ok: u64,
    pub rate_limited: u64,
    pub errors: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct UsageEventView {
    pub id: i64,
    pub ts: i64,
    pub account_id: String,
    pub account_label: String,
    pub model_id: String,
    pub thinking_level: Option<String>,
    pub status_code: u16,
    pub latency_ms: u64,
    pub chars_in: u64,
    pub chars_out: u64,
    pub error_kind: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UsageReport {
    pub range: String,
    pub since_ts: i64,
    pub generated_at: i64,
    pub total_requests: u64,
    pub total_success: u64,
    pub total_429: u64,
    pub total_401: u64,
    pub avg_latency_ms: u64,
    pub accounts: Vec<UsageAccountSummary>,
    pub buckets: Vec<UsageBucket>,
    pub recent_events: Vec<UsageEventView>,
}

pub fn load_accounts_from_db(
    db: &OmniDb,
) -> Result<(Vec<AccountSession>, HashMap<String, AccountCatalog>), String> {
    let mut stmt = db
        .conn()
        .prepare(
            "SELECT id, label, cookie_str, sapisid, sapisid_1p, sapisid_3p, auth_user,
                    xsrf_token, gemini_bl, cookie_hash, tier, status, enabled, priority,
                    max_concurrency, soft_limit_hourly, soft_limit_daily, auto_switch_soft,
                    consecutive_429, cooldown_until, last_synced_at, last_health_check_at,
                    last_error, catalog_json, COALESCE(provider, 'gemini')
             FROM accounts
             ORDER BY priority ASC, created_at ASC",
        )
        .map_err(|e| e.to_string())?;

    let now_epoch = unix_now() as i64;
    let now_inst = Instant::now();
    let mut sessions = Vec::new();
    let mut catalogs = HashMap::new();

    let rows = stmt
        .query_map([], |r| {
            let id: String = r.get(0)?;
            let label: String = r.get(1)?;
            let cookie_str: String = r.get(2)?;
            let sapisid: Option<String> = r.get(3)?;
            let sapisid_1p: Option<String> = r.get(4)?;
            let sapisid_3p: Option<String> = r.get(5)?;
            let auth_user: Option<String> = r.get(6)?;
            let xsrf_token: Option<String> = r.get(7)?;
            let gemini_bl: Option<String> = r.get(8)?;
            let cookie_hash: String = r.get(9)?;
            let tier: String = r.get(10)?;
            let mut status: String = r.get(11)?;
            let enabled: bool = r.get::<_, i64>(12)? != 0;
            let priority: i32 = r.get(13)?;
            let max_concurrency: usize = (r.get::<_, i64>(14)?.max(1)) as usize;
            let soft_limit_hourly: u32 = r.get::<_, i64>(15)?.max(0) as u32;
            let soft_limit_daily: u32 = r.get::<_, i64>(16)?.max(0) as u32;
            let auto_switch_soft: bool = r.get::<_, i64>(17)? != 0;
            let consecutive_429: u32 = r.get::<_, i64>(18)?.max(0) as u32;
            let cooldown_until_epoch: Option<i64> = r.get(19)?;
            let last_synced_at: Option<i64> = r.get(20)?;
            let last_health_check_at: Option<i64> = r.get(21)?;
            let last_error: Option<String> = r.get(22)?;
            let catalog_json: Option<String> = r.get(23)?;
            let provider: String = r.get::<_, String>(24).unwrap_or_else(|_| "gemini".to_owned());

            let cooldown_until = cooldown_until_epoch.and_then(|ep| {
                if ep > now_epoch {
                    Some(now_inst + Duration::from_secs((ep - now_epoch) as u64))
                } else {
                    None
                }
            });
            if status == "cooldown" && cooldown_until.is_none() && enabled {
                status = "active".to_owned();
            }

            let session = AccountSession {
                id: id.clone(),
                provider,
                label,
                cookie_str,
                cookie_hash,
                sapisid,
                sapisid_1p,
                sapisid_3p,
                auth_user,
                xsrf_token,
                gemini_bl,
                push_id: None,
                pctx: None,
                tier,
                status,
                enabled,
                priority,
                max_concurrency,
                soft_limit_hourly,
                soft_limit_daily,
                auto_switch_soft,
                consecutive_429,
                cooldown_until_epoch: if cooldown_until.is_some() {
                    cooldown_until_epoch
                } else {
                    None
                },
                last_synced_at,
                last_health_check_at,
                last_error,
                tokens_fetched_at: None,
                cooldown_until,
            };
            Ok((session, catalog_json))
        })
        .map_err(|e| e.to_string())?;

    for row in rows.flatten() {
        let (sess, cat_json) = row;
        if sess.enabled
            && sess.status != "auth_error"
            && let Some(cj) = cat_json
            && let Ok(cat) = serde_json::from_str::<AccountCatalog>(&cj)
        {
            catalogs.insert(sess.id.clone(), cat);
        }
        sessions.push(sess);
    }
    Ok((sessions, catalogs))
}

pub fn migrate_legacy_cookies_if_empty(
    db: &OmniDb,
    base_dir: &Path,
    cfg: &OmniConfig,
) -> Result<usize, String> {
    let existing: i64 = db
        .conn()
        .query_row("SELECT count(*) FROM accounts", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    if existing > 0 {
        return Ok(0);
    }

    let raw_opt = cfg
        .gateway
        .cookie_file
        .as_ref()
        .and_then(|cf| std::fs::read_to_string(base_dir.join(cf)).ok())
        .or_else(|| std::fs::read_to_string(base_dir.join("cookies.json")).ok());

    let Some(raw) = raw_opt else {
        return Ok(0);
    };
    let parsed = AccountSession::from_json_or_raw(&raw, cfg.gateway.auth_user.clone());
    if parsed.is_empty() {
        return Ok(0);
    }

    // Try reusing legacy persisted catalog for first migrated account
    let legacy_cat_json: Option<String> = db
        .conn()
        .query_row(
            "SELECT value FROM meta WHERE key = 'model_catalog_json'",
            [],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten();
    let legacy_tier = legacy_cat_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<AccountCatalog>(s).ok())
        .map(|c| c.tier)
        .unwrap_or_else(|| "unknown".to_owned());

    let mut migrated = 0usize;
    for (idx, mut acc) in parsed.into_iter().enumerate() {
        acc.id = format!("acc-{}", &Uuid::new_v4().simple().to_string()[..12]);
        acc.label = if idx == 0 {
            "Primary Account".to_owned()
        } else {
            format!("Account {}", idx + 1)
        };
        acc.priority = (idx as i32 + 1) * 10;
        acc.max_concurrency = cfg.gateway.default_max_concurrency.max(1);
        if idx == 0 {
            acc.tier = legacy_tier.clone();
        }
        let cat_for_acc = if idx == 0 {
            legacy_cat_json.as_deref()
        } else {
            None
        };
        if insert_or_update_account(db, &acc, cat_for_acc).is_ok() {
            migrated += 1;
        }
    }
    Ok(migrated)
}

pub fn hydrate_pool_usage_from_db(db: &OmniDb, pool: &AccountPool) {
    let cutoff = unix_now() as i64 - 86_400;
    let Ok(mut stmt) = db.conn().prepare(
        "SELECT account_id, ts FROM account_usage_events
         WHERE ts >= ?1 AND status_code >= 200 AND status_code < 300
         ORDER BY ts ASC",
    ) else {
        return;
    };
    let mut by_acc: HashMap<String, Vec<i64>> = HashMap::new();
    if let Ok(rows) = stmt.query_map(params![cutoff], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
    }) {
        for row in rows.flatten() {
            by_acc.entry(row.0).or_default().push(row.1);
        }
    }
    for (aid, timestamps) in by_acc {
        pool.hydrate_usage_timestamps(&aid, timestamps);
    }
}

#[derive(Debug, Clone)]
pub struct ExistingAccountMeta {
    pub id: String,
    pub label: String,
    pub enabled: bool,
    pub priority: i32,
    pub max_concurrency: usize,
    pub soft_limit_hourly: u32,
    pub soft_limit_daily: u32,
    pub auto_switch_soft: bool,
    pub tier: String,
}

fn query_account_meta_by_col(
    db: &OmniDb,
    sql: &str,
    param_val: &str,
) -> Result<Option<ExistingAccountMeta>, String> {
    db.conn()
        .query_row(sql, params![param_val], |r| {
            Ok(ExistingAccountMeta {
                id: r.get(0)?,
                label: r.get(1)?,
                enabled: r.get::<_, i64>(2)? != 0,
                priority: r.get::<_, i64>(3)? as i32,
                max_concurrency: (r.get::<_, i64>(4)?.max(1)) as usize,
                soft_limit_hourly: (r.get::<_, i64>(5)?.max(0)) as u32,
                soft_limit_daily: (r.get::<_, i64>(6)?.max(0)) as u32,
                auto_switch_soft: r.get::<_, i64>(7)? != 0,
                tier: r.get(8)?,
            })
        })
        .optional()
        .map_err(|e| e.to_string())
}

/// Finds an existing account either by `cookie_hash` (priority, because `cookie_hash` is UNIQUE),
/// by explicit `target_id`, or by stable Google session identity (`__Secure-1PSID` + normalized
/// `auth_user`) to prevent duplicates when rotating cookies change or legacy hashes exist in DB.
/// Returns `(meta, matched_by_hash)`.
pub fn find_existing_account_meta(
    db: &OmniDb,
    target_id: Option<&str>,
    cookie_hash: &str,
) -> Result<Option<(ExistingAccountMeta, bool)>, String> {
    if !cookie_hash.is_empty()
        && let Some(meta) = query_account_meta_by_col(
            db,
            "SELECT id, label, enabled, priority, max_concurrency,
                    soft_limit_hourly, soft_limit_daily, auto_switch_soft, tier
             FROM accounts WHERE cookie_hash = ?1",
            cookie_hash,
        )?
    {
        return Ok(Some((meta, true)));
    }
    if let Some(tid) = target_id.map(str::trim).filter(|s| !s.is_empty())
        && let Some(meta) = query_account_meta_by_col(
            db,
            "SELECT id, label, enabled, priority, max_concurrency,
                    soft_limit_hourly, soft_limit_daily, auto_switch_soft, tier
             FROM accounts WHERE id = ?1",
            tid,
        )?
    {
        return Ok(Some((meta, false)));
    }
    // Fallback: match against legacy rows whose stored `cookie_hash` was computed over the
    // full volatile cookie_str, by recomputing `compute_cookie_hash(cookie_str, auth_user)`.
    if !cookie_hash.is_empty() {
        let mut stmt = db
            .conn()
            .prepare(
                "SELECT id, label, enabled, priority, max_concurrency,
                        soft_limit_hourly, soft_limit_daily, auto_switch_soft, tier,
                        cookie_str, auth_user
                 FROM accounts
                 ORDER BY updated_at DESC, created_at ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                let meta = ExistingAccountMeta {
                    id: r.get(0)?,
                    label: r.get(1)?,
                    enabled: r.get::<_, i64>(2)? != 0,
                    priority: r.get::<_, i64>(3)? as i32,
                    max_concurrency: (r.get::<_, i64>(4)?.max(1)) as usize,
                    soft_limit_hourly: (r.get::<_, i64>(5)?.max(0)) as u32,
                    soft_limit_daily: (r.get::<_, i64>(6)?.max(0)) as u32,
                    auto_switch_soft: r.get::<_, i64>(7)? != 0,
                    tier: r.get(8)?,
                };
                let cstr: String = r.get(9)?;
                let au: Option<String> = r.get(10)?;
                Ok((meta, cstr, au))
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            let (meta, cstr, au) = row;
            if compute_cookie_hash(&cstr, au.as_deref()) == cookie_hash {
                return Ok(Some((meta, true)));
            }
        }
    }
    Ok(None)
}

/// Removes duplicate account rows in SQLite that share the same stable Google session identity
/// (same recomputed `compute_cookie_hash`), migrating any `account_usage_events` to the kept row
/// and updating its stored `cookie_hash` to the canonical stable hash.
pub fn deduplicate_accounts_in_db(db: &OmniDb) -> Result<usize, String> {
    let mut stmt = db
        .conn()
        .prepare(
            "SELECT id, cookie_str, auth_user, cookie_hash, COALESCE(provider, 'gemini')
             FROM accounts
             ORDER BY priority ASC, updated_at DESC, created_at ASC",
        )
        .map_err(|e| e.to_string())?;
    let rows: Vec<(String, String, Option<String>, String, String)> = stmt
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get::<_, String>(4).unwrap_or_else(|_| "gemini".to_owned()),
            ))
        })
        .map_err(|e| e.to_string())?
        .flatten()
        .collect();
    drop(stmt);

    let mut seen_by_stable: HashMap<String, String> = HashMap::new();
    let mut removed = 0usize;
    for (id, cstr, au, stored_hash, provider) in rows {
        // Non-Gemini CDP accounts (OpenAI, Muse) store sessions inside isolated Chrome profiles
        // with an empty cookie_str; never deduplicate them against each other by empty cookie hash.
        if !provider.eq_ignore_ascii_case("gemini") || cstr.trim().is_empty() {
            let expected_hash = format!("{}:{}", provider.to_ascii_lowercase(), id);
            if stored_hash.is_empty() || stored_hash == compute_cookie_hash("", None) {
                let _ = db.conn().execute(
                    "UPDATE accounts SET cookie_hash = ?2 WHERE id = ?1",
                    params![&id, &expected_hash],
                );
            }
            continue;
        }
        let stable_hash = compute_cookie_hash(&cstr, au.as_deref());
        if let Some(keep_id) = seen_by_stable.get(&stable_hash) {
            let _ = db.conn().execute(
                "UPDATE account_usage_events SET account_id = ?1 WHERE account_id = ?2",
                params![keep_id, &id],
            );
            let _ = db
                .conn()
                .execute("DELETE FROM accounts WHERE id = ?1", params![&id]);
            removed += 1;
        } else {
            if stored_hash != stable_hash {
                let _ = db.conn().execute(
                    "UPDATE accounts SET cookie_hash = ?2 WHERE id = ?1",
                    params![&id, &stable_hash],
                );
            }
            seen_by_stable.insert(stable_hash, id);
        }
    }
    Ok(removed)
}

pub fn insert_or_update_account(
    db: &OmniDb,
    acc: &AccountSession,
    catalog_json: Option<&str>,
) -> Result<AccountSession, String> {
    let now = unix_now() as i64;
    let hash = if acc.cookie_hash.is_empty() {
        compute_cookie_hash(&acc.cookie_str, acc.auth_user.as_deref())
    } else {
        acc.cookie_hash.clone()
    };

    // Check if same cookie_hash already exists under another id
    let existing_by_hash: Option<String> = db
        .conn()
        .query_row(
            "SELECT id FROM accounts WHERE cookie_hash = ?1",
            params![&hash],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;

    let target_id = if let Some(eid) = existing_by_hash {
        eid
    } else if acc.id.trim().is_empty() {
        format!("acc-{}", &Uuid::new_v4().simple().to_string()[..12])
    } else {
        acc.id.clone()
    };

    let exists_by_id: bool = db
        .conn()
        .query_row(
            "SELECT count(*) FROM accounts WHERE id = ?1",
            params![&target_id],
            |r| r.get::<_, i64>(0),
        )
        .map(|c| c > 0)
        .unwrap_or(false);

    let provider_norm = if acc.provider.trim().is_empty() {
        "gemini"
    } else {
        acc.provider.trim()
    };

    if exists_by_id {
        db.conn()
            .execute(
                "UPDATE accounts
                 SET label = ?2,
                     cookie_str = ?3,
                     sapisid = ?4,
                     sapisid_1p = ?5,
                     sapisid_3p = ?6,
                     auth_user = ?7,
                     xsrf_token = COALESCE(?8, xsrf_token),
                     gemini_bl = COALESCE(?9, gemini_bl),
                     cookie_hash = ?10,
                     tier = CASE WHEN ?11 != 'unknown' THEN ?11 ELSE tier END,
                     status = ?12,
                     enabled = ?13,
                     priority = ?14,
                     max_concurrency = ?15,
                     soft_limit_hourly = ?16,
                     soft_limit_daily = ?17,
                     auto_switch_soft = ?18,
                     consecutive_429 = 0,
                     cooldown_until = NULL,
                     last_error = ?19,
                     catalog_json = COALESCE(?20, catalog_json),
                     updated_at = ?21,
                     provider = ?22
                 WHERE id = ?1",
                params![
                    &target_id,
                    &acc.label,
                    &acc.cookie_str,
                    &acc.sapisid,
                    &acc.sapisid_1p,
                    &acc.sapisid_3p,
                    &acc.auth_user,
                    &acc.xsrf_token,
                    &acc.gemini_bl,
                    &hash,
                    &acc.tier,
                    &acc.status,
                    if acc.enabled { 1i64 } else { 0i64 },
                    acc.priority,
                    acc.max_concurrency.max(1) as i64,
                    acc.soft_limit_hourly as i64,
                    acc.soft_limit_daily as i64,
                    if acc.auto_switch_soft { 1i64 } else { 0i64 },
                    &acc.last_error,
                    catalog_json,
                    now,
                    provider_norm,
                ],
            )
            .map_err(|e| e.to_string())?;
    } else {
        db.conn()
            .execute(
                "INSERT INTO accounts (
                    id, label, cookie_str, sapisid, sapisid_1p, sapisid_3p, auth_user,
                    xsrf_token, gemini_bl, cookie_hash, tier, status, enabled, priority,
                    max_concurrency, soft_limit_hourly, soft_limit_daily, auto_switch_soft,
                    consecutive_429, cooldown_until, last_synced_at, last_health_check_at,
                    last_error, catalog_json, created_at, updated_at, provider
                 ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7,
                    ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                    ?15, ?16, ?17, ?18,
                    ?19, ?20, ?21, ?22,
                    ?23, ?24, ?25, ?26, ?27
                 )",
                params![
                    &target_id,
                    &acc.label,
                    &acc.cookie_str,
                    &acc.sapisid,
                    &acc.sapisid_1p,
                    &acc.sapisid_3p,
                    &acc.auth_user,
                    &acc.xsrf_token,
                    &acc.gemini_bl,
                    &hash,
                    &acc.tier,
                    &acc.status,
                    if acc.enabled { 1i64 } else { 0i64 },
                    acc.priority,
                    acc.max_concurrency.max(1) as i64,
                    acc.soft_limit_hourly as i64,
                    acc.soft_limit_daily as i64,
                    if acc.auto_switch_soft { 1i64 } else { 0i64 },
                    acc.consecutive_429 as i64,
                    acc.cooldown_until_epoch,
                    acc.last_synced_at,
                    acc.last_health_check_at,
                    &acc.last_error,
                    catalog_json,
                    now,
                    now,
                    provider_norm,
                ],
            )
            .map_err(|e| e.to_string())?;
    }

    let mut saved = acc.clone();
    saved.id = target_id;
    saved.cookie_hash = hash;
    Ok(saved)
}

pub fn update_account_cookies_in_db(
    db: &OmniDb,
    account_id: &str,
    raw_cookie_str: &str,
) -> Result<bool, String> {
    let clean = omni_gemini::sanitize_gemini_cookie_str(raw_cookie_str);
    if clean.trim().is_empty() {
        return Err("empty sanitized cookies".to_owned());
    }
    let (sapisid, sapisid_1p, sapisid_3p) = omni_gemini::extract_sapisid_variants(&clean);
    let existing: Option<(String, Option<String>, Option<String>)> = db
        .conn()
        .query_row(
            "SELECT cookie_str, auth_user, sapisid FROM accounts WHERE id = ?1",
            params![account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .ok();
    let (old_cookie, auth_user, old_sapisid) = match existing {
        Some((c, au, sap)) => (Some(c), au, sap),
        None => (None, None, None),
    };
    let identity_changed = match old_cookie.as_deref() {
        Some(prev) => {
            omni_gemini::extract_cookie_value(prev, "__Secure-1PSID")
                != omni_gemini::extract_cookie_value(&clean, "__Secure-1PSID")
                || omni_gemini::extract_cookie_value(prev, "__Secure-3PSID")
                    != omni_gemini::extract_cookie_value(&clean, "__Secure-3PSID")
                || omni_gemini::extract_cookie_value(prev, "SID")
                    != omni_gemini::extract_cookie_value(&clean, "SID")
                || old_sapisid != sapisid
        }
        None => true,
    };
    let hash = compute_cookie_hash(&clean, auth_user.as_deref());
    let now = unix_now() as i64;
    let sql = if identity_changed {
        "UPDATE accounts
         SET cookie_str = ?2, sapisid = ?3, sapisid_1p = ?4, sapisid_3p = ?5,
             cookie_hash = ?6, xsrf_token = NULL, status = 'active', last_error = NULL,
             updated_at = ?7
         WHERE id = ?1"
    } else {
        "UPDATE accounts
         SET cookie_str = ?2, sapisid = ?3, sapisid_1p = ?4, sapisid_3p = ?5,
             cookie_hash = ?6, status = 'active', last_error = NULL,
             updated_at = ?7
         WHERE id = ?1"
    };
    let changed = db
        .conn()
        .execute(
            sql,
            params![
                account_id,
                &clean,
                &sapisid,
                &sapisid_1p,
                &sapisid_3p,
                &hash,
                now
            ],
        )
        .map_err(|e| e.to_string())?;
    Ok(changed > 0)
}

pub fn patch_account_in_db(
    db: &OmniDb,
    account_id: &str,
    patch: &AccountPatch,
) -> Result<bool, String> {
    let current = db
        .conn()
        .query_row(
            "SELECT label, auth_user, enabled, priority, max_concurrency,
                    soft_limit_hourly, soft_limit_daily, auto_switch_soft, status, cookie_str
             FROM accounts WHERE id = ?1",
            params![account_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, i64>(2)? != 0,
                    r.get::<_, i32>(3)?,
                    r.get::<_, i64>(4)? as usize,
                    r.get::<_, i64>(5)? as u32,
                    r.get::<_, i64>(6)? as u32,
                    r.get::<_, i64>(7)? != 0,
                    r.get::<_, String>(8)?,
                    r.get::<_, String>(9)?,
                ))
            },
        )
        .optional()
        .map_err(|e| e.to_string())?;

    let Some((
        mut label,
        mut auth_user,
        mut enabled,
        mut priority,
        mut max_conc,
        mut soft_h,
        mut soft_d,
        mut auto_sw,
        mut status,
        cookie_str,
    )) = current
    else {
        return Ok(false);
    };

    if let Some(ref l) = patch.label {
        let t = l.trim();
        if !t.is_empty() {
            label = t.chars().take(64).collect();
        }
    }
    if let Some(ref au) = patch.auth_user {
        let t = au.trim();
        auth_user = if t.is_empty() {
            None
        } else {
            Some(t.to_owned())
        };
    }
    if let Some(en) = patch.enabled {
        enabled = en;
        if !en {
            status = "disabled".to_owned();
        } else if status == "disabled" {
            status = "active".to_owned();
        }
    }
    if let Some(p) = patch.priority {
        priority = p.clamp(1, 9999);
    }
    if let Some(mc) = patch.max_concurrency {
        max_conc = mc.clamp(1, 16);
    }
    if let Some(sh) = patch.soft_limit_hourly {
        soft_h = sh;
    }
    if let Some(sd) = patch.soft_limit_daily {
        soft_d = sd;
    }
    if let Some(asw) = patch.auto_switch_soft {
        auto_sw = asw;
    }

    let new_hash = compute_cookie_hash(&cookie_str, auth_user.as_deref());
    let now = unix_now() as i64;
    db.conn()
        .execute(
            "UPDATE accounts
             SET label = ?2, auth_user = ?3, cookie_hash = ?4, enabled = ?5,
                 priority = ?6, max_concurrency = ?7, soft_limit_hourly = ?8,
                 soft_limit_daily = ?9, auto_switch_soft = ?10, status = ?11, updated_at = ?12
             WHERE id = ?1",
            params![
                account_id,
                label,
                auth_user,
                new_hash,
                if enabled { 1i64 } else { 0i64 },
                priority,
                max_conc as i64,
                soft_h as i64,
                soft_d as i64,
                if auto_sw { 1i64 } else { 0i64 },
                status,
                now,
            ],
        )
        .map_err(|e| e.to_string())?;

    Ok(true)
}

pub fn delete_account_in_db(db: &OmniDb, account_id: &str) -> Result<bool, String> {
    let n = db
        .conn()
        .execute("DELETE FROM accounts WHERE id = ?1", params![account_id])
        .map_err(|e| e.to_string())?;
    Ok(n > 0)
}

pub fn persist_account_sync_result(
    db: &OmniDb,
    account_id: &str,
    cat: &AccountCatalog,
    warn: Option<&str>,
) {
    let now = unix_now() as i64;
    let cat_json = if cat.authenticated {
        serde_json::to_string(cat).ok()
    } else {
        None
    };
    let status = if !cat.authenticated {
        "auth_error"
    } else {
        "active"
    };
    let last_err = if !cat.authenticated {
        Some(
            warn.unwrap_or("Session cookies unauthenticated or expired")
                .to_owned(),
        )
    } else {
        None
    };
    let _ = db.conn().execute(
        "UPDATE accounts
         SET tier = CASE
                 WHEN ?2 = 'anonymous' AND tier NOT IN ('', 'anonymous') THEN tier
                 ELSE ?2
             END,
             status = CASE
                 WHEN enabled = 0 THEN 'disabled'
                 WHEN ?3 = 'auth_error' AND ?2 = 'anonymous' AND tier NOT IN ('', 'anonymous') AND status = 'active' THEN status
                 ELSE ?3
             END,
             gemini_bl = COALESCE(?4, gemini_bl),
             last_synced_at = ?5,
             last_health_check_at = ?5,
             last_error = CASE
                 WHEN ?3 = 'auth_error' AND ?2 = 'anonymous' AND tier NOT IN ('', 'anonymous') AND status = 'active' THEN last_error
                 ELSE ?6
             END,
             catalog_json = COALESCE(?7, catalog_json),
             updated_at = ?5
         WHERE id = ?1",
        params![
            account_id,
            &cat.tier,
            status,
            &cat.gemini_bl,
            now,
            last_err,
            cat_json,
        ],
    );
}

pub fn persist_clear_cooldown(db: &OmniDb, account_id: &str) {
    let now = unix_now() as i64;
    let _ = db.conn().execute(
        "UPDATE accounts
         SET cooldown_until = NULL,
             consecutive_429 = 0,
             status = CASE WHEN enabled = 1 AND status = 'cooldown' THEN 'active' ELSE status END,
             last_error = NULL,
             updated_at = ?2
         WHERE id = ?1",
        params![account_id, now],
    );
}

pub fn persist_usage_event(db: &OmniDb, ev: &UsageEventRecord) -> Vec<Value> {
    let _ = db.conn().execute(
        "INSERT INTO account_usage_events (
            ts, account_id, model_id, thinking_level, status_code,
            latency_ms, chars_in, chars_out, error_kind
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            ev.ts,
            &ev.account_id,
            &ev.model_id,
            &ev.thinking_level,
            ev.status_code as i64,
            ev.latency_ms as i64,
            ev.chars_in as i64,
            ev.chars_out as i64,
            &ev.error_kind,
        ],
    );

    let mut sse_events = Vec::new();

    if ev.account_id != "anonymous" {
        if ev.status_code == 429 {
            let _ = db.conn().execute(
                "UPDATE accounts
                 SET consecutive_429 = consecutive_429 + 1,
                     cooldown_until = ?2,
                     status = CASE WHEN enabled = 1 THEN 'cooldown' ELSE status END,
                     last_error = 'HTTP 429 rate limited',
                     updated_at = ?3
                 WHERE id = ?1",
                params![&ev.account_id, ev.cooldown_until, ev.ts],
            );
            sse_events.push(json!({
                "type": "account_cooldown",
                "account_id": ev.account_id,
                "account_label": ev.account_label,
                "cooldown_until": ev.cooldown_until,
                "model_id": ev.model_id,
                "ts": ev.ts,
            }));
        } else if ev.status_code == 401 {
            let _ = db.conn().execute(
                "UPDATE accounts
                 SET status = CASE WHEN enabled = 1 THEN 'auth_error' ELSE status END,
                     last_error = 'HTTP 401 unauthorized (needs re-auth)',
                     updated_at = ?2
                 WHERE id = ?1",
                params![&ev.account_id, ev.ts],
            );
            sse_events.push(json!({
                "type": "account_health_changed",
                "account_id": ev.account_id,
                "account_label": ev.account_label,
                "status": "auth_error",
                "reason": "HTTP 401 unauthorized",
                "ts": ev.ts,
            }));
        } else if (200..300).contains(&ev.status_code) {
            let _ = db.conn().execute(
                "UPDATE accounts
                 SET consecutive_429 = 0,
                     cooldown_until = NULL,
                     status = CASE WHEN enabled = 1 THEN 'active' ELSE status END,
                     last_error = NULL,
                     updated_at = ?2
                 WHERE id = ?1",
                params![&ev.account_id, ev.ts],
            );
        }
    }

    sse_events.push(json!({
        "type": "account_usage_updated",
        "account_id": ev.account_id,
        "account_label": ev.account_label,
        "model_id": ev.model_id,
        "status_code": ev.status_code,
        "latency_ms": ev.latency_ms,
        "ts": ev.ts,
    }));

    sse_events
}

pub fn build_account_public_views(
    db: &OmniDb,
    pool: &AccountPool,
    catalog_store: &ModelCatalogStore,
) -> Vec<AccountPublicView> {
    let now_epoch = unix_now() as i64;
    let now_inst = Instant::now();
    let sessions = pool.list_sessions();

    let mut timestamps_map: HashMap<String, (i64, i64)> = HashMap::new();
    if let Ok(mut stmt) = db
        .conn()
        .prepare("SELECT id, created_at, updated_at FROM accounts")
        && let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
    {
        for row in rows.flatten() {
            timestamps_map.insert(row.0, (row.1, row.2));
        }
    }

    let mut out = Vec::with_capacity(sessions.len());
    for acc in sessions {
        let (req_1h, req_24h) = pool.usage_counts(&acc.id, now_epoch);
        let cd_rem = AccountPool::cooldown_remaining_secs(&acc, now_inst, now_epoch);
        let effective_status = if !acc.enabled {
            "disabled".to_owned()
        } else if cd_rem > 0 {
            "cooldown".to_owned()
        } else if acc.status == "cooldown" {
            "active".to_owned()
        } else {
            acc.status.clone()
        };
        let cat = catalog_store.snapshot_for_account(&acc.id);
        let avail_models: Vec<String> = cat
            .as_ref()
            .map(|c| {
                c.available_models
                    .iter()
                    .filter(|m| !m.locked)
                    .map(|m| m.id.clone())
                    .collect()
            })
            .unwrap_or_default();
        let (created_at, updated_at) = timestamps_map
            .get(&acc.id)
            .copied()
            .unwrap_or((now_epoch, now_epoch));
        let fp = if acc.cookie_hash.len() >= 8 {
            format!("sha1:{}...", &acc.cookie_hash[..8])
        } else {
            "sha1:none".to_owned()
        };

        out.push(AccountPublicView {
            initials: compute_initials(&acc.label),
            id: acc.id.clone(),
            provider: acc.provider.clone(),
            label: acc.label.clone(),
            auth_user: acc.auth_user.clone(),
            cookie_fingerprint: fp,
            tier: acc.tier.clone(),
            status: effective_status,
            enabled: acc.enabled,
            priority: acc.priority,
            max_concurrency: acc.max_concurrency,
            in_flight: pool.in_flight_count(&acc.id),
            soft_limit_hourly: acc.soft_limit_hourly,
            soft_limit_daily: acc.soft_limit_daily,
            auto_switch_soft: acc.auto_switch_soft,
            requests_1h: req_1h,
            requests_24h: req_24h,
            consecutive_429: acc.consecutive_429,
            cooldown_until: if cd_rem > 0 {
                acc.cooldown_until_epoch
                    .or(Some(now_epoch + cd_rem as i64))
            } else {
                None
            },
            cooldown_remaining_secs: cd_rem,
            last_synced_at: acc.last_synced_at,
            last_health_check_at: acc.last_health_check_at,
            last_error: acc.last_error.clone(),
            available_models_count: avail_models.len(),
            available_models: avail_models,
            created_at,
            updated_at,
        });
    }
    out.sort_by_key(|a| (a.priority, a.created_at));
    out
}

pub fn parse_usage_range(range: Option<&str>) -> (&'static str, i64, i64) {
    let now = unix_now() as i64;
    match range.unwrap_or("24h").trim().to_ascii_lowercase().as_str() {
        "1h" => ("1h", now - 3_600, 300),          // 5-min buckets
        "7d" => ("7d", now - 7 * 86_400, 86_400),  // 1-day buckets
        "30d" => ("30d", now - 30 * 86_400, 86_400), // 1-day buckets
        _ => ("24h", now - 86_400, 3_600),         // 1-hour buckets
    }
}

pub fn build_usage_report(
    db: &OmniDb,
    pool: &AccountPool,
    range: Option<&str>,
    account_filter: Option<&str>,
    status_filter: Option<u16>,
    recent_limit: usize,
) -> Result<UsageReport, String> {
    let (range_label, since_ts, bucket_secs) = parse_usage_range(range);
    let now_epoch = unix_now() as i64;
    let now_inst = Instant::now();

    let sessions = pool.list_sessions();
    let label_map: HashMap<String, String> = sessions
        .iter()
        .map(|s| (s.id.clone(), s.label.clone()))
        .collect();

    // Per-account aggregate in selected range
    type RangeStatRow = (u64, u64, u64, u64, u64, u64, u64);
    let mut range_stats: HashMap<String, RangeStatRow> = HashMap::new();
    {
        let mut stmt = db
            .conn()
            .prepare(
                "SELECT account_id,
                        COUNT(*) AS total,
                        SUM(CASE WHEN status_code >= 200 AND status_code < 300 THEN 1 ELSE 0 END) AS ok_cnt,
                        SUM(CASE WHEN status_code = 429 THEN 1 ELSE 0 END) AS rl_cnt,
                        SUM(CASE WHEN status_code = 401 THEN 1 ELSE 0 END) AS auth_cnt,
                        COALESCE(AVG(latency_ms), 0) AS avg_lat,
                        COALESCE(SUM(chars_in), 0) AS cin,
                        COALESCE(SUM(chars_out), 0) AS cout
                 FROM account_usage_events
                 WHERE ts >= ?1
                 GROUP BY account_id",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![since_ts], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?.max(0) as u64,
                    r.get::<_, i64>(2)?.max(0) as u64,
                    r.get::<_, i64>(3)?.max(0) as u64,
                    r.get::<_, i64>(4)?.max(0) as u64,
                    r.get::<_, f64>(5)?.max(0.0).round() as u64,
                    r.get::<_, i64>(6)?.max(0) as u64,
                    r.get::<_, i64>(7)?.max(0) as u64,
                ))
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            range_stats.insert(
                row.0,
                (row.1, row.2, row.3, row.4, row.5, row.6, row.7),
            );
        }
    }

    let mut accounts = Vec::with_capacity(sessions.len());
    for acc in &sessions {
        if let Some(af) = account_filter
            && !af.is_empty()
            && acc.id != af
        {
            continue;
        }
        let (req_1h, req_24h) = pool.usage_counts(&acc.id, now_epoch);
        let (tot, ok_c, rl_c, auth_c, avg_lat, cin, cout) =
            range_stats.get(&acc.id).copied().unwrap_or_default();
        let cd_rem = AccountPool::cooldown_remaining_secs(acc, now_inst, now_epoch);
        let eff_status = if !acc.enabled {
            "disabled".to_owned()
        } else if cd_rem > 0 {
            "cooldown".to_owned()
        } else if acc.status == "cooldown" {
            "active".to_owned()
        } else {
            acc.status.clone()
        };
        let hourly_pct = if acc.soft_limit_hourly > 0 {
            Some(((req_1h as u64 * 100) / acc.soft_limit_hourly as u64).min(999) as u32)
        } else {
            None
        };
        let daily_pct = if acc.soft_limit_daily > 0 {
            Some(((req_24h as u64 * 100) / acc.soft_limit_daily as u64).min(999) as u32)
        } else {
            None
        };
        accounts.push(UsageAccountSummary {
            account_id: acc.id.clone(),
            provider: acc.provider.clone(),
            label: acc.label.clone(),
            initials: compute_initials(&acc.label),
            tier: acc.tier.clone(),
            status: eff_status,
            enabled: acc.enabled,
            requests_1h: req_1h,
            requests_24h: req_24h,
            requests_range: tot,
            success_range: ok_c,
            rate_limited_range: rl_c,
            auth_errors_range: auth_c,
            avg_latency_ms: avg_lat,
            chars_in_range: cin,
            chars_out_range: cout,
            soft_limit_hourly: acc.soft_limit_hourly,
            soft_limit_daily: acc.soft_limit_daily,
            auto_switch_soft: acc.auto_switch_soft,
            hourly_pct,
            daily_pct,
            cooldown_until: if cd_rem > 0 {
                acc.cooldown_until_epoch
                    .or(Some(now_epoch + cd_rem as i64))
            } else {
                None
            },
            cooldown_remaining_secs: cd_rem,
            consecutive_429: acc.consecutive_429,
            last_error: acc.last_error.clone(),
            realtime_quota: pool.get_realtime_quota(&acc.id),
        });
    }

    // Time-series buckets
    let mut bucket_map: HashMap<i64, UsageBucket> = HashMap::new();
    let mut total_requests = 0u64;
    let mut total_success = 0u64;
    let mut total_429 = 0u64;
    let mut total_401 = 0u64;
    let mut latency_sum = 0u64;
    let mut latency_cnt = 0u64;

    {
        let mut stmt = db
            .conn()
            .prepare(
                "SELECT ts, account_id, status_code, latency_ms
                 FROM account_usage_events
                 WHERE ts >= ?1
                 ORDER BY ts ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![since_ts], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)? as u16,
                    r.get::<_, i64>(3)?.max(0) as u64,
                ))
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            let (ts, aid, status, lat) = row;
            if let Some(af) = account_filter
                && !af.is_empty()
                && aid != af
            {
                continue;
            }
            if let Some(sf) = status_filter
                && status != sf
            {
                continue;
            }
            total_requests += 1;
            latency_sum += lat;
            latency_cnt += 1;
            let b_ts = (ts / bucket_secs) * bucket_secs;
            let entry = bucket_map.entry(b_ts).or_insert(UsageBucket {
                bucket_ts: b_ts,
                total: 0,
                ok: 0,
                rate_limited: 0,
                errors: 0,
            });
            entry.total += 1;
            if (200..300).contains(&status) {
                total_success += 1;
                entry.ok += 1;
            } else if status == 429 {
                total_429 += 1;
                entry.rate_limited += 1;
            } else {
                if status == 401 {
                    total_401 += 1;
                }
                entry.errors += 1;
            }
        }
    }

    // Zero-fill continuous timeline buckets across the selected range so line charts
    // render a proper time-series instead of isolated single points.
    if bucket_secs > 0 && now_epoch >= since_ts {
        let first_bucket = (since_ts / bucket_secs) * bucket_secs;
        let last_bucket = (now_epoch / bucket_secs) * bucket_secs;
        let mut cursor = first_bucket;
        let mut guard_steps = 0usize;
        while cursor <= last_bucket && guard_steps < 64 {
            bucket_map.entry(cursor).or_insert(UsageBucket {
                bucket_ts: cursor,
                total: 0,
                ok: 0,
                rate_limited: 0,
                errors: 0,
            });
            cursor += bucket_secs;
            guard_steps += 1;
        }
    }

    let mut buckets: Vec<UsageBucket> = bucket_map.into_values().collect();
    buckets.sort_by_key(|b| b.bucket_ts);

    // Recent events
    let limit = recent_limit.clamp(1, 500) as i64;
    let mut recent_events = Vec::new();
    {
        let mut stmt = db
            .conn()
            .prepare(
                "SELECT id, ts, account_id, model_id, thinking_level, status_code,
                        latency_ms, chars_in, chars_out, error_kind
                 FROM account_usage_events
                 WHERE ts >= ?1
                   AND (?2 IS NULL OR account_id = ?2)
                   AND (?3 IS NULL OR status_code = ?3)
                 ORDER BY ts DESC, id DESC
                 LIMIT ?4",
            )
            .map_err(|e| e.to_string())?;
        let acc_param = account_filter.filter(|s| !s.is_empty());
        let status_param = status_filter.map(|s| s as i64);
        let rows = stmt
            .query_map(params![since_ts, acc_param, status_param, limit], |r| {
                let aid: String = r.get(2)?;
                let alabel = label_map
                    .get(&aid)
                    .cloned()
                    .unwrap_or_else(|| {
                        if aid == "anonymous" {
                            "Anonymous".to_owned()
                        } else {
                            aid.clone()
                        }
                    });
                Ok(UsageEventView {
                    id: r.get(0)?,
                    ts: r.get(1)?,
                    account_id: aid,
                    account_label: alabel,
                    model_id: r.get(3)?,
                    thinking_level: r.get(4)?,
                    status_code: r.get::<_, i64>(5)? as u16,
                    latency_ms: r.get::<_, i64>(6)?.max(0) as u64,
                    chars_in: r.get::<_, i64>(7)?.max(0) as u64,
                    chars_out: r.get::<_, i64>(8)?.max(0) as u64,
                    error_kind: r.get(9)?,
                })
            })
            .map_err(|e| e.to_string())?;
        for row in rows.flatten() {
            recent_events.push(row);
        }
    }

    Ok(UsageReport {
        range: range_label.to_owned(),
        since_ts,
        generated_at: now_epoch,
        total_requests,
        total_success,
        total_429,
        total_401,
        avg_latency_ms: latency_sum.checked_div(latency_cnt).unwrap_or(0),
        accounts,
        buckets,
        recent_events,
    })
}

fn csv_escape(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') || s.contains('\r') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_owned()
    }
}

pub fn format_usage_csv(report: &UsageReport) -> String {
    let mut out = String::from(
        "id,ts,account_id,account_label,model_id,thinking_level,status_code,latency_ms,chars_in,chars_out,error_kind\n",
    );
    for ev in &report.recent_events {
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{}\n",
            ev.id,
            ev.ts,
            csv_escape(&ev.account_id),
            csv_escape(&ev.account_label),
            csv_escape(&ev.model_id),
            csv_escape(ev.thinking_level.as_deref().unwrap_or("")),
            ev.status_code,
            ev.latency_ms,
            ev.chars_in,
            ev.chars_out,
            csv_escape(ev.error_kind.as_deref().unwrap_or("")),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use omni_gemini::AccountCatalog;

    #[test]
    fn test_legacy_migration_crud_redaction_and_usage_export() {
        let db = OmniDb::open_in_memory().expect("in-memory db");
        let tmp = std::env::temp_dir().join(format!("omni_acc_test_{}", Uuid::new_v4().simple()));
        std::fs::create_dir_all(&tmp).expect("mkdir");
        let secret_sapisid = "SUPER_SECRET_SAPISID_VALUE_99999";
        let legacy_cookie = format!("SAPISID={secret_sapisid}; __Secure-1PSID=SECRET_PSID_777");
        std::fs::write(
            tmp.join("cookies.json"),
            serde_json::json!({"cookie": legacy_cookie, "auth_user": "0"}).to_string(),
        )
        .expect("write cookies.json");

        let cfg = OmniConfig::default();
        let migrated = migrate_legacy_cookies_if_empty(&db, &tmp, &cfg).expect("migrate");
        assert_eq!(migrated, 1);
        // Second call is idempotent
        assert_eq!(
            migrate_legacy_cookies_if_empty(&db, &tmp, &cfg).expect("migrate2"),
            0
        );

        let (sessions, _) = load_accounts_from_db(&db).expect("load");
        assert_eq!(sessions.len(), 1);
        let acc1_id = sessions[0].id.clone();

        // Patch label & soft limits
        assert!(
            patch_account_in_db(
                &db,
                &acc1_id,
                &AccountPatch {
                    label: Some("Pro Utama".to_owned()),
                    soft_limit_hourly: Some(20),
                    soft_limit_daily: Some(100),
                    priority: Some(5),
                    ..Default::default()
                }
            )
            .expect("patch")
        );

        let (sessions2, _) = load_accounts_from_db(&db).expect("load2");
        let pool = AccountPool::new(sessions2);
        let catalog_store = ModelCatalogStore::new(AccountCatalog::minimal_fallback());

        // Security redaction check on public view
        let views = build_account_public_views(&db, &pool, &catalog_store);
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].label, "Pro Utama");
        assert_eq!(views[0].initials, "PU");
        let view_json = serde_json::to_string(&views).expect("json");
        assert!(!view_json.contains(secret_sapisid));
        assert!(!view_json.contains("SECRET_PSID_777"));

        // Persist usage events & verify SSE + aggregation + CSV export redaction
        let now = unix_now() as i64;
        let sse1 = persist_usage_event(
            &db,
            &UsageEventRecord {
                ts: now - 10,
                account_id: acc1_id.clone(),
                account_label: "Pro Utama".to_owned(),
                model_id: "gemini-4-neon".to_owned(),
                thinking_level: Some("THINKING_LEVEL_EXTENDED".to_owned()),
                status_code: 200,
                latency_ms: 420,
                chars_in: 80,
                chars_out: 300,
                error_kind: None,
                cooldown_until: None,
            },
        );
        assert!(sse1.iter().any(|v| v["type"] == "account_usage_updated"));

        let sse2 = persist_usage_event(
            &db,
            &UsageEventRecord {
                ts: now,
                account_id: acc1_id.clone(),
                account_label: "Pro Utama".to_owned(),
                model_id: "gemini-4-neon".to_owned(),
                thinking_level: Some("THINKING_LEVEL_EXTENDED".to_owned()),
                status_code: 429,
                latency_ms: 90,
                chars_in: 40,
                chars_out: 0,
                error_kind: Some("rate_limited".to_owned()),
                cooldown_until: Some(now + 120),
            },
        );
        assert!(sse2.iter().any(|v| v["type"] == "account_cooldown"));

        let report =
            build_usage_report(&db, &pool, Some("24h"), None, None, 50).expect("usage report");
        assert_eq!(report.total_requests, 2);
        assert_eq!(report.total_success, 1);
        assert_eq!(report.total_429, 1);
        assert_eq!(report.recent_events.len(), 2);
        assert!(
            report.buckets.len() >= 24,
            "expected continuous 24h zero-filled buckets, got {}",
            report.buckets.len()
        );

        let report_json = serde_json::to_string(&report).expect("report json");
        let csv = format_usage_csv(&report);
        assert!(!report_json.contains(secret_sapisid));
        assert!(!csv.contains(secret_sapisid));
        assert!(csv.contains("gemini-4-neon"));

        // Delete account
        assert!(delete_account_in_db(&db, &acc1_id).expect("delete"));
        assert!(!delete_account_in_db(&db, &acc1_id).expect("delete again"));

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
