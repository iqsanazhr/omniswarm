use std::collections::{HashMap, HashSet};
use std::sync::{OnceLock, RwLock};

use regex::Regex;
use reqwest::Client;
use serde_json::Value;
use url::form_urlencoded;

use crate::cookies::{AccountSession, unix_now_secs};
use crate::multimodal::parse_page_tokens_from_html;
pub use crate::types::{
    AccountCatalog, AccountModel, CATALOG_TTL_SECS, DEFAULT_BOOTSTRAP_QUERY_SIG,
    DEFAULT_USAGE_QUERY_SIG, GeminiError, RealtimeUsageQuota, ThinkingOption,
    USAGE_QUOTA_TTL_SECS, minimal_auto_model,
};

pub struct ModelCatalogStore {
    inner: RwLock<AccountCatalog>,
    per_account: RwLock<HashMap<String, AccountCatalog>>,
}

impl ModelCatalogStore {
    pub fn new(initial: AccountCatalog) -> Self {
        Self {
            inner: RwLock::new(initial),
            per_account: RwLock::new(HashMap::new()),
        }
    }

    pub fn snapshot(&self) -> AccountCatalog {
        self.inner.read().expect("catalog read").clone()
    }

    pub fn update(&self, cat: AccountCatalog) {
        *self.inner.write().expect("catalog write") = cat;
    }

    pub fn update_for_account(&self, account_id: &str, cat: AccountCatalog) {
        {
            let mut map = self.per_account.write().expect("per_account write");
            map.insert(account_id.to_owned(), cat);
        }
        self.rebuild_aggregate();
    }

    pub fn remove_account(&self, account_id: &str) {
        {
            let mut map = self.per_account.write().expect("per_account write");
            map.remove(account_id);
        }
        self.rebuild_aggregate();
    }

    pub fn replace_all_accounts(&self, new_map: HashMap<String, AccountCatalog>) {
        {
            let mut map = self.per_account.write().expect("per_account write");
            *map = new_map;
        }
        self.rebuild_aggregate();
    }

    pub fn snapshot_for_account(&self, account_id: &str) -> Option<AccountCatalog> {
        self.per_account
            .read()
            .expect("per_account read")
            .get(account_id)
            .cloned()
    }

    pub fn all_account_catalogs(&self) -> HashMap<String, AccountCatalog> {
        self.per_account.read().expect("per_account read").clone()
    }

    pub fn rebuild_aggregate(&self) {
        let map = self.per_account.read().expect("per_account read");
        if map.is_empty() {
            drop(map);
            *self.inner.write().expect("catalog write") = AccountCatalog::minimal_fallback();
            return;
        }
        let tier_rank = |t: &str| -> u8 {
            match t.to_ascii_lowercase().as_str() {
                "ultra" => 4,
                "pro" => 3,
                "plus" => 2,
                "free" => 1,
                _ => 0,
            }
        };
        let mut best_tier = "unknown".to_owned();
        let mut any_auth = false;
        let mut newest_sync = 0u64;
        let mut best_source = "minimal_fallback".to_owned();
        let mut best_sig = self.query_signature();
        let mut best_bl: Option<String> = None;

        let mut unlocked_map: HashMap<String, AccountModel> = HashMap::new();
        let mut locked_map: HashMap<String, AccountModel> = HashMap::new();
        let mut warnings: Vec<String> = Vec::new();

        for cat in map.values() {
            if cat.authenticated {
                any_auth = true;
            }
            if tier_rank(&cat.tier) > tier_rank(&best_tier) {
                best_tier = cat.tier.clone();
            }
            if cat.synced_at >= newest_sync {
                newest_sync = cat.synced_at;
                best_source = cat.source.clone();
                if !cat.query_signature.is_empty() {
                    best_sig = cat.query_signature.clone();
                }
                if cat.gemini_bl.is_some() {
                    best_bl = cat.gemini_bl.clone();
                }
            }
            for m in &cat.available_models {
                if !m.locked {
                    unlocked_map.entry(m.id.clone()).or_insert_with(|| m.clone());
                }
            }
            for m in &cat.locked_models {
                locked_map.entry(m.id.clone()).or_insert_with(|| m.clone());
            }
            for w in &cat.schema_warnings {
                if !warnings.contains(w) {
                    warnings.push(w.clone());
                }
            }
        }
        for id in unlocked_map.keys() {
            locked_map.remove(id);
        }
        let mut available_models: Vec<AccountModel> = unlocked_map.into_values().collect();
        if available_models.is_empty() {
            available_models.push(minimal_auto_model());
        }
        available_models.sort_by_key(|m| (m.mode_id, m.id.clone()));
        let mut locked_models: Vec<AccountModel> = locked_map.into_values().collect();
        locked_models.sort_by_key(|m| (m.mode_id, m.id.clone()));

        let agg = AccountCatalog {
            tier: best_tier,
            authenticated: any_auth,
            available_models,
            locked_models,
            synced_at: newest_sync,
            source: best_source,
            query_signature: best_sig,
            gemini_bl: best_bl,
            schema_warnings: warnings,
        };
        drop(map);
        *self.inner.write().expect("catalog write") = agg;
    }

    pub fn query_signature(&self) -> String {
        self.inner
            .read()
            .expect("catalog read")
            .query_signature
            .clone()
    }
}

// minimal_auto_model moved to crate::types

pub fn mode_category_to_id(cat: &str) -> i64 {
    match cat {
        "MODE_CATEGORY_FAST" => 1,
        "MODE_CATEGORY_THINKING" => 2,
        "MODE_CATEGORY_PRO" => 3,
        "MODE_CATEGORY_AUTO" => 4,
        "MODE_CATEGORY_FAST_DYNAMIC_THINKING" => 5,
        "MODE_CATEGORY_FLASH_LITE" => 6,
        "MODE_CATEGORY_FLASH_PLUS" => 7,
        "MODE_CATEGORY_ULTRA" => 8,
        _ => 4,
    }
}

fn thinking_level_to_tuple(raw: &str) -> Option<(&'static str, i64)> {
    match raw {
        "THINKING_LEVEL_STANDARD" => Some(("low", 1)),
        "THINKING_LEVEL_MEDIUM" => Some(("medium", 4)),
        "THINKING_LEVEL_EXTENDED" => Some(("high", 2)),
        "THINKING_LEVEL_DEEP_THINK" => Some(("deep", 3)),
        _ => None,
    }
}

fn slugify_model_id(raw: &str) -> String {
    let mut out = String::from("gemini-");
    let mut prev_dash = true;
    for ch in raw.chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    let trimmed = out.trim_end_matches('-').to_owned();
    if trimmed == "gemini" || trimmed.is_empty() {
        "gemini-auto".to_owned()
    } else {
        trimmed
    }
}

fn canonical_model_id(title: &str, picker_title: &str, mode_category: &str) -> String {
    let combined = format!("{title} {picker_title}").to_ascii_lowercase();
    if combined.contains("auto")
        || combined.contains("otomatis")
        || combined.contains("automático")
        || combined.contains("automatique")
        || combined.contains("automatisch")
        || mode_category == "MODE_CATEGORY_AUTO"
    {
        return "gemini-auto".to_owned();
    }
    if combined.contains("hydrogen") {
        return "gemini-4-hydrogen".to_owned();
    }
    if combined.contains("neon") {
        return "gemini-4-neon".to_owned();
    }
    if combined.contains("carbon") {
        return "gemini-4-carbon".to_owned();
    }
    let base = if !title.trim().is_empty() {
        title.trim()
    } else if !picker_title.trim().is_empty() {
        picker_title.trim()
    } else {
        mode_category
            .strip_prefix("MODE_CATEGORY_")
            .unwrap_or(mode_category)
    };
    slugify_model_id(base)
}

fn infer_tier(status: &Value, authenticated: bool, unlocked: &[AccountModel]) -> String {
    if !authenticated {
        return "anonymous".to_owned();
    }
    let attrs = status.get("accountAttributes").unwrap_or(&Value::Null);
    let gates = status.get("featureGates").unwrap_or(&Value::Null);
    let flag = |obj: &Value, key: &str| obj.get(key).and_then(Value::as_bool).unwrap_or(false);

    if flag(attrs, "isTier2ConsumerAccount")
        || flag(gates, "canUseTier2Quota")
        || unlocked.iter().any(|m| m.id == "gemini-4-carbon")
    {
        return "ultra".to_owned();
    }
    if flag(attrs, "isHighTierDasherAccount") || flag(attrs, "isDasherAccount") {
        return "workspace".to_owned();
    }
    if flag(attrs, "isTier1ConsumerAccount")
        || flag(attrs, "isTierNeonConsumerAccount")
        || flag(gates, "canUseTierNeonQuota")
        || unlocked.iter().any(|m| m.id == "gemini-4-neon")
    {
        return "pro".to_owned();
    }
    if flag(gates, "canUseTierHeliumQuota")
        || unlocked.iter().any(|m| m.id == "gemini-4-hydrogen")
    {
        return "plus".to_owned();
    }
    "free".to_owned()
}

pub fn extract_viewer_status(val: &Value) -> Option<&Value> {
    if val.get("geminiModePolicy").is_some()
        || val.get("bardModeConfigs").is_some()
        || val.get("accountAttributes").is_some()
    {
        return Some(val);
    }
    if let Some(st) = val.pointer("/data/viewer/status") {
        return Some(st);
    }
    if let Some(arr) = val.as_array() {
        for item in arr {
            if let Some(st) = extract_viewer_status(item) {
                return Some(st);
            }
        }
    }
    if let Some(obj) = val.as_object() {
        for v in obj.values() {
            if let Some(st) = extract_viewer_status(v) {
                return Some(st);
            }
        }
    }
    None
}

fn parse_thinking_options(cfg: &Value) -> Vec<ThinkingOption> {
    let Some(arr) = cfg.get("thinkingLevelConfigs").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        if item.get("isDisabled").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let raw_level = item
            .get("thinkingLevel")
            .and_then(Value::as_str)
            .unwrap_or("");
        let Some((id, value)) = thinking_level_to_tuple(raw_level) else {
            continue;
        };
        let label = item
            .get("title")
            .and_then(Value::as_str)
            .or_else(|| item.get("pickerButtonPrimaryText").and_then(Value::as_str))
            .unwrap_or(id)
            .trim()
            .to_owned();
        if label.is_empty() {
            continue;
        }
        let description = item
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let routing_variant_id = item
            .get("routingVariantId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        out.push(ThinkingOption {
            id: id.to_owned(),
            value,
            label,
            description,
            routing_variant_id,
        });
    }
    out
}

pub fn parse_viewer_status(
    input: &Value,
    source: &str,
    query_sig: &str,
    gemini_bl: Option<String>,
) -> AccountCatalog {
    let now = unix_now_secs();
    let Some(status) = extract_viewer_status(input) else {
        let mut fb = AccountCatalog::minimal_fallback();
        fb.source = source.to_owned();
        fb.synced_at = now;
        fb.query_signature = query_sig.to_owned();
        fb.gemini_bl = gemini_bl;
        fb.schema_warnings
            .push("viewer.status missing in GraphQL response; using minimal fallback".to_owned());
        return fb;
    };

    let rejection = status
        .get("rejectionReason")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let authenticated = !rejection.eq_ignore_ascii_case("UNAUTHENTICATED");

    let bard_modes: Vec<&Value> = status
        .get("bardModeConfigs")
        .and_then(Value::as_array)
        .map(|a| a.iter().collect())
        .unwrap_or_default();

    let mut bard_cats: HashSet<String> = HashSet::new();
    let mut bard_ids: HashSet<String> = HashSet::new();
    let mut bard_by_cat: HashMap<String, String> = HashMap::new();
    for bm in &bard_modes {
        let cat_opt = bm
            .get("modeCategory")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let id_opt = bm
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(cat) = cat_opt {
            bard_cats.insert(cat.to_owned());
            if let Some(bid) = id_opt {
                bard_by_cat.entry(cat.to_owned()).or_insert_with(|| bid.to_owned());
            }
        }
        if let Some(bid) = id_opt {
            bard_ids.insert(bid.to_owned());
        }
    }

    let mut available_models = Vec::new();
    let mut locked_models = Vec::new();
    let mut schema_warnings = Vec::new();
    let mut seen_ids = HashSet::new();

    if let Some(configs) = status
        .pointer("/geminiModePolicy/configs")
        .and_then(Value::as_array)
    {
        for cfg in configs {
            let Some(mc) = cfg.get("modeConfig") else {
                continue;
            };
            let hosts: Vec<&str> = cfg
                .get("hosts")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if !hosts.is_empty() && !hosts.contains(&"MODE_PICKER_HOST_CHAT") {
                continue;
            }

            let mc_id = mc
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let mode_cat = mc
                .get("modeCategory")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned();
            if mode_cat.is_empty() || mode_cat == "MODE_CATEGORY_UNSPECIFIED" {
                continue;
            }

            // Anonymous / unauthenticated Google responses return 4 skeleton configs while
            // bardModeConfigs only unlocks Auto (MODE_CATEGORY_FLASH_LITE). Guard against that.
            if !authenticated && !bard_modes.is_empty() {
                let matches_cat = bard_cats.contains(&mode_cat);
                let matches_id = mc_id.as_ref().is_some_and(|id| bard_ids.contains(id));
                if !matches_cat && !matches_id {
                    continue;
                }
            }

            let title = mc
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let picker_title = mc
                .get("titleForPicker")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let display_name = if !title.is_empty() {
                title.to_owned()
            } else if !picker_title.is_empty() {
                picker_title.to_owned()
            } else {
                continue;
            };
            let mode_label = if !picker_title.is_empty() {
                picker_title.to_owned()
            } else {
                display_name.clone()
            };
            let description = mc
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned();

            let upsell = mc
                .pointer("/upsellConfig/_isPresent")
                .and_then(Value::as_bool)
                == Some(true);
            let is_disabled = mc.get("isDisabled").and_then(Value::as_bool) == Some(true);
            let locked = upsell || is_disabled;

            let canonical_id = canonical_model_id(&display_name, &mode_label, &mode_cat);
            if !seen_ids.insert(canonical_id.clone()) {
                continue;
            }

            let thinking_options = parse_thinking_options(cfg);
            let supports_thinking_level = !thinking_options.is_empty();
            let implicit_think = cfg
                .get("implicitThinkingLevel")
                .and_then(Value::as_str)
                .and_then(thinking_level_to_tuple)
                .map(|(_, v)| v)
                .or_else(|| thinking_options.first().map(|o| o.value))
                .unwrap_or(1);

            let mode_variant_id = mc
                .get("modeVariantId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);

            let resolved_bard_mode_id = mc_id.or_else(|| bard_by_cat.get(&mode_cat).cloned());
            let model = AccountModel {
                id: canonical_id,
                display_name,
                mode_label,
                description,
                mode_id: mode_category_to_id(&mode_cat),
                mode_category: mode_cat,
                default_think: implicit_think,
                supports_thinking_level,
                thinking_options,
                bard_mode_id: resolved_bard_mode_id,
                mode_variant_id,
                locked,
                upsell,
                primary_web: true,
            };
            if locked {
                locked_models.push(model);
            } else {
                available_models.push(model);
            }
        }
    } else if !bard_modes.is_empty() {
        for bm in bard_modes {
            let mode_cat = bm
                .get("modeCategory")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned();
            let title = bm
                .get("title")
                .and_then(Value::as_str)
                .or_else(|| bm.get("fullModeName").and_then(Value::as_str))
                .unwrap_or("")
                .trim()
                .to_owned();
            let picker = bm
                .get("titleForPicker")
                .and_then(Value::as_str)
                .unwrap_or(&title)
                .trim()
                .to_owned();
            if title.is_empty() {
                continue;
            }
            let id = canonical_model_id(&title, &picker, &mode_cat);
            if !seen_ids.insert(id.clone()) {
                continue;
            }
            available_models.push(AccountModel {
                id,
                display_name: title,
                mode_label: picker,
                description: bm
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_owned(),
                mode_id: mode_category_to_id(&mode_cat),
                mode_category: mode_cat,
                default_think: 1,
                supports_thinking_level: false,
                thinking_options: Vec::new(),
                bard_mode_id: bm
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                mode_variant_id: None,
                locked: false,
                upsell: false,
                primary_web: true,
            });
        }
    }

    if available_models.is_empty() {
        schema_warnings.push(
            "No unlocked models parsed from viewer.status; falling back to gemini-auto".to_owned(),
        );
        available_models.push(minimal_auto_model());
    }

    let tier = infer_tier(status, authenticated, &available_models);

    AccountCatalog {
        tier,
        authenticated,
        source: source.to_owned(),
        synced_at: now,
        query_signature: query_sig.to_owned(),
        gemini_bl,
        available_models,
        locked_models,
        schema_warnings,
    }
}

fn strip_xssi_prefix(raw: &str) -> &str {
    let trimmed = raw.trim_start();
    trimmed
        .strip_prefix(")]}'")
        .map(str::trim_start)
        .unwrap_or(trimmed)
}

async fn fetch_text(client: &Client, url: &str) -> Result<String, GeminiError> {
    let resp = client
        .get(url)
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        )
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        return Err(GeminiError::Http {
            status,
            body: format!("GET {url} failed"),
        });
    }
    resp.text()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))
}

pub async fn discover_bootstrap_query_signature(
    client: &Client,
) -> Result<(String, Option<String>), GeminiError> {
    static ISLANDS_RE: OnceLock<Regex> = OnceLock::new();
    static CHAT_RE: OnceLock<Regex> = OnceLock::new();
    static CLS_RE: OnceLock<Regex> = OnceLock::new();
    static SIG_RE: OnceLock<Regex> = OnceLock::new();

    let html = fetch_text(client, "https://gemini.google.com/app").await?;
    let page_tokens = parse_page_tokens_from_html(&html);

    let islands_file = ISLANDS_RE
        .get_or_init(|| Regex::new(r"(islands-[A-Za-z0-9_\-]+\.js)").unwrap())
        .captures(&html)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| GeminiError::Transport("islands chunk not found in /app HTML".to_owned()))?;

    let base = "https://www.gstatic.com/bg3/boq-bard-web/islands/assets/";
    let islands_js = fetch_text(client, &format!("{base}{islands_file}")).await?;

    let chat_file = CHAT_RE
        .get_or_init(|| Regex::new(r"(chat-[A-Za-z0-9_\-]+\.js)").unwrap())
        .captures(&islands_js)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| GeminiError::Transport("chat chunk not found in islands JS".to_owned()))?;

    let chat_js = fetch_text(client, &format!("{base}{chat_file}")).await?;
    let cls_file = CLS_RE
        .get_or_init(|| Regex::new(r"(ChatLayoutSurface-[A-Za-z0-9_\-]+\.js)").unwrap())
        .captures(&chat_js)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| {
            GeminiError::Transport("ChatLayoutSurface chunk not found in chat JS".to_owned())
        })?;

    let cls_js = fetch_text(client, &format!("{base}{cls_file}")).await?;
    let sig = SIG_RE
        .get_or_init(|| {
            Regex::new(
                r#"id\s*:\s*["'`]([^"'`]+)["'`][^}]{0,160}name\s*:\s*["'`]ChatLayoutSurfaceBootstrapQuery["'`]"#,
            )
            .unwrap()
        })
        .captures(&cls_js)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| {
            GeminiError::Transport("ChatLayoutSurfaceBootstrapQuery id not found".to_owned())
        })?;

    Ok((sig, page_tokens.gemini_bl))
}

fn build_execute_query_url(prefix: &str, sig: &str) -> String {
    let mut ser = form_urlencoded::Serializer::new(String::new());
    ser.append_pair("query_signature", sig);
    let qs = ser.finish();
    format!(
        "https://gemini.google.com{prefix}/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery?{qs}"
    )
}

async fn call_execute_query(
    client: &Client,
    prefix: &str,
    auth_user: Option<&str>,
    sig: &str,
    cookie_str: Option<&str>,
) -> Result<(u16, String), GeminiError> {
    let url = build_execute_query_url(prefix, sig);
    let mut req = client
        .get(&url)
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        )
        .header("Accept", "application/json")
        .header("Accept-Language", "en-US,en;q=0.9")
        .header("Referer", format!("https://gemini.google.com{prefix}/app"))
        .header("X-Same-Domain", "1");
    if let Some(au) = auth_user.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("X-Goog-AuthUser", au);
    }
    if let Some(c) = cookie_str {
        let clean_c = crate::cookies::sanitize_gemini_cookie_str(c);
        if !clean_c.is_empty() {
            req = req.header("Cookie", clean_c);
        }
    }
    let resp = req
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    let status = resp.status().as_u16();
    let body = resp
        .text()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    Ok((status, body))
}

pub async fn fetch_account_catalog(
    client: &Client,
    account: Option<&AccountSession>,
    cached_sig: Option<&str>,
) -> Result<(AccountCatalog, Option<String>), GeminiError> {
    let mut sig = cached_sig
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_BOOTSTRAP_QUERY_SIG)
        .to_owned();
    let mut refreshed_bl = account.and_then(|a| a.gemini_bl.clone());
    let mut auth_warning: Option<String> = None;

    let cookie_opt = account
        .map(|a| a.cookie_str.trim())
        .filter(|c| !c.is_empty());
    let raw_auth_user = account
        .and_then(|a| a.auth_user.as_deref())
        .map(str::trim)
        .filter(|u| !u.is_empty());
    let auth_user_prefix = raw_auth_user.map(|u| format!("/u/{u}")).unwrap_or_default();

    let mut try_authed = cookie_opt.is_some();
    let prefix = if try_authed {
        auth_user_prefix.clone()
    } else {
        String::new()
    };
    let mut discovered_once = false;

    for _attempt in 0..4 {
        let cookie_arg = if try_authed { cookie_opt } else { None };
        let req_prefix = if try_authed { prefix.as_str() } else { "" };
        let req_au = if try_authed { raw_auth_user } else { None };
        let (status, body) = call_execute_query(client, req_prefix, req_au, &sig, cookie_arg).await?;

        if status == 401 && try_authed {
            // Never strip /u/<n> while keeping the same cookie jar — doing so would
            // silently authenticate against /u/0 and steal the primary account's tier.
            try_authed = false;
            auth_warning = Some(
                "Cookie Gemini expired atau tidak lengkap (HTTP 401). Model dibatasi ke mode anonim (Auto). Sync ulang cookie dari ekstensi Chrome."
                    .to_owned(),
            );
            continue;
        }

        if (status == 400 || status == 404) && !discovered_once {
            discovered_once = true;
            if let Ok((new_sig, new_bl)) = discover_bootstrap_query_signature(client).await {
                sig = new_sig;
                if new_bl.is_some() {
                    refreshed_bl = new_bl;
                }
                continue;
            }
        }

        if !(200..300).contains(&status) {
            return Err(GeminiError::Http {
                status,
                body: body.chars().take(200).collect(),
            });
        }

        let clean = strip_xssi_prefix(&body);
        let Ok(json_val) = serde_json::from_str::<Value>(clean) else {
            return Err(GeminiError::Transport(
                "Failed to parse executeQuery JSON response".to_owned(),
            ));
        };

        if extract_viewer_status(&json_val).is_none() && !discovered_once {
            discovered_once = true;
            if let Ok((new_sig, new_bl)) = discover_bootstrap_query_signature(client).await {
                sig = new_sig;
                if new_bl.is_some() {
                    refreshed_bl = new_bl;
                }
                continue;
            }
        }

        let mut cat = parse_viewer_status(&json_val, "live_account", &sig, refreshed_bl);
        if !try_authed || !cat.authenticated {
            cat.source = "anonymous_live".to_owned();
        }

        if try_authed && !cat.authenticated {
            auth_warning = Some(
                "Sesi Google tidak terautentikasi (UNAUTHENTICATED). Model dibatasi ke Auto. Sync ulang cookie dari ekstensi Chrome."
                    .to_owned(),
            );
        } else if try_authed && cat.authenticated {
            auth_warning = None;
        }

        return Ok((cat, auth_warning));
    }

    Err(GeminiError::Transport(
        "Exhausted attempts fetching account model catalog".to_owned(),
    ))
}

fn build_execute_query_url_with_vars(prefix: &str, sig: &str, vars_json: &str) -> String {
    let mut ser = form_urlencoded::Serializer::new(String::new());
    ser.append_pair("query_signature", sig);
    ser.append_pair("variables", vars_json);
    let qs = ser.finish();
    format!(
        "https://gemini.google.com{prefix}/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery?{qs}"
    )
}

async fn call_usage_execute_query(
    client: &Client,
    prefix: &str,
    account: &AccountSession,
    sig: &str,
) -> Result<(u16, String), GeminiError> {
    let vars_json = serde_json::json!({
        "includeUsageLimits": true,
        "g1Request": {
            "entrypoints": ["GEMINI_USAGE_SETTINGS_UPGRADE_BANNER"]
        },
        "workspaceRequest": {
            "recommendationsForSurfaceRequests": [
                {
                    "recommendationSurface": {
                        "rpOnramp": "GEMINI_CHAT_USAGE_LIMITS_UPSELL",
                        "version": "1"
                    },
                    "maxRecommendationCount": 1
                }
            ]
        }
    })
    .to_string();
    let url = build_execute_query_url_with_vars(prefix, sig, &vars_json);
    let mut req = client
        .get(&url)
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        )
        .header("Accept", "application/json")
        .header("Accept-Language", "en-US,en;q=0.9")
        .header("Referer", format!("https://gemini.google.com{prefix}/usage"))
        .header("Origin", "https://gemini.google.com")
        .header("X-Same-Domain", "1");

    let au = account
        .auth_user
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(u) = au {
        req = req.header("X-Goog-AuthUser", u);
    }
    let clean_c = crate::cookies::sanitize_gemini_cookie_str(&account.cookie_str);
    if !clean_c.is_empty() {
        req = req.header("Cookie", clean_c);
    }
    if let Some(auth_hdr) = crate::cookies::make_google_auth_header(
        account.sapisid.as_deref(),
        account.sapisid_1p.as_deref(),
        account.sapisid_3p.as_deref(),
        unix_now_secs(),
    ) {
        req = req.header("Authorization", auth_hdr);
    }

    let resp = req
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    let status = resp.status().as_u16();
    let body = resp
        .text()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    Ok((status, body))
}

pub fn parse_usage_quota_payload(raw_body: &str, synced_at: u64) -> Result<RealtimeUsageQuota, String> {
    let trimmed = raw_body.trim_start();
    let json_str = if let Some(rest) = trimmed.strip_prefix(")]}'") {
        rest.trim_start_matches(['\r', '\n'])
    } else {
        trimmed
    };
    let parsed: Value = serde_json::from_str(json_str).map_err(|e| format!("invalid usage JSON: {e}"))?;

    let entries: Vec<&Value> = match &parsed {
        Value::Array(arr) => arr.iter().collect(),
        Value::Object(_) => vec![&parsed],
        _ => return Err("unexpected usage payload root".to_owned()),
    };

    let mut subscription_tier: Option<String> = None;
    let mut five_hourly_pct: Option<u32> = None;
    let mut five_hourly_remaining: Option<String> = None;
    let mut five_hourly_resets_at: Option<String> = None;
    let mut weekly_pct: Option<u32> = None;
    let mut weekly_remaining: Option<String> = None;
    let mut weekly_resets_at: Option<String> = None;
    let mut found_usage_info = false;

    for entry in entries {
        if let Some(errs) = entry.get("errors").and_then(Value::as_array)
            && !errs.is_empty()
            && entry.get("data").map(Value::is_null).unwrap_or(true)
        {
            let msg = errs[0]
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("GraphQL validation error");
            return Err(format!("UsagePageQuery error: {msg}"));
        }

        let Some(uinfo) = entry
            .pointer("/data/viewer/if_can_see_usage_limits/rpcs/getUsageInfo")
        else {
            continue;
        };
        found_usage_info = true;

        if subscription_tier.is_none() {
            subscription_tier = uinfo
                .get("subscriptionTier")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }

        if let Some(pools) = uinfo.get("pools").and_then(Value::as_array) {
            for p in pools {
                let pool_type = p
                    .get("poolType")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                let pct = p
                    .get("percentageUsed")
                    .and_then(Value::as_f64)
                    .filter(|v| v.is_finite() && *v >= 0.0)
                    .map(|v| (v * 100.0).round().clamp(0.0, 999.0) as u32);
                let rem = p.get("remainingCredits").and_then(|v| match v {
                    Value::String(s) => Some(s.trim().to_owned()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                });
                let resets = p
                    .pointer("/gxu/windowRefreshesAt")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);

                match pool_type {
                    "GXU_FIVE_HOURLY" => {
                        if pct.is_some() {
                            five_hourly_pct = pct;
                        }
                        if rem.is_some() {
                            five_hourly_remaining = rem;
                        }
                        if resets.is_some() {
                            five_hourly_resets_at = resets;
                        }
                    }
                    "GXU_WEEKLY" => {
                        if pct.is_some() {
                            weekly_pct = pct;
                        }
                        if rem.is_some() {
                            weekly_remaining = rem;
                        }
                        if resets.is_some() {
                            weekly_resets_at = resets;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    if !found_usage_info {
        return Err("getUsageInfo missing in UsagePageQuery response".to_owned());
    }

    Ok(RealtimeUsageQuota {
        subscription_tier,
        five_hourly_pct,
        five_hourly_remaining,
        five_hourly_resets_at,
        weekly_pct,
        weekly_remaining,
        weekly_resets_at,
        synced_at,
        error: None,
    })
}

pub async fn discover_usage_query_signature(client: &Client) -> Result<String, GeminiError> {
    static ISLANDS_RE: OnceLock<Regex> = OnceLock::new();
    static USAGE_RE: OnceLock<Regex> = OnceLock::new();
    static SHARED_RE: OnceLock<Regex> = OnceLock::new();
    static SIG_RE: OnceLock<Regex> = OnceLock::new();

    let html = fetch_text(client, "https://gemini.google.com/app").await?;
    let islands_file = ISLANDS_RE
        .get_or_init(|| Regex::new(r"(islands-[A-Za-z0-9_\-]+\.js)").unwrap())
        .captures(&html)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| GeminiError::Transport("islands chunk not found in /app HTML".to_owned()))?;

    let base = "https://www.gstatic.com/bg3/boq-bard-web/islands/assets/";
    let islands_js = fetch_text(client, &format!("{base}{islands_file}")).await?;

    let usage_file = USAGE_RE
        .get_or_init(|| Regex::new(r"(usage-[A-Za-z0-9_\-]+\.js)").unwrap())
        .captures(&islands_js)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_owned())
        .ok_or_else(|| GeminiError::Transport("usage chunk not found in islands JS".to_owned()))?;

    let usage_js = fetch_text(client, &format!("{base}{usage_file}")).await?;
    let sig_re = SIG_RE.get_or_init(|| {
        Regex::new(r#"id\s*:\s*["'`]([^"'`]+)["'`][^}]{0,160}name\s*:\s*["'`]UsagePageQuery["'`]"#)
            .unwrap()
    });
    if let Some(m) = sig_re.captures(&usage_js).and_then(|c| c.get(1)) {
        return Ok(m.as_str().to_owned());
    }

    let shared_re =
        SHARED_RE.get_or_init(|| Regex::new(r"(shared-[A-Za-z0-9_\-]+\.js)").unwrap());
    let mut seen = HashSet::new();
    for cap in shared_re.captures_iter(&usage_js) {
        let Some(fname) = cap.get(1).map(|m| m.as_str()) else {
            continue;
        };
        if !seen.insert(fname.to_owned()) {
            continue;
        }
        if let Ok(js) = fetch_text(client, &format!("{base}{fname}")).await
            && let Some(m) = sig_re.captures(&js).and_then(|c| c.get(1))
        {
            return Ok(m.as_str().to_owned());
        }
    }

    Err(GeminiError::Transport(
        "UsagePageQuery id not found in usage/shared chunks".to_owned(),
    ))
}

pub async fn fetch_account_usage_quota(
    client: &Client,
    account: &AccountSession,
    cached_sig: Option<&str>,
) -> Result<RealtimeUsageQuota, GeminiError> {
    let now = unix_now_secs();
    let mut sig = cached_sig
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_USAGE_QUERY_SIG)
        .to_owned();
    let prefix = account
        .auth_user
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .map(|u| format!("/u/{u}"))
        .unwrap_or_default();

    let (status, body) = call_usage_execute_query(client, &prefix, account, &sig).await?;
    if status == 400 || status == 404 {
        if let Ok(new_sig) = discover_usage_query_signature(client).await
            && !new_sig.trim().is_empty()
        {
            sig = new_sig;
            let (retry_status, retry_body) =
                call_usage_execute_query(client, &prefix, account, &sig).await?;
            if retry_status != 200 {
                return Err(GeminiError::Http {
                    status: retry_status,
                    body: retry_body.chars().take(200).collect(),
                });
            }
            return parse_usage_quota_payload(&retry_body, now).map_err(GeminiError::Transport);
        }
        return Err(GeminiError::Http {
            status,
            body: body.chars().take(200).collect(),
        });
    }

    if status != 200 {
        return Err(GeminiError::Http {
            status,
            body: body.chars().take(200).collect(),
        });
    }

    parse_usage_quota_payload(&body, now).map_err(GeminiError::Transport)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_cfg(
        cat: &str,
        title: &str,
        picker: &str,
        upsell: bool,
        disabled: bool,
        thinks: Vec<(&str, &str, bool)>,
    ) -> Value {
        let tlc: Vec<Value> = thinks
            .into_iter()
            .map(|(lvl, lbl, dis)| {
                json!({
                    "thinkingLevel": lvl,
                    "title": lbl,
                    "description": "",
                    "isDisabled": dis,
                    "routingVariantId": null
                })
            })
            .collect();
        json!({
            "hosts": [],
            "implicitThinkingLevel": "THINKING_LEVEL_STANDARD",
            "modeConfig": {
                "id": "",
                "modeCategory": cat,
                "modeVariantId": null,
                "title": title,
                "titleForPicker": picker,
                "description": title,
                "isDisabled": disabled,
                "upsellConfig": if upsell { json!({"_isPresent": true}) } else { Value::Null }
            },
            "thinkingLevelConfigs": tlc
        })
    }

    #[test]
    fn test_parse_pro_account_unlocks_3_and_locks_carbon() {
        let payload = json!({
            "data": {
                "viewer": {
                    "status": {
                        "accountAttributes": {"isTier1ConsumerAccount": true},
                        "featureGates": {"canUseTierNeonQuota": true},
                        "geminiModePolicy": {
                            "configs": [
                                make_cfg("MODE_CATEGORY_FLASH_LITE", "Auto", "Auto", false, false, vec![]),
                                make_cfg("MODE_CATEGORY_FAST", "4 Hydrogen", "Everyday help", false, false, vec![]),
                                make_cfg("MODE_CATEGORY_PRO", "4 Neon", "Deeper analysis", false, false, vec![
                                    ("THINKING_LEVEL_STANDARD", "Low", false),
                                    ("THINKING_LEVEL_MEDIUM", "Medium", false),
                                    ("THINKING_LEVEL_EXTENDED", "High", false)
                                ]),
                                make_cfg("MODE_CATEGORY_ULTRA", "4 Carbon", "Code & complex work", true, false, vec![])
                            ]
                        },
                        "bardModeConfigs": [
                            {"id": "8c46e95b1a07cecc", "modeCategory": "MODE_CATEGORY_FLASH_LITE", "title": "Auto"},
                            {"id": "56fdd199312815e2", "modeCategory": "MODE_CATEGORY_FAST", "title": "4 Hydrogen"},
                            {"id": "e6fa609c3fa255c0", "modeCategory": "MODE_CATEGORY_PRO", "title": "Neon"}
                        ]
                    }
                }
            }
        });
        let cat = parse_viewer_status(&payload, "live_account", DEFAULT_BOOTSTRAP_QUERY_SIG, None);
        assert!(cat.authenticated);
        assert_eq!(cat.tier, "pro");
        let ids: Vec<&str> = cat.available_models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["gemini-auto", "gemini-4-hydrogen", "gemini-4-neon"]);
        assert_eq!(cat.available_models[0].bard_mode_id.as_deref(), Some("8c46e95b1a07cecc"));
        assert_eq!(cat.available_models[1].bard_mode_id.as_deref(), Some("56fdd199312815e2"));
        assert_eq!(cat.available_models[2].bard_mode_id.as_deref(), Some("e6fa609c3fa255c0"));
        assert_eq!(cat.locked_models.len(), 1);
        assert_eq!(cat.locked_models[0].id, "gemini-4-carbon");
        assert!(cat.locked_models[0].upsell);
        assert!(cat.available_models[2].supports_thinking_level);
        assert_eq!(cat.available_models[2].thinking_options.len(), 3);
    }

    #[test]
    fn test_parse_plus_and_free_accounts() {
        let plus = json!({
            "accountAttributes": {},
            "featureGates": {"canUseTierHeliumQuota": true},
            "geminiModePolicy": {
                "configs": [
                    make_cfg("MODE_CATEGORY_FLASH_LITE", "Auto", "Auto", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_FAST", "4 Hydrogen", "Everyday help", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_PRO", "4 Neon", "Deeper analysis", true, false, vec![]),
                    make_cfg("MODE_CATEGORY_ULTRA", "4 Carbon", "Code & complex work", true, false, vec![])
                ]
            }
        });
        let c_plus = parse_viewer_status(&plus, "live_account", DEFAULT_BOOTSTRAP_QUERY_SIG, None);
        assert_eq!(c_plus.tier, "plus");
        assert_eq!(c_plus.available_models.len(), 2);
        assert_eq!(c_plus.locked_models.len(), 2);

        let free = json!({
            "accountAttributes": {},
            "featureGates": {},
            "geminiModePolicy": {
                "configs": [
                    make_cfg("MODE_CATEGORY_FLASH_LITE", "Auto", "Auto", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_FAST", "4 Hydrogen", "Everyday help", true, false, vec![])
                ]
            }
        });
        let c_free = parse_viewer_status(&free, "live_account", DEFAULT_BOOTSTRAP_QUERY_SIG, None);
        assert_eq!(c_free.tier, "free");
        assert_eq!(c_free.available_models.len(), 1);
        assert_eq!(c_free.available_models[0].id, "gemini-auto");
    }

    #[test]
    fn test_parse_anonymous_unauthenticated_filters_skeleton_configs() {
        let anon = json!([{
            "data": {
                "viewer": {
                    "status": {
                        "rejectionReason": "UNAUTHENTICATED",
                        "accountAttributes": {"isTier1ConsumerAccount": false},
                        "geminiModePolicy": {
                            "configs": [
                                make_cfg("MODE_CATEGORY_FLASH_LITE", "Auto", "Auto", false, false, vec![]),
                                make_cfg("MODE_CATEGORY_FAST", "4 Hydrogen", "Everyday help", false, false, vec![]),
                                make_cfg("MODE_CATEGORY_PRO", "Neon", "Deeper analysis", false, false, vec![]),
                                make_cfg("MODE_CATEGORY_ULTRA", "Carbon", "Code & complex work", false, false, vec![])
                            ]
                        },
                        "bardModeConfigs": [
                            {"id": "cf41b0e0dd7d53e5", "modeCategory": "MODE_CATEGORY_FLASH_LITE", "title": "Auto", "titleForPicker": "Auto"}
                        ]
                    }
                }
            }
        }]);
        let cat = parse_viewer_status(&anon, "anonymous_live", DEFAULT_BOOTSTRAP_QUERY_SIG, None);
        assert!(!cat.authenticated);
        assert_eq!(cat.tier, "anonymous");
        assert_eq!(cat.available_models.len(), 1);
        assert_eq!(cat.available_models[0].id, "gemini-auto");
    }

    #[test]
    fn test_parse_ultra_and_future_model_slug_and_drift_fallback() {
        let ultra = json!({
            "accountAttributes": {"isTier2ConsumerAccount": true},
            "geminiModePolicy": {
                "configs": [
                    make_cfg("MODE_CATEGORY_FLASH_LITE", "Auto", "Auto", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_FAST", "4 Hydrogen", "Everyday help", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_PRO", "4 Neon", "Deeper analysis", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_ULTRA", "4 Carbon", "Code & complex work", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_THINKING", "5 Quantum", "Experimental", false, false, vec![])
                ]
            }
        });
        let cat = parse_viewer_status(&ultra, "live_account", DEFAULT_BOOTSTRAP_QUERY_SIG, None);
        assert_eq!(cat.tier, "ultra");
        assert_eq!(cat.available_models.len(), 5);
        assert_eq!(cat.available_models[4].id, "gemini-5-quantum");

        let broken = json!({"unexpected": true});
        let drift = parse_viewer_status(&broken, "live_account", DEFAULT_BOOTSTRAP_QUERY_SIG, None);
        assert!(!drift.schema_warnings.is_empty());
        assert_eq!(drift.available_models.len(), 1);
        assert_eq!(drift.available_models[0].id, "gemini-auto");
    }

    #[test]
    fn test_localized_otomatis_maps_to_gemini_auto_and_replace_all_clears_ghosts() {
        let id_locale = json!({
            "accountAttributes": {"isTier1ConsumerAccount": true},
            "geminiModePolicy": {
                "configs": [
                    make_cfg("MODE_CATEGORY_FLASH_LITE", "Otomatis", "Otomatis", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_FAST", "4 Hydrogen", "Bantuan sehari-hari", false, false, vec![]),
                    make_cfg("MODE_CATEGORY_PRO", "Neon", "Analisis lebih dalam", false, false, vec![])
                ]
            }
        });
        let cat = parse_viewer_status(&id_locale, "live_account", DEFAULT_BOOTSTRAP_QUERY_SIG, None);
        assert_eq!(cat.tier, "pro");
        assert!(cat.available_models.iter().any(|m| m.id == "gemini-auto"));
        assert!(!cat.available_models.iter().any(|m| m.id == "gemini-otomatis"));

        let store = ModelCatalogStore::new(AccountCatalog::minimal_fallback());
        store.update_for_account("acc-1", cat);
        assert_eq!(store.snapshot().tier, "pro");

        // Replacing with an empty map must reset aggregate back to minimal_fallback (no ghost Pro tier)
        store.replace_all_accounts(HashMap::new());
        let reset = store.snapshot();
        assert_eq!(reset.tier, "fallback");
        assert!(!reset.authenticated);
    }

    #[test]
    fn test_parse_usage_quota_payload_gxu_pools() {
        let raw = r#")]}'
[
  {
    "data": {
      "viewer": {
        "if_can_see_usage_limits": {
          "rpcs": {
            "getUsageInfo": {
              "subscriptionTier": "TIER1",
              "pools": [
                {
                  "poolType": "GXU_FIVE_HOURLY",
                  "percentageUsed": 0.95,
                  "remainingCredits": "117",
                  "gxu": { "windowRefreshesAt": "2026-12-12T19:29:20.965444Z" }
                },
                {
                  "poolType": "GXU_WEEKLY",
                  "percentageUsed": 0.18655553,
                  "remainingCredits": "39357",
                  "gxu": { "windowRefreshesAt": "2026-12-17T06:29:20.965494Z" }
                }
              ]
            }
          }
        }
      }
    }
  }
]"#;
        let q = parse_usage_quota_payload(raw, 1797114000).expect("valid quota payload");
        assert_eq!(q.subscription_tier.as_deref(), Some("TIER1"));
        assert_eq!(q.five_hourly_pct, Some(95));
        assert_eq!(q.five_hourly_remaining.as_deref(), Some("117"));
        assert_eq!(
            q.five_hourly_resets_at.as_deref(),
            Some("2026-12-12T19:29:20.965444Z")
        );
        assert_eq!(q.weekly_pct, Some(19));
        assert_eq!(q.weekly_remaining.as_deref(), Some("39357"));
        assert_eq!(q.max_pct(), Some(95));
        assert!(!q.is_stale(1797114030));
        assert!(q.is_stale(1797114060));
    }
}
