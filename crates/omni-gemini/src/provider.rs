use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

static DIRECT_H2_COOLDOWN_UNTIL: AtomicU64 = AtomicU64::new(0);
static GGRAPH_NUDGE_COOLDOWN_UNTIL: AtomicU64 = AtomicU64::new(0);
const GGRAPH_NUDGE_COOLDOWN_SECS: u64 = 1800;

use futures_util::StreamExt;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::catalog::{AccountCatalog, ModelCatalogStore, fetch_account_catalog};
use crate::cdp_renew::{CdpRenewalManager, DEFAULT_CDP_HEADLESS_TIMEOUT_SECS};
use crate::cdp_transport::{
    NativeBrowserEngine, NativeStreamRequest, NativeWebChannelRequest, WebChannelStreamParser,
};
use crate::cookies::{
    AccountPool, AccountSession, PageTokens, RoutingStrategy, make_google_auth_header,
    pick_fingerprint, unix_now_secs,
};
use crate::extension_relay::{ExtensionRelayHub, RelayChunkEvent, RelayJobRequest};
use crate::graphql_chat::{
    DEFAULT_CHAT_SUB_SIG, ResolvedTelemetry, execute_graphql_chat_detailed, is_canned_gemini_error,
};
use crate::header_525001261::BardAppMetadata;
use crate::models::{
    mode_id_to_category_name, resolve_model_with_catalog, think_mode_to_level_name,
};
use crate::multimodal::fetch_page_tokens;
use crate::protocol::{
    ConversationCursor, GeminiError, WrbStreamParser, build_stream_generate_body,
    build_stream_generate_url, build_task_generate_body, build_task_generate_url,
};
use crate::web_providers::{ClaudeWireRequest, MuseWireRequest, OpenAiWireRequest, WebProviderEngine};

const STREAM_STALL_TIMEOUT: Duration = Duration::from_secs(35);

/// Computes `(no_progress_timeout, no_output_cap)` for WebChannel streaming:
/// - `no_progress_timeout`: max silence without ANY new thought/text/image/card delta
///   (empty WebChannel `noop` keepalives NEVER reset this timer!).
/// - `no_output_cap`: hard cap on total time spent thinking/analyzing with zero visible
///   text or image output so endless "Analyzing..." / "Reading..." loops always fail fast
///   into automatic recovery instead of hanging for 5+ minutes.
pub(crate) fn webchannel_watchdog_timeouts(
    task_mode: bool,
    is_mcp_or_confirm: bool,
    is_pro_or_ultra: bool,
    is_thinking_mode: bool,
) -> (Duration, Duration) {
    let no_progress = if task_mode || is_mcp_or_confirm {
        Duration::from_secs(120)
    } else if is_pro_or_ultra {
        Duration::from_secs(105)
    } else if is_thinking_mode {
        Duration::from_secs(90)
    } else {
        Duration::from_secs(60)
    };
    let no_output_cap = if task_mode || is_mcp_or_confirm || is_pro_or_ultra {
        Duration::from_secs(180)
    } else if is_thinking_mode {
        Duration::from_secs(135)
    } else {
        Duration::from_secs(90)
    };
    (no_progress, no_output_cap)
}

pub(crate) fn should_refresh_progress(
    has_thought: bool,
    has_text: bool,
    has_image: bool,
    has_card: bool,
) -> bool {
    has_thought || has_text || has_image || has_card
}

pub(crate) fn next_webchannel_stall_deadline(
    last_real_progress: Instant,
    attempt_start: Instant,
    frames_seen: usize,
    emitted_any: bool,
    zero_frame_timeout: Duration,
    no_progress_timeout: Duration,
    no_output_cap: Duration,
) -> Instant {
    let progress_deadline = last_real_progress
        + if frames_seen > 0 || emitted_any {
            no_progress_timeout
        } else {
            zero_frame_timeout
        };
    if !emitted_any {
        let cap_deadline = attempt_start + no_output_cap;
        progress_deadline.min(cap_deadline)
    } else {
        progress_deadline
    }
}

#[derive(Debug, Clone)]
pub enum StreamEvent {
    Delta(String),
    Thought(String),
    Image(crate::types::GeneratedImage),
    ConfirmationCard(crate::types::ConfirmationCard),
    Heartbeat,
    Cursor(ConversationCursor),
    Telemetry(ResolvedTelemetry),
    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageEventRecord {
    pub ts: i64,
    pub account_id: String,
    pub account_label: String,
    pub model_id: String,
    pub thinking_level: Option<String>,
    pub status_code: u16,
    pub latency_ms: u64,
    pub chars_in: usize,
    pub chars_out: usize,
    pub error_kind: Option<String>,
    pub cooldown_until: Option<i64>,
}

pub type UsageEventHook = Arc<dyn Fn(UsageEventRecord) + Send + Sync>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenerationRequest {
    pub model: String,
    pub prompt: String,
    pub file_refs: Vec<String>,
    pub temporary_chats: bool,
    pub cursor: Option<ConversationCursor>,
    pub emit_heartbeats: bool,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub mcp_connector_name: Option<String>,
    #[serde(default)]
    pub is_confirmation_response: bool,
}

#[derive(Debug, Clone)]
pub struct OpenAiCompatConfig {
    pub name: String,
    pub base_url: String,
    pub api_key: String,
    pub default_model: String,
}

#[derive(Debug, Clone)]
pub struct GeminiOfficialConfig {
    pub api_key: String,
    pub base_url: String,
}

pub type CookiePersistHook = Arc<dyn Fn(&str, &str) + Send + Sync>;

#[derive(Debug, Clone)]
pub struct WebChannelPolicy {
    pub oxygen_first_chat: bool,
    pub disable_consumer_memory: bool,
    pub interface_locale: String,
    pub coding_gem_id: Option<String>,
    pub disable_builtin_tools: bool,
}

impl Default for WebChannelPolicy {
    fn default() -> Self {
        Self {
            oxygen_first_chat: true,
            disable_consumer_memory: true,
            interface_locale: "en".to_owned(),
            coding_gem_id: None,
            disable_builtin_tools: false,
        }
    }
}

/// Builds the ordered WebChannel transport attempts `(thinking_level, think_num, feature_mode)`
/// without silently downgrading explicit High/Medium thinking levels to Low (`STANDARD`).
/// Opt-in `allow_thinking_stepdown` (`GEMINI_OMNI_ALLOW_THINKING_STEPDOWN=1`) appends a last-resort
/// `THINKING_LEVEL_STANDARD` attempt only after both OXYGEN and GGRAPH fail at the requested level.
pub(crate) fn build_webchannel_attempts_with_stepdown(
    task_mode: bool,
    is_mcp_or_confirm: bool,
    initial_wc_thinking: &str,
    think_num: i64,
    ggraph_on_cooldown: bool,
    policy: &WebChannelPolicy,
    allow_thinking_stepdown: bool,
) -> Vec<(String, i64, Option<String>)> {
    if task_mode {
        // Gemini Web Task Mode (`MODE_PICKER_HOST_REMY`) enforces `THINKING_LEVEL_STANDARD` server-side.
        return vec![(
            "THINKING_LEVEL_STANDARD".to_owned(),
            1,
            Some("FEATURE_MODE_REMY".to_owned()),
        )];
    }
    if is_mcp_or_confirm {
        return vec![(initial_wc_thinking.to_owned(), think_num, None)];
    }
    let has_ggraph_only_feature = policy
        .coding_gem_id
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        || policy.disable_builtin_tools;
    let mut attempts = if has_ggraph_only_feature {
        vec![
            (initial_wc_thinking.to_owned(), think_num, None),
            (
                initial_wc_thinking.to_owned(),
                think_num,
                Some("FEATURE_MODE_REMY".to_owned()),
            ),
        ]
    } else if policy.oxygen_first_chat || ggraph_on_cooldown {
        vec![
            (
                initial_wc_thinking.to_owned(),
                think_num,
                Some("FEATURE_MODE_REMY".to_owned()),
            ),
            (initial_wc_thinking.to_owned(), think_num, None),
        ]
    } else {
        vec![
            (initial_wc_thinking.to_owned(), think_num, None),
            (
                initial_wc_thinking.to_owned(),
                think_num,
                Some("FEATURE_MODE_REMY".to_owned()),
            ),
        ]
    };
    if allow_thinking_stepdown && initial_wc_thinking != "THINKING_LEVEL_STANDARD" {
        attempts.push((
            "THINKING_LEVEL_STANDARD".to_owned(),
            1,
            Some("FEATURE_MODE_REMY".to_owned()),
        ));
    }
    attempts
}

pub(crate) fn build_webchannel_attempts(
    task_mode: bool,
    is_mcp_or_confirm: bool,
    initial_wc_thinking: &str,
    think_num: i64,
    ggraph_on_cooldown: bool,
    policy: &WebChannelPolicy,
) -> Vec<(String, i64, Option<String>)> {
    build_webchannel_attempts_with_stepdown(
        task_mode,
        is_mcp_or_confirm,
        initial_wc_thinking,
        think_num,
        ggraph_on_cooldown,
        policy,
        false,
    )
}

pub struct GeminiWebClient {
    client: Client,
    pub pool: Arc<AccountPool>,
    pub catalog: Arc<ModelCatalogStore>,
    pub chat_sub_sig: RwLock<String>,
    pub last_telemetry: RwLock<Option<ResolvedTelemetry>>,
    pub routing: RwLock<(RoutingStrategy, Option<String>)>,
    pub webchannel_policy: RwLock<WebChannelPolicy>,
    pub usage_hook: RwLock<Option<UsageEventHook>>,
    pub cdp_renewer: RwLock<Option<Arc<CdpRenewalManager>>>,
    pub cookie_persist_hook: RwLock<Option<CookiePersistHook>>,
    pub extension_relay: RwLock<Option<Arc<ExtensionRelayHub>>>,
    pub native_engine: RwLock<Option<Arc<NativeBrowserEngine>>>,
    pub web_provider_engine: RwLock<Option<Arc<WebProviderEngine>>>,
    pub default_model: String,
    pub default_bl: String,
    pub default_xsrf: Option<String>,
    pub retry_attempts: u32,
    pub retry_delay_sec: u64,
    pub fingerprint_jitter_ms: u64,
}

impl GeminiWebClient {
    pub fn new(
        pool: Arc<AccountPool>,
        default_model: String,
        default_bl: String,
        default_xsrf: Option<String>,
        timeout_sec: u64,
    ) -> Result<Self, GeminiError> {
        Self::with_catalog(
            pool,
            Arc::new(ModelCatalogStore::new(AccountCatalog::minimal_fallback())),
            default_model,
            default_bl,
            default_xsrf,
            timeout_sec,
        )
    }

    pub fn with_catalog(
        pool: Arc<AccountPool>,
        catalog: Arc<ModelCatalogStore>,
        default_model: String,
        default_bl: String,
        default_xsrf: Option<String>,
        timeout_sec: u64,
    ) -> Result<Self, GeminiError> {
        let client = Client::builder()
            .timeout(Duration::from_secs(timeout_sec.max(10)))
            .pool_max_idle_per_host(8)
            .pool_idle_timeout(Duration::from_secs(90))
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(Some(Duration::from_secs(20)))
            .http2_keep_alive_while_idle(true)
            .tcp_nodelay(true)
            .build()
            .map_err(|e| GeminiError::Transport(e.to_string()))?;
        Ok(Self {
            client,
            pool,
            catalog,
            chat_sub_sig: RwLock::new(DEFAULT_CHAT_SUB_SIG.to_owned()),
            last_telemetry: RwLock::new(None),
            routing: RwLock::new((RoutingStrategy::PriorityFailover, None)),
            webchannel_policy: RwLock::new(WebChannelPolicy::default()),
            usage_hook: RwLock::new(None),
            cdp_renewer: RwLock::new(None),
            cookie_persist_hook: RwLock::new(None),
            extension_relay: RwLock::new(None),
            native_engine: RwLock::new(None),
            web_provider_engine: RwLock::new(None),
            default_model,
            default_bl,
            default_xsrf,
            retry_attempts: 3,
            retry_delay_sec: 2,
            fingerprint_jitter_ms: 0,
        })
    }

    pub fn set_routing(&self, strategy: RoutingStrategy, pinned_account_id: Option<String>) {
        if let Ok(mut g) = self.routing.write() {
            *g = (strategy, pinned_account_id);
        }
    }

    pub fn get_routing(&self) -> (RoutingStrategy, Option<String>) {
        self.routing
            .read()
            .map(|g| g.clone())
            .unwrap_or((RoutingStrategy::PriorityFailover, None))
    }

    pub fn set_webchannel_policy(&self, policy: WebChannelPolicy) {
        if let Ok(mut g) = self.webchannel_policy.write() {
            *g = policy;
        }
    }

    pub fn get_webchannel_policy(&self) -> WebChannelPolicy {
        self.webchannel_policy
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub fn set_usage_hook(&self, hook: UsageEventHook) {
        if let Ok(mut g) = self.usage_hook.write() {
            *g = Some(hook);
        }
    }

    pub fn set_cdp_renewer(&self, renewer: Arc<CdpRenewalManager>) {
        if let Ok(mut g) = self.cdp_renewer.write() {
            *g = Some(renewer);
        }
    }

    pub fn set_cookie_persist_hook(&self, hook: CookiePersistHook) {
        if let Ok(mut g) = self.cookie_persist_hook.write() {
            *g = Some(hook);
        }
    }

    pub fn set_extension_relay(&self, relay: Arc<ExtensionRelayHub>) {
        if let Ok(mut g) = self.extension_relay.write() {
            *g = Some(relay);
        }
    }

    pub fn set_native_engine(&self, engine: Arc<NativeBrowserEngine>) {
        if let Ok(mut g) = self.native_engine.write() {
            *g = Some(engine);
        }
    }

    pub fn set_web_provider_engine(&self, engine: Arc<WebProviderEngine>) {
        if let Ok(mut g) = self.web_provider_engine.write() {
            *g = Some(engine);
        }
    }

    fn detect_non_gemini_provider(&self, model: &str) -> Option<&'static str> {
        let low = model.trim().to_ascii_lowercase();
        if low.starts_with("muse-") || low == "muse" || low == "atlas" {
            return Some("muse");
        }
        if low.starts_with("claude-") || low == "claude" {
            return Some("claude");
        }
        if low.starts_with("gpt-")
            || low.starts_with("chatgpt-")
            || low.starts_with("o3")
            || low.starts_with("o4")
            || low == "openai-auto"
        {
            return Some("openai");
        }
        None
    }

    pub fn extension_relay_connected(&self) -> bool {
        self.extension_relay
            .read()
            .ok()
            .and_then(|g| g.as_ref().map(|r| r.is_connected()))
            .unwrap_or(false)
    }

    pub fn native_engine_has_profile(&self) -> bool {
        self.native_engine
            .read()
            .ok()
            .and_then(|g| g.as_ref().map(|e| e.has_any_bound_profile()))
            .unwrap_or(false)
    }

    pub fn select_account_id_for_model(
        &self,
        model: &str,
        requested_account_id: Option<&str>,
    ) -> Option<String> {
        if let Some(req_id) = requested_account_id
            && !req_id.trim().is_empty()
        {
            return Some(req_id.trim().to_owned());
        }
        if let Some(prov) = self.detect_non_gemini_provider(model) {
            return self
                .pool
                .acquire_for_provider(prov, None)
                .map(|lease| lease.session.id.clone());
        }
        let cat_snapshot = self.catalog.snapshot();
        let resolved = resolve_model_with_catalog(model, &self.default_model, Some(&cat_snapshot))
            .ok()?;
        let (strategy, pinned_id) = self.get_routing();
        let catalogs_map = self.catalog.all_account_catalogs();
        self.pool
            .acquire_for_request(
                &resolved.name,
                resolved.mode_id,
                None,
                strategy,
                pinned_id.as_deref(),
                Some(&catalogs_map),
                &[],
            )
            .map(|lease| lease.session.id.clone())
    }

    pub async fn upload_image(
        &self,
        account_id: Option<&str>,
        bytes: Vec<u8>,
        mime_type: &str,
    ) -> Result<String, GeminiError> {
        self.upload_file(account_id, bytes, mime_type, None).await
    }

    pub async fn upload_file(
        &self,
        account_id: Option<&str>,
        bytes: Vec<u8>,
        mime_type: &str,
        filename: Option<&str>,
    ) -> Result<String, GeminiError> {
        let account = account_id
            .and_then(|aid| self.pool.get_by_id(aid))
            .or_else(|| {
                self.pool
                    .list_sessions()
                    .into_iter()
                    .find(|a| a.enabled && a.status != "auth_error")
            });
        crate::multimodal::upload_file_scotty(
            &self.client,
            account.as_ref(),
            bytes,
            mime_type,
            filename,
        )
        .await
    }

    pub async fn sync_account_catalog_for(
        &self,
        account_id: &str,
    ) -> Result<(AccountCatalog, Option<String>), GeminiError> {
        let acc = self
            .pool
            .get_by_id(account_id)
            .ok_or_else(|| GeminiError::InvalidRequest(format!("account not found: {account_id}")))?;
        let cached_sig = self.catalog.query_signature();
        let now_epoch = unix_now_secs() as i64;

        // Prefer zero-401 same-origin sync via built-in NativeBrowserEngine when bound
        let native_opt = self.native_engine.read().ok().and_then(|g| g.clone());
        if let Some(ref native) = native_opt
            && let Some(profile_id) = native.resolve_profile_for_account(Some(account_id))
            && let Ok(sync_res) = native
                .sync_catalog_and_cookies(&profile_id, acc.auth_user.as_deref(), Some(&cached_sig))
                .await
        {
            if let Some(ref ck) = sync_res.cookies {
                self.pool.update_cookies_by_id(account_id, &ck.cookie_str);
                if let Some(persist) = self.cookie_persist_hook.read().ok().and_then(|g| g.clone()) {
                    persist(account_id, &ck.cookie_str);
                }
            }
            if sync_res.xsrf_token.is_some() || sync_res.gemini_bl.is_some() {
                self.pool.update_page_tokens_by_id(
                    account_id,
                    &PageTokens {
                        xsrf_token: sync_res.xsrf_token.clone(),
                        gemini_bl: sync_res.gemini_bl.clone(),
                        ..Default::default()
                    },
                );
            }
            if let Some(q) = sync_res.quota {
                self.pool.set_realtime_quota(account_id, q);
            }
            if let Some(cat) = sync_res.catalog {
                self.pool
                    .update_tier_and_sync(account_id, &cat.tier, cat.authenticated, now_epoch, None);
                if cat.authenticated || !self.catalog.all_account_catalogs().contains_key(account_id)
                {
                    self.catalog.update_for_account(account_id, cat.clone());
                }
                return Ok((cat, None));
            }
        }

        let (cat, warn) = fetch_account_catalog(&self.client, Some(&acc), Some(&cached_sig)).await?;
        if let Some(bl) = cat.gemini_bl.clone() {
            self.pool.update_page_tokens_by_id(
                account_id,
                &PageTokens {
                    gemini_bl: Some(bl),
                    ..Default::default()
                },
            );
        }
        self.pool.update_tier_and_sync(
            account_id,
            &cat.tier,
            cat.authenticated,
            now_epoch,
            warn.clone(),
        );
        if cat.authenticated || !self.catalog.all_account_catalogs().contains_key(account_id) {
            self.catalog.update_for_account(account_id, cat.clone());
        }
        if cat.authenticated
            && !acc.cookie_str.trim().is_empty()
            && let Ok(q) =
                crate::catalog::fetch_account_usage_quota(&self.client, &acc, None).await
        {
            self.pool.set_realtime_quota(account_id, q);
        }
        Ok((cat, warn))
    }

    pub async fn sync_account_usage_quota_native_only(
        &self,
        account_id: &str,
    ) -> Result<crate::catalog::RealtimeUsageQuota, String> {
        let acc = self
            .pool
            .get_by_id(account_id)
            .ok_or_else(|| format!("account not found: {account_id}"))?;
        let native = self
            .native_engine
            .read()
            .ok()
            .and_then(|g| g.clone())
            .ok_or_else(|| "native browser engine unavailable".to_owned())?;
        let profile_id = native
            .resolve_profile_for_account(Some(account_id))
            .ok_or_else(|| format!("no native profile bound for account {account_id}"))?;
        match native
            .fetch_usage_quota(&profile_id, acc.auth_user.as_deref(), None)
            .await
        {
            Ok(quota) => {
                self.pool.set_realtime_quota(account_id, quota.clone());
                Ok(quota)
            }
            Err(first_err) => {
                // Retry once with live-discovered UsagePageQuery signature if Google rotated it
                if let Ok(live_sig) = crate::catalog::discover_usage_query_signature(&self.client).await
                    && !live_sig.trim().is_empty()
                    && let Ok(quota) = native
                        .fetch_usage_quota(&profile_id, acc.auth_user.as_deref(), Some(&live_sig))
                        .await
                {
                    self.pool.set_realtime_quota(account_id, quota.clone());
                    return Ok(quota);
                }
                Err(first_err)
            }
        }
    }

    pub async fn sync_account_usage_quota_for(
        &self,
        account_id: &str,
    ) -> Result<crate::catalog::RealtimeUsageQuota, String> {
        if let Ok(quota) = self.sync_account_usage_quota_native_only(account_id).await {
            return Ok(quota);
        }
        let acc = self
            .pool
            .get_by_id(account_id)
            .ok_or_else(|| format!("account not found: {account_id}"))?;
        if acc.cookie_str.trim().is_empty() {
            return Err("account cookie is empty and native browser fetch failed".to_owned());
        }
        let quota = crate::catalog::fetch_account_usage_quota(&self.client, &acc, None)
            .await
            .map_err(|e| e.to_string())?;
        self.pool.set_realtime_quota(account_id, quota.clone());
        Ok(quota)
    }

    pub async fn sync_account_catalog(&self) -> AccountCatalog {
        let selected = self.pool.select();
        let acc_id = selected.as_ref().map(|(_, a)| a.id.clone());
        let acc_ref = selected.as_ref().map(|(_, a)| a);
        let cached_sig = self.catalog.query_signature();
        match fetch_account_catalog(&self.client, acc_ref, Some(&cached_sig)).await {
            Ok((cat, warn)) => {
                self.pool.set_auth_warning(warn.clone());
                let now_epoch = unix_now_secs() as i64;
                if let Some(ref id) = acc_id {
                    if let Some(bl) = cat.gemini_bl.clone() {
                        self.pool.update_page_tokens_by_id(
                            id,
                            &PageTokens {
                                gemini_bl: Some(bl),
                                ..Default::default()
                            },
                        );
                    }
                    self.pool.update_tier_and_sync(
                        id,
                        &cat.tier,
                        cat.authenticated,
                        now_epoch,
                        warn,
                    );
                    if cat.authenticated || !self.catalog.all_account_catalogs().contains_key(id) {
                        self.catalog.update_for_account(id, cat.clone());
                    }
                } else {
                    self.catalog.update(cat.clone());
                }
                cat
            }
            Err(e) => {
                let mut cur = self.catalog.snapshot();
                cur.schema_warnings
                    .push(format!("sync_account_catalog failed: {e}"));
                self.catalog.update(cur.clone());
                cur
            }
        }
    }

    pub async fn stream_generate(
        &self,
        req: GenerationRequest,
    ) -> Result<mpsc::Receiver<Result<StreamEvent, GeminiError>>, GeminiError> {
        if let Some(prov) = self.detect_non_gemini_provider(&req.model) {
            let engine = self
                .web_provider_engine
                .read()
                .ok()
                .and_then(|g| g.clone())
                .ok_or_else(|| GeminiError::Transport(format!("{prov} web provider engine tidak aktif")))?;
            let lease = self
                .pool
                .acquire_for_provider(prov, req.account_id.as_deref())
                .ok_or_else(|| GeminiError::Http {
                    status: 401,
                    body: format!(
                        "Belum ada akun {prov} aktif. Silakan klik '+ Tambah Akun' dan pilih provider {prov}."
                    ),
                })?;
            let profile_id = lease.session.id.clone();
            let (clean_model_raw, think_tag) = match req.model.trim().split_once("@think=") {
                Some((base, eff)) => (base.trim(), Some(eff.trim().to_ascii_lowercase())),
                None => (req.model.trim(), None),
            };
            let raw_rx = if prov == "openai" {
                let eff_model = if clean_model_raw.eq_ignore_ascii_case("openai-auto") {
                    "auto".to_owned()
                } else {
                    clean_model_raw.to_owned()
                };
                engine
                    .stream_openai(
                        &profile_id,
                        OpenAiWireRequest {
                            model: eff_model,
                            prompt: req.prompt.clone(),
                            thinking_effort: None,
                            conversation_id: req.cursor.as_ref().map(|c| c.conversation_id.clone()),
                            parent_message_id: req
                                .cursor
                                .as_ref()
                                .map(|c| c.response_id.clone())
                                .filter(|s| !s.is_empty()),
                            temporary_chat: req.temporary_chats,
                        },
                    )
                    .await
                    .map_err(GeminiError::Transport)?
            } else if prov == "claude" {
                let (base_model, suffix_effort) = if let Some(m) = clean_model_raw.strip_suffix("-max") {
                    (m.to_owned(), Some("max"))
                } else if let Some(m) = clean_model_raw.strip_suffix("-extra") {
                    (m.to_owned(), Some("extra"))
                } else if let Some(m) = clean_model_raw.strip_suffix("-high") {
                    (m.to_owned(), Some("high"))
                } else if let Some(m) = clean_model_raw.strip_suffix("-medium") {
                    (m.to_owned(), Some("medium"))
                } else if let Some(m) = clean_model_raw.strip_suffix("-low") {
                    (m.to_owned(), Some("low"))
                } else if clean_model_raw.eq_ignore_ascii_case("claude") {
                    ("claude-sonnet-5-6".to_owned(), None)
                } else {
                    (clean_model_raw.to_owned(), None)
                };
                let effort = suffix_effort
                    .map(str::to_owned)
                    .or_else(|| {
                        think_tag.as_deref().map(|t| match t {
                            "minimal" | "low" => "low".to_owned(),
                            "medium" | "standard" => "medium".to_owned(),
                            "high" | "extended" => "high".to_owned(),
                            "extra" => "extra".to_owned(),
                            "xhigh" | "max" => "max".to_owned(),
                            _ => "medium".to_owned(),
                        })
                    })
                    .unwrap_or_else(|| "medium".to_owned());
                engine
                    .stream_claude(
                        &profile_id,
                        ClaudeWireRequest {
                            model: base_model,
                            prompt: req.prompt.clone(),
                            effort,
                            conversation_id: req.cursor.as_ref().map(|c| c.conversation_id.clone()),
                            temporary_chat: req.temporary_chats,
                        },
                    )
                    .await
                    .map_err(GeminiError::Transport)?
            } else {
                engine
                    .stream_muse(
                        &profile_id,
                        MuseWireRequest {
                            prompt: req.prompt.clone(),
                            new_side_chat: req.cursor.is_none(),
                        },
                    )
                    .await
                    .map_err(GeminiError::Transport)?
            };
            let (tx, rx) = mpsc::channel(64);
            tokio::spawn(async move {
                let _lease = lease;
                let mut raw_rx = raw_rx;
                while let Some(item) = raw_rx.recv().await {
                    let mapped = item.map_err(GeminiError::Transport);
                    if tx.send(mapped).await.is_err() {
                        break;
                    }
                }
            });
            return Ok(rx);
        }

        let cat_snapshot = self.catalog.snapshot();
        let resolved =
            resolve_model_with_catalog(&req.model, &self.default_model, Some(&cat_snapshot))
                .map_err(|e| GeminiError::InvalidRequest(e.to_string()))?;
        let (tx, rx) = mpsc::channel(64);

        let client = self.client.clone();
        let pool = Arc::clone(&self.pool);
        let catalog = Arc::clone(&self.catalog);
        let default_bl = self.default_bl.clone();
        let default_xsrf = self.default_xsrf.clone();
        let retries = self.retry_attempts.max(1);
        let retry_delay = self.retry_delay_sec;
        let jitter_ms = self.fingerprint_jitter_ms;
        let cached_sub_sig = self.chat_sub_sig.read().expect("chat_sub_sig").clone();
        let (strategy, pinned_id) = self.get_routing();
        let usage_hook = self.usage_hook.read().ok().and_then(|g| g.clone());
        let cdp_renewer = self.cdp_renewer.read().ok().and_then(|g| g.clone());
        let cookie_persist_hook = self.cookie_persist_hook.read().ok().and_then(|g| g.clone());
        let extension_relay = self.extension_relay.read().ok().and_then(|g| g.clone());
        let native_engine = self.native_engine.read().ok().and_then(|g| g.clone());
        let requested_model_str = req.model.clone();
        let requested_account_id = req.account_id.clone();
        let requested_session_id = req
            .session_id
            .clone()
            .or_else(|| req.cursor.as_ref().map(|c| c.conversation_id.clone()));
        let chars_in = req.prompt.chars().count();
        let thinking_label = Some(resolved.thinking_level_name.clone());

        let emit_usage = move |hook: &Option<UsageEventHook>,
                               acc: Option<&AccountSession>,
                               model_id: &str,
                               think: Option<String>,
                               status_code: u16,
                               latency_ms: u64,
                               c_in: usize,
                               c_out: usize,
                               error_kind: Option<String>,
                               cooldown_until: Option<i64>| {
            if let Some(h) = hook {
                let (aid, alabel) = match acc {
                    Some(a) => (a.id.clone(), a.label.clone()),
                    None => ("anonymous".to_owned(), "Anonymous".to_owned()),
                };
                h(UsageEventRecord {
                    ts: unix_now_secs() as i64,
                    account_id: aid,
                    account_label: alabel,
                    model_id: model_id.to_owned(),
                    thinking_level: think,
                    status_code,
                    latency_ms,
                    chars_in: c_in,
                    chars_out: c_out,
                    error_kind,
                    cooldown_until,
                });
            }
        };

        let wc_policy = self.get_webchannel_policy();
        tokio::spawn(async move {
            let mut excluded_ids: Vec<String> = Vec::new();
            let mut cdp_renewed_ids: Vec<String> = Vec::new();
            let mut rotated_ids: Vec<String> = Vec::new();
            let catalogs_map = catalog.all_account_catalogs();

            // Tier 0 Direct HTTP/2 Fast-Path (opt-in via GEMINI_OMNI_DIRECT_HTTP2_FASTPATH=1)
            // Kept opt-in by default because Google Web GraphQL frequently stalls/rejects non-browser
            // TLS clients; Warm Chromium CDP (Tier 1) has zero-penalty immediate dispatch.
            let direct_h2_enabled = std::env::var("GEMINI_OMNI_DIRECT_HTTP2_FASTPATH")
                .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on"))
                .unwrap_or(false);
            if direct_h2_enabled
                && req.file_refs.is_empty()
                && !matches!(resolved.mode_id, 3 | 8)
                && crate::protocol::loopback_upstream_override().is_none()
                && unix_now_secs() >= DIRECT_H2_COOLDOWN_UNTIL.load(Ordering::Relaxed)
            {
                if let Some(h2_lease) = pool.acquire_for_request(
                    &resolved.name,
                    resolved.mode_id,
                    requested_account_id.as_deref(),
                    strategy,
                    pinned_id.as_deref(),
                    Some(&catalogs_map),
                    &excluded_ids,
                ) && !h2_lease.session.cookie_str.trim().is_empty()
                {
                    let acc = h2_lease.session.clone();
                    let acc_resolved = catalogs_map
                        .get(&acc.id)
                        .and_then(|c| {
                            resolve_model_with_catalog(&requested_model_str, &resolved.name, Some(c))
                                .ok()
                        })
                        .unwrap_or_else(|| resolved.clone());
                    let bl_for_h2 = acc.gemini_bl.clone().unwrap_or_else(|| default_bl.clone());
                    let t0 = Instant::now();
                    match tokio::time::timeout(
                        Duration::from_secs(20),
                        execute_graphql_chat_detailed(
                            &client,
                            &acc,
                            &req.prompt,
                            &acc_resolved,
                            req.temporary_chats,
                            req.cursor.as_ref(),
                            &bl_for_h2,
                            &cached_sub_sig,
                        ),
                    )
                    .await
                    {
                        Ok(Ok(out))
                            if !is_canned_gemini_error(&out.text)
                                && (!out.text.trim().is_empty() || !out.images.is_empty()) =>
                        {
                            let ms = t0.elapsed().as_millis() as u64;
                            pool.record_success(&acc.id, unix_now_secs() as i64);
                            pool.set_auth_warning(None);
                            emit_usage(
                                &usage_hook,
                                Some(&acc),
                                &acc_resolved.name,
                                thinking_label.clone(),
                                200,
                                ms,
                                chars_in,
                                out.text.chars().count(),
                                None,
                                None,
                            );
                            let mut tel = out.telemetry;
                            tel.requested_model = requested_model_str.clone();
                            tel.transport = "direct_http2".to_owned();
                            let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                            if let Some(th) = out.thought
                                && !th.trim().is_empty()
                            {
                                let _ = tx.send(Ok(StreamEvent::Thought(th))).await;
                            }
                            for img in out.images {
                                let _ = tx.send(Ok(StreamEvent::Image(img))).await;
                            }
                            if !out.text.is_empty() {
                                let _ = tx.send(Ok(StreamEvent::Delta(out.text))).await;
                            }
                            if let Some(c) = out.cursor {
                                let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                            }
                            let _ = tx.send(Ok(StreamEvent::Done)).await;
                            return;
                        }
                        _ => {
                            // Trip 10-minute circuit breaker and fall through seamlessly to Tier 1 Warm CDP
                            DIRECT_H2_COOLDOWN_UNTIL
                                .store(unix_now_secs() + 600, Ordering::Relaxed);
                        }
                    }
                }
            }

            // Tier 1 Primary Path: Built-in Persistent Warm NativeBrowserEngine (Zero Extension!).
            // Executes same-origin streaming fetch inside warm anti-throttled headless Chromium
            // over persistent multiplexed CDP WebSocket with real-time Thought + Delta streaming
            // and instant early-completion (saves 1.7-4s post-answer wait on every request).
            if crate::protocol::loopback_upstream_override().is_none()
                && let Some(ref native) = native_engine
                && native.is_available()
            {
                let native_lease = pool.acquire_for_relay(
                    &resolved.name,
                    resolved.mode_id,
                    requested_account_id.as_deref(),
                    strategy,
                    pinned_id.as_deref(),
                    Some(&catalogs_map),
                    &excluded_ids,
                );
                let native_acc = native_lease.as_ref().map(|l| l.session.clone());
                let native_profile = native
                    .resolve_profile_for_account(native_acc.as_ref().map(|a| a.id.as_str()));

                if let Some(profile_id) = native_profile {
                    let active_resolved = native_acc
                        .as_ref()
                        .and_then(|a| catalogs_map.get(&a.id))
                        .and_then(|c| {
                            resolve_model_with_catalog(&requested_model_str, &resolved.name, Some(c))
                                .ok()
                        })
                        .unwrap_or_else(|| resolved.clone());
                    // Strict 3-tier guard: Free -> Auto only, Plus -> up to Helium, Pro -> up to Neon.
                    if let Some(ref acc) = native_acc
                        && !crate::cookies::tier_allows_mode(
                            &acc.tier,
                            &active_resolved.name,
                            active_resolved.mode_id,
                        )
                    {
                        let _ = tx
                            .send(Err(GeminiError::Transport(format!(
                                "Model '{}' tidak diizinkan untuk akun tier '{}' (aturan: Free->Auto, Plus->Helium, Pro->Neon).",
                                active_resolved.name, acc.tier
                            ))))
                            .await;
                        return;
                    }
                    let t0 = Instant::now();
                    let bl = native_acc
                        .as_ref()
                        .and_then(|a| a.gemini_bl.clone())
                        .unwrap_or_else(|| default_bl.clone());
                    let xsrf = native_acc
                        .as_ref()
                        .and_then(|a| a.xsrf_token.clone())
                        .or_else(|| default_xsrf.clone());
                    let auth_user = native_acc
                        .as_ref()
                        .and_then(|a| a.auth_user.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    let reqid = unix_now_secs() % 1_000_000;
                    let (url, body) = if active_resolved.task_mode {
                        (
                            build_task_generate_url(auth_user.as_deref(), &bl, reqid),
                            build_task_generate_body(
                                &req.prompt,
                                &active_resolved,
                                &req.file_refs,
                                req.temporary_chats,
                                req.cursor.as_ref(),
                                xsrf.as_deref(),
                            ),
                        )
                    } else {
                        (
                            build_stream_generate_url(auth_user.as_deref(), &bl, reqid),
                            build_stream_generate_body(
                                &req.prompt,
                                &active_resolved,
                                &req.file_refs,
                                req.temporary_chats,
                                req.cursor.as_ref(),
                                xsrf.as_deref(),
                            ),
                        )
                    };
                    let bard_meta = BardAppMetadata {
                        mode_id: active_resolved.bard_mode_id.clone(),
                        mode_category: Some(active_resolved.mode_id),
                        thinking_level: Some(active_resolved.think_mode),
                        is_temporary_chat: req.temporary_chats,
                        gemini_bl: Some(bl.clone()),
                        mode_variant_id: active_resolved.mode_variant_id.clone(),
                        routing_variant_id: active_resolved.routing_variant_id.clone(),
                        locale: Some(wc_policy.interface_locale.clone()),
                    };
                    let jspb_header = bard_meta.encode_525001261_jspb();

                    // Tier 1A Primary Fast-Path: Gemini Web 2026 Native WebChannel (`executeGraphqlStream`)
                    // inside the warm Chromium tab (2-5s latency vs 30-75s legacy StreamGenerate).
                    // Supports both text-only and multimodal Scotty attachments (`query.attachments[].blob`)
                    // across OXYGEN (`FEATURE_MODE_REMY`) and standard GGRAPH attempts.
                    let wc_enabled = std::env::var("GEMINI_OMNI_WEBCHANNEL_FASTPATH")
                        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off"))
                        .unwrap_or(true);
                    let mut wc_attempted = false;
                    let mut wc_hit_canned = false;
                    let wc_attachments: Vec<crate::multimodal::WebChannelAttachment> = req
                        .file_refs
                        .iter()
                        .map(|r| crate::multimodal::lookup_webchannel_attachment(r))
                        .collect();
                    if wc_enabled
                        && let Some(ref acc) = native_acc
                        && let Some(auth_hdr) = crate::cookies::make_google_auth_header(
                            acc.sapisid.as_deref(),
                            acc.sapisid_1p.as_deref(),
                            acc.sapisid_3p.as_deref(),
                            unix_now_secs(),
                        )
                    {
                        let initial_wc_thinking = if active_resolved.task_mode {
                            "THINKING_LEVEL_STANDARD".to_owned()
                        } else {
                            active_resolved.thinking_level_name.clone()
                        };
                        let is_mcp_or_confirm =
                            req.mcp_connector_name.is_some() || req.is_confirmation_response;
                        let ggraph_on_cooldown =
                            unix_now_secs() < GGRAPH_NUDGE_COOLDOWN_UNTIL.load(Ordering::Relaxed);
                        let allow_thinking_stepdown = std::env::var("GEMINI_OMNI_ALLOW_THINKING_STEPDOWN")
                            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on"))
                            .unwrap_or(false);
                        let wc_attempts = build_webchannel_attempts_with_stepdown(
                            active_resolved.task_mode,
                            is_mcp_or_confirm,
                            &initial_wc_thinking,
                            active_resolved.think_mode,
                            ggraph_on_cooldown,
                            &wc_policy,
                            allow_thinking_stepdown,
                        );
                        let wc_attempts_has_oxygen_fallback = !active_resolved.task_mode
                            && !is_mcp_or_confirm
                            && wc_attempts.iter().any(|(_, _, fm)| fm.is_some());
                        let is_auto_model = active_resolved.name == "gemini-auto"
                            || active_resolved.mode_category_name == "MODE_CATEGORY_AUTO"
                            || active_resolved.mode_category_name == "MODE_CATEGORY_FLASH_LITE";
                        for (wc_thinking_level, wc_think_num, wc_feature_mode) in wc_attempts {
                            let attempt_start = Instant::now();
                            let is_ggraph_with_oxygen_fallback =
                                wc_feature_mode.is_none() && wc_attempts_has_oxygen_fallback;
                            wc_attempted = true;
                            let mut attempt_meta = bard_meta.clone();
                            attempt_meta.thinking_level = Some(wc_think_num);
                            let wc_req = NativeWebChannelRequest {
                                job_id: uuid::Uuid::new_v4().to_string(),
                                auth_user: auth_user.clone(),
                                auth_header: auth_hdr.clone(),
                                bin_525001261: attempt_meta.encode_525001261_bin(),
                                prompt: req.prompt.clone(),
                                mode_id: active_resolved.bard_mode_id.clone(),
                                mode_category: active_resolved.mode_category_name.clone(),
                                thinking_level: wc_thinking_level,
                                mode_variant_id: active_resolved.mode_variant_id.clone(),
                                routing_variant_id: active_resolved.routing_variant_id.clone(),
                                interface_locale: wc_policy.interface_locale.clone(),
                                disable_consumer_memory: wc_policy.disable_consumer_memory,
                                smart_model_selection: is_auto_model,
                                coding_gem_id: if wc_feature_mode.is_none() {
                                    wc_policy.coding_gem_id.clone()
                                } else {
                                    None
                                },
                                disable_builtin_tools: wc_feature_mode.is_none()
                                    && wc_policy.disable_builtin_tools,
                                temporary_chat: req.temporary_chats,
                                conversation_id: req.cursor.as_ref().map(|c| c.conversation_id.clone()),
                                parent_request_id: req.cursor.as_ref().map(|c| c.response_id.clone()),
                                parent_response_id: req.cursor.as_ref().map(|c| c.choice_id.clone()),
                                task_mode: active_resolved.task_mode,
                                feature_mode: wc_feature_mode.clone(),
                                mcp_connector_name: req.mcp_connector_name.clone(),
                                is_confirmation_response: req.is_confirmation_response,
                                persisted_query_id: cached_sub_sig.clone(),
                                model: active_resolved.name.clone(),
                                account_id: Some(acc.id.clone()),
                                attachments: wc_attachments.clone(),
                            };
                            if let Ok((mut chunk_rx, mut job_guard)) =
                                native.dispatch_webchannel(&profile_id, wc_req).await
                            {
                            let mut wc_parser = WebChannelStreamParser::new();
                            let mut chars_out: usize = 0;
                            let mut emitted_any = false;
                            let mut frames_seen: usize = 0;
                            let mut canned_hold_buf = String::new();
                            let mut ttft_ms: Option<u64> = None;
                            let mut hb_iv = tokio::time::interval(Duration::from_secs(2));
                            hb_iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                            let mut last_activity = Instant::now();
                            let is_thinking_mode = matches!(wc_think_num, 2 | 3 | 4);
                            let is_pro_or_ultra = matches!(active_resolved.mode_id, 3 | 8);
                            // Give Pro/Neon (mode 3/8) proper headroom on large AGY prompts based on the
                            // *current* attempt's `wc_think_num` (never killing Neon Low or retries at 15s).
                            // When trying non-task GGRAPH with an OXYGEN (`FEATURE_MODE_REMY`) failover
                            // queued right behind it, cap the zero-progress window to 18s so a silent
                            // GGRAPH pending/drop fails over quickly instead of blocking 90-120s.
                            let wc_zero_frame_timeout = if is_ggraph_with_oxygen_fallback {
                                Duration::from_secs(18)
                            } else if is_mcp_or_confirm {
                                Duration::from_secs(60)
                            } else if is_pro_or_ultra {
                                match wc_think_num {
                                    2 | 3 => Duration::from_secs(120),
                                    4 => Duration::from_secs(90),
                                    _ => Duration::from_secs(60),
                                }
                            } else if matches!(wc_think_num, 2 | 3) {
                                Duration::from_secs(75)
                            } else if wc_think_num == 4 {
                                Duration::from_secs(45)
                            } else {
                                Duration::from_secs(20)
                            };
                            let (wc_active_timeout, wc_no_output_cap) = webchannel_watchdog_timeouts(
                                active_resolved.task_mode,
                                is_mcp_or_confirm,
                                is_pro_or_ultra,
                                is_thinking_mode,
                            );
                            let mut fallback_to_streamgen = false;
                            let mut wc_ggraph_failover = false;

                            const CANNED_PREFIXES: &[&str] = &[
                                "i seem to be encountering an error",
                                "i'm having a hard time fulfilling your request",
                                "i encountered an error doing what you asked",
                                "something went wrong",
                                "looks like something went wrong",
                                "there was an error",
                                "i ran into a problem",
                                "i ran into an error",
                                "sorry, i",
                                "i'm sorry,",
                                "sepertinya ada masalah",
                                "ada masalah",
                                "maaf,",
                                "terjadi kesalahan",
                                "saya adalah model bahasa",
                                "saya tidak bisa membantu",
                                "saya hanya model bahasa",
                                "i'm just a language model",
                                "i am a language model",
                            ];
                            let might_be_canned = |s: &str| -> bool {
                                let low = s.trim_start().to_ascii_lowercase();
                                if low.is_empty() {
                                    return true;
                                }
                                if low.len() > 140 {
                                    return false;
                                }
                                CANNED_PREFIXES
                                    .iter()
                                    .any(|p| p.starts_with(&low) || low.starts_with(p))
                            };

                            loop {
                                let active_timeout = if frames_seen > 0 || emitted_any {
                                    wc_active_timeout
                                } else {
                                    wc_zero_frame_timeout
                                };
                                let stall_instant = next_webchannel_stall_deadline(
                                    last_activity,
                                    attempt_start,
                                    frames_seen,
                                    emitted_any,
                                    wc_zero_frame_timeout,
                                    wc_active_timeout,
                                    wc_no_output_cap,
                                );
                                let stall_deadline =
                                    tokio::time::Instant::from_std(stall_instant);
                                tokio::select! {
                                    _ = tokio::time::sleep_until(stall_deadline) => {
                                        if !emitted_any {
                                            if is_ggraph_with_oxygen_fallback {
                                                GGRAPH_NUDGE_COOLDOWN_UNTIL.store(
                                                    unix_now_secs() + GGRAPH_NUDGE_COOLDOWN_SECS,
                                                    Ordering::Relaxed,
                                                );
                                                wc_ggraph_failover = true;
                                            }
                                            fallback_to_streamgen = true;
                                            break;
                                        }
                                        let err = GeminiError::Transport(format!(
                                            "native webchannel stall watchdog triggered after {}s",
                                            active_timeout.as_secs()
                                        ));
                                        native.record_failure(&active_resolved.name, err.to_string());
                                        let _ = tx.send(Err(err)).await;
                                        return;
                                    }
                                    _ = hb_iv.tick(), if req.emit_heartbeats => {
                                        if tx.send(Ok(StreamEvent::Heartbeat)).await.is_err() {
                                            return;
                                        }
                                    }
                                    ev = chunk_rx.recv() => {
                                        match ev {
                                            Some(RelayChunkEvent::Chunk(payload_json)) => {
                                                // Empty chunk = WebChannel keepalive/noop from Google.
                                                // NEVER reset `last_activity` on empty keepalives so a hung
                                                // "Analyzing..." / "Thinking..." session cannot spin forever.
                                                if payload_json.is_empty() {
                                                    continue;
                                                }
                                                match wc_parser.push_payload_json(&payload_json) {
                                                    Ok(batch) => {
                                                        if should_refresh_progress(
                                                            !batch.thought_deltas.is_empty(),
                                                            !batch.text_deltas.is_empty(),
                                                            !batch.images.is_empty(),
                                                            batch.confirmation_card.is_some(),
                                                        ) {
                                                            frames_seen += 1;
                                                            last_activity = Instant::now();
                                                        }
                                                        if !emitted_any && wc_parser.signed_in_nudge_fallback {
                                                            if wc_feature_mode.is_none() && !active_resolved.task_mode {
                                                                GGRAPH_NUDGE_COOLDOWN_UNTIL.store(
                                                                    unix_now_secs() + GGRAPH_NUDGE_COOLDOWN_SECS,
                                                                    Ordering::Relaxed,
                                                                );
                                                            }
                                                            wc_hit_canned = true;
                                                            fallback_to_streamgen = true;
                                                            break;
                                                        }
                                                        for th in batch.thought_deltas {
                                                            if ttft_ms.is_none() {
                                                                ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                            }
                                                            if tx.send(Ok(StreamEvent::Thought(th))).await.is_err() {
                                                                return;
                                                            }
                                                        }
                                                        if let Some(card) = batch.confirmation_card {
                                                            let ms = t0.elapsed().as_millis() as u64;
                                                            job_guard.mark_completed();
                                                            drop(job_guard);
                                                            native.record_success(&active_resolved.name, ttft_ms.or(Some(ms)), ms);
                                                            pool.record_success(&acc.id, unix_now_secs() as i64);
                                                            if let Some(c) = wc_parser.last_cursor.take() {
                                                                let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                                            }
                                                            let _ = tx.send(Ok(StreamEvent::ConfirmationCard(card))).await;
                                                            let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                            return;
                                                        }
                                                        for img in batch.images {
                                                            if ttft_ms.is_none() {
                                                                ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                            }
                                                            emitted_any = true;
                                                            if tx.send(Ok(StreamEvent::Image(img))).await.is_err() {
                                                                return;
                                                            }
                                                        }
                                                        for d in batch.text_deltas {
                                                            if !emitted_any {
                                                                canned_hold_buf.push_str(&d);
                                                                if is_canned_gemini_error(&canned_hold_buf)
                                                                    || is_canned_gemini_error(wc_parser.full_text())
                                                                {
                                                                    if wc_feature_mode.is_none() && !active_resolved.task_mode {
                                                                        GGRAPH_NUDGE_COOLDOWN_UNTIL.store(
                                                                            unix_now_secs() + GGRAPH_NUDGE_COOLDOWN_SECS,
                                                                            Ordering::Relaxed,
                                                                        );
                                                                    }
                                                                    wc_hit_canned = true;
                                                                    fallback_to_streamgen = true;
                                                                    break;
                                                                }
                                                                if !batch.is_final && might_be_canned(&canned_hold_buf) {
                                                                    continue;
                                                                }
                                                                let to_emit = std::mem::take(&mut canned_hold_buf);
                                                                if ttft_ms.is_none() {
                                                                    ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                                }
                                                                emitted_any = true;
                                                                chars_out += to_emit.chars().count();
                                                                if tx.send(Ok(StreamEvent::Delta(to_emit))).await.is_err() {
                                                                    return;
                                                                }
                                                            } else {
                                                                chars_out += d.chars().count();
                                                                if tx.send(Ok(StreamEvent::Delta(d))).await.is_err() {
                                                                    return;
                                                                }
                                                            }
                                                        }
                                                        if fallback_to_streamgen {
                                                            break;
                                                        }
                                                        if batch.is_final && !emitted_any && !canned_hold_buf.is_empty() {
                                                            if is_canned_gemini_error(&canned_hold_buf) {
                                                                if wc_feature_mode.is_none() && !active_resolved.task_mode {
                                                                    GGRAPH_NUDGE_COOLDOWN_UNTIL.store(
                                                                        unix_now_secs() + GGRAPH_NUDGE_COOLDOWN_SECS,
                                                                        Ordering::Relaxed,
                                                                    );
                                                                }
                                                                wc_hit_canned = true;
                                                                fallback_to_streamgen = true;
                                                                break;
                                                            }
                                                            let to_emit = std::mem::take(&mut canned_hold_buf);
                                                            if ttft_ms.is_none() {
                                                                ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                            }
                                                            emitted_any = true;
                                                            chars_out += to_emit.chars().count();
                                                            if tx.send(Ok(StreamEvent::Delta(to_emit))).await.is_err() {
                                                                return;
                                                            }
                                                        }
                                                        if batch.is_final && emitted_any {
                                                            let ms = t0.elapsed().as_millis() as u64;
                                                            job_guard.mark_completed();
                                                            drop(job_guard);
                                                            native.record_success(&active_resolved.name, ttft_ms, ms);
                                                            pool.record_success(&acc.id, unix_now_secs() as i64);
                                                            pool.set_auth_warning(None);
                                                            emit_usage(
                                                                &usage_hook,
                                                                Some(acc),
                                                                &active_resolved.name,
                                                                wc_parser
                                                                    .resolved_thinking_level
                                                                    .clone()
                                                                    .or_else(|| thinking_label.clone()),
                                                                200,
                                                                ms,
                                                                chars_in,
                                                                chars_out,
                                                                None,
                                                                None,
                                                            );
                                                            let tel = ResolvedTelemetry {
                                                                requested_model: requested_model_str.clone(),
                                                                resolved_mode_category: wc_parser
                                                                    .resolved_mode_category
                                                                    .clone()
                                                                    .or_else(|| Some(active_resolved.mode_category_name.clone())),
                                                                resolved_thinking_level: wc_parser
                                                                    .resolved_thinking_level
                                                                    .clone()
                                                                    .or_else(|| Some(active_resolved.thinking_level_name.clone())),
                                                                transport: if wc_feature_mode.as_deref() == Some("FEATURE_MODE_REMY") && !active_resolved.task_mode {
                                                                    "native_webchannel_oxygen".to_owned()
                                                                } else {
                                                                    "native_webchannel".to_owned()
                                                                },
                                                                downgraded: false,
                                                                fallback_note: wc_parser.model_attribution.clone(),
                                                            };
                                                            let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                                            if let Some(c) = wc_parser.last_cursor.take() {
                                                                let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                                            }
                                                            let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                            return;
                                                        }
                                                        if batch.is_final && !emitted_any {
                                                            // Upstream finalized (`phase: COMPLETED` / `finalResponse: true`)
                                                            // with only thoughts or empty prose. End immediately so gateway
                                                            // triggers 1x recovery retry instead of waiting on rGet keepalives.
                                                            job_guard.mark_completed();
                                                            drop(job_guard);
                                                            let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                            return;
                                                        }
                                                    }
                                                    Err(_) if !emitted_any => {
                                                        fallback_to_streamgen = true;
                                                        break;
                                                    }
                                                    Err(e) => {
                                                        native.record_failure(&active_resolved.name, e.to_string());
                                                        let _ = tx.send(Err(e)).await;
                                                        return;
                                                    }
                                                }
                                            }
                                            Some(RelayChunkEvent::Done { status }) => {
                                                job_guard.mark_completed();
                                                if let Some(tail) = wc_parser.flush_pending() {
                                                    if !emitted_any {
                                                        canned_hold_buf.push_str(&tail);
                                                    } else {
                                                        chars_out += tail.chars().count();
                                                        let _ = tx.send(Ok(StreamEvent::Delta(tail))).await;
                                                    }
                                                }
                                                if !emitted_any && !canned_hold_buf.is_empty() {
                                                    if is_canned_gemini_error(&canned_hold_buf) || wc_parser.signed_in_nudge_fallback {
                                                        if wc_feature_mode.is_none() && !active_resolved.task_mode {
                                                            GGRAPH_NUDGE_COOLDOWN_UNTIL.store(
                                                                unix_now_secs() + GGRAPH_NUDGE_COOLDOWN_SECS,
                                                                Ordering::Relaxed,
                                                            );
                                                        }
                                                        wc_hit_canned = true;
                                                        fallback_to_streamgen = true;
                                                        break;
                                                    }
                                                    let to_emit = std::mem::take(&mut canned_hold_buf);
                                                    if ttft_ms.is_none() {
                                                        ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                    }
                                                    emitted_any = true;
                                                    chars_out += to_emit.chars().count();
                                                    let _ = tx.send(Ok(StreamEvent::Delta(to_emit))).await;
                                                }
                                                if (200..300).contains(&status) && emitted_any {
                                                    let ms = t0.elapsed().as_millis() as u64;
                                                    native.record_success(&active_resolved.name, ttft_ms, ms);
                                                    pool.record_success(&acc.id, unix_now_secs() as i64);
                                                    pool.set_auth_warning(None);
                                                    emit_usage(
                                                        &usage_hook,
                                                        Some(acc),
                                                        &active_resolved.name,
                                                        thinking_label.clone(),
                                                        200,
                                                        ms,
                                                        chars_in,
                                                        chars_out,
                                                        None,
                                                        None,
                                                    );
                                                    let tel = ResolvedTelemetry {
                                                        requested_model: requested_model_str.clone(),
                                                        resolved_mode_category: wc_parser
                                                            .resolved_mode_category
                                                            .clone()
                                                            .or_else(|| Some(active_resolved.mode_category_name.clone())),
                                                        resolved_thinking_level: wc_parser
                                                            .resolved_thinking_level
                                                            .clone()
                                                            .or_else(|| Some(active_resolved.thinking_level_name.clone())),
                                                        transport: if wc_feature_mode.as_deref() == Some("FEATURE_MODE_REMY") && !active_resolved.task_mode {
                                                            "native_webchannel_oxygen".to_owned()
                                                        } else {
                                                            "native_webchannel".to_owned()
                                                        },
                                                        downgraded: false,
                                                        fallback_note: wc_parser.model_attribution.clone(),
                                                    };
                                                    let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                                    if let Some(c) = wc_parser.last_cursor.take() {
                                                        let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                                    }
                                                    let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                    return;
                                                }
                                                if !emitted_any {
                                                    if is_ggraph_with_oxygen_fallback {
                                                        GGRAPH_NUDGE_COOLDOWN_UNTIL.store(
                                                            unix_now_secs() + GGRAPH_NUDGE_COOLDOWN_SECS,
                                                            Ordering::Relaxed,
                                                        );
                                                        wc_ggraph_failover = true;
                                                    }
                                                    fallback_to_streamgen = true;
                                                    break;
                                                }
                                                return;
                                            }
                                            Some(RelayChunkEvent::Error { .. }) | None => {
                                                if !emitted_any {
                                                    if is_ggraph_with_oxygen_fallback {
                                                        GGRAPH_NUDGE_COOLDOWN_UNTIL.store(
                                                            unix_now_secs() + GGRAPH_NUDGE_COOLDOWN_SECS,
                                                            Ordering::Relaxed,
                                                        );
                                                        wc_ggraph_failover = true;
                                                    }
                                                    fallback_to_streamgen = true;
                                                    break;
                                                }
                                                return;
                                            }
                                        }
                                    }
                                }
                            }
                                if !fallback_to_streamgen {
                                    return;
                                }
                                // Only try the next thinking-level fallback if this attempt failed
                                // quickly (e.g. canned refusal, GGRAPH->OXYGEN failover, or rejected
                                // level); don't stack another full 60-120s wait after a genuine timeout.
                                if !wc_hit_canned
                                    && !wc_ggraph_failover
                                    && attempt_start.elapsed() > Duration::from_secs(35)
                                {
                                    break;
                                }
                            }
                        }
                    }

                    // Do NOT fall back into slow 30-75s legacy StreamGenerate after a WebChannel failure/canned error
                    // unless explicitly opted in via GEMINI_OMNI_ALLOW_STREAMGEN_FALLBACK=1.
                    // Returning a clean transport error lets the caller/AGY retry or use fallbackModels immediately
                    // without leaking canned refusal text or hanging on legacy StreamGenerate.
                    let allow_streamgen_fallback = std::env::var("GEMINI_OMNI_ALLOW_STREAMGEN_FALLBACK")
                        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on"))
                        .unwrap_or(false);
                    if wc_attempted && !allow_streamgen_fallback {
                        let msg = if wc_hit_canned {
                            format!(
                                "Gemini WebChannel returned a canned refusal/error on '{}' (legacy StreamGenerate fallback disabled)",
                                active_resolved.name
                            )
                        } else {
                            format!(
                                "Gemini WebChannel failed before emitting output on '{}' (legacy StreamGenerate fallback disabled)",
                                active_resolved.name
                            )
                        };
                        native.record_failure(&active_resolved.name, msg.clone());
                        let _ = tx.send(Err(GeminiError::Transport(msg))).await;
                        return;
                    }

                    let stall_timeout = if matches!(active_resolved.think_mode, 2 | 3 | 4) {
                        Duration::from_secs(60)
                    } else {
                        Duration::from_secs(45)
                    };
                    let max_native_attempts = if wc_attempted { 1 } else { 2 };

                    for native_attempt in 0..max_native_attempts {
                        let attempt_cursor = if native_attempt == 0 {
                            req.cursor.as_ref()
                        } else {
                            None
                        };
                        let attempt_temp = req.temporary_chats || (native_acc.is_none() && attempt_cursor.is_none());
                        let attempt_body = if native_attempt == 0 {
                            body.clone()
                        } else if active_resolved.task_mode {
                            build_task_generate_body(
                                &req.prompt,
                                &active_resolved,
                                &req.file_refs,
                                attempt_temp,
                                attempt_cursor,
                                xsrf.as_deref(),
                            )
                        } else {
                            build_stream_generate_body(
                                &req.prompt,
                                &active_resolved,
                                &req.file_refs,
                                attempt_temp,
                                attempt_cursor,
                                xsrf.as_deref(),
                            )
                        };
                        let stream_req = NativeStreamRequest {
                            job_id: uuid::Uuid::new_v4().to_string(),
                            auth_user: auth_user.clone(),
                            url: url.clone(),
                            body: attempt_body,
                            jspb_header: jspb_header.clone(),
                            model: active_resolved.name.clone(),
                            account_id: native_acc.as_ref().map(|a| a.id.clone()),
                        };
                        match native.dispatch_stream(&profile_id, stream_req).await {
                            Ok((mut chunk_rx, mut job_guard)) => {
                                let mut parser = WrbStreamParser::new();
                                let mut chars_out: usize = 0;
                                let mut emitted_any = false;
                                let mut ttft_ms: Option<u64> = None;
                                let mut hb_iv = tokio::time::interval(Duration::from_secs(2));
                                hb_iv.set_missed_tick_behavior(
                                    tokio::time::MissedTickBehavior::Delay,
                                );
                                let mut last_activity = Instant::now();

                                let retry_empty = loop {
                                    let stall_deadline = tokio::time::Instant::from_std(
                                        last_activity + stall_timeout,
                                    );
                                    tokio::select! {
                                        _ = tokio::time::sleep_until(stall_deadline) => {
                                            if native_attempt == 0 && !emitted_any {
                                                drop(job_guard);
                                                break true;
                                            }
                                            let msg = format!(
                                                "native engine stream stall watchdog triggered after {}s",
                                                stall_timeout.as_secs()
                                            );
                                            native.record_failure(&active_resolved.name, msg.clone());
                                            let _ = tx.send(Err(GeminiError::Transport(msg))).await;
                                            return;
                                        }
                                        _ = hb_iv.tick(), if req.emit_heartbeats => {
                                            if tx.send(Ok(StreamEvent::Heartbeat)).await.is_err() {
                                                return;
                                            }
                                        }
                                        ev = chunk_rx.recv() => {
                                            match ev {
                                                Some(RelayChunkEvent::Chunk(text)) => {
                                                    match parser.push_chunk_detailed(&text) {
                                                        Ok(batch) => {
                                                            if should_refresh_progress(
                                                                !batch.thought_deltas.is_empty(),
                                                                !batch.text_deltas.is_empty(),
                                                                !batch.images.is_empty(),
                                                                false,
                                                            ) {
                                                                last_activity = Instant::now();
                                                            }
                                                            for th in batch.thought_deltas {
                                                                if ttft_ms.is_none() {
                                                                    ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                                }
                                                                if tx.send(Ok(StreamEvent::Thought(th))).await.is_err() {
                                                                    return;
                                                                }
                                                            }
                                                            for d in batch.text_deltas {
                                                                if ttft_ms.is_none() {
                                                                    ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                                }
                                                                emitted_any = true;
                                                                chars_out += d.chars().count();
                                                                if tx.send(Ok(StreamEvent::Delta(d))).await.is_err() {
                                                                    return;
                                                                }
                                                            }
                                                            for img in batch.images {
                                                                if ttft_ms.is_none() {
                                                                    ttft_ms = Some(t0.elapsed().as_millis() as u64);
                                                                }
                                                                emitted_any = true;
                                                                if tx.send(Ok(StreamEvent::Image(img))).await.is_err() {
                                                                    return;
                                                                }
                                                            }
                                                            // Early-complete: return immediately to the caller without waiting 1.7-4s
                                                            // for post-answer title/elicitation frames, while letting Chromium finish
                                                            // draining the trailing commit frames in the background (mark_completed)
                                                            // so Gemini Web persists the conversation in history cleanly.
                                                            if batch.is_final && emitted_any {
                                                                let ms = t0.elapsed().as_millis() as u64;
                                                                job_guard.mark_completed();
                                                                drop(job_guard);
                                                                native.record_success(&active_resolved.name, ttft_ms, ms);
                                                                if let Some(ref acc) = native_acc {
                                                                    pool.record_success(&acc.id, unix_now_secs() as i64);
                                                                    pool.set_auth_warning(None);
                                                                }
                                                                emit_usage(
                                                                    &usage_hook,
                                                                    native_acc.as_ref(),
                                                                    &active_resolved.name,
                                                                    thinking_label.clone(),
                                                                    200,
                                                                    ms,
                                                                    chars_in,
                                                                    chars_out,
                                                                    None,
                                                                    None,
                                                                );
                                                                let res_cat = parser
                                                                    .resolved_mode_category
                                                                    .map(|c| mode_id_to_category_name(c).to_owned());
                                                                let res_think = parser
                                                                    .resolved_thinking_level
                                                                    .map(|t| think_mode_to_level_name(t).to_owned());
                                                                let downgraded = res_cat.as_deref()
                                                                    != Some(active_resolved.mode_category_name.as_str())
                                                                    && res_cat.is_some();
                                                                let tel = ResolvedTelemetry {
                                                                    requested_model: requested_model_str.clone(),
                                                                    resolved_mode_category: res_cat,
                                                                    resolved_thinking_level: res_think,
                                                                    transport: "native_cdp".to_owned(),
                                                                    downgraded,
                                                                    fallback_note: parser.model_attribution.clone(),
                                                                };
                                                                let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                                                if let Some(c) = parser.last_cursor.take() {
                                                                    let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                                                }
                                                                let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                                return;
                                                            }
                                                            if batch.is_final && !emitted_any {
                                                                job_guard.mark_completed();
                                                                drop(job_guard);
                                                                let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                                return;
                                                            }
                                                        }
                                                        Err(e) => {
                                                            if native_attempt == 0 && req.cursor.is_some() && !emitted_any {
                                                                break true;
                                                            }
                                                            native.record_failure(&active_resolved.name, e.to_string());
                                                            let _ = tx.send(Err(e)).await;
                                                            return;
                                                        }
                                                    }
                                                }
                                                Some(RelayChunkEvent::Done { status }) => {
                                                    job_guard.mark_completed();
                                                    if let Ok(tail) = parser.finish_detailed() {
                                                        for th in tail.thought_deltas {
                                                            let _ = tx.send(Ok(StreamEvent::Thought(th))).await;
                                                        }
                                                        for d in tail.text_deltas {
                                                            emitted_any = true;
                                                            chars_out += d.chars().count();
                                                            let _ = tx.send(Ok(StreamEvent::Delta(d))).await;
                                                        }
                                                    }
                                                    if (200..300).contains(&status) && emitted_any {
                                                        let ms = t0.elapsed().as_millis() as u64;
                                                        native.record_success(&active_resolved.name, ttft_ms, ms);
                                                        if let Some(ref acc) = native_acc {
                                                            pool.record_success(&acc.id, unix_now_secs() as i64);
                                                            pool.set_auth_warning(None);
                                                        }
                                                        emit_usage(
                                                            &usage_hook,
                                                            native_acc.as_ref(),
                                                            &active_resolved.name,
                                                            thinking_label.clone(),
                                                            200,
                                                            ms,
                                                            chars_in,
                                                            chars_out,
                                                            None,
                                                            None,
                                                        );
                                                        let res_cat = parser
                                                            .resolved_mode_category
                                                            .map(|c| mode_id_to_category_name(c).to_owned());
                                                        let res_think = parser
                                                            .resolved_thinking_level
                                                            .map(|t| think_mode_to_level_name(t).to_owned());
                                                        let downgraded = res_cat.as_deref()
                                                            != Some(active_resolved.mode_category_name.as_str())
                                                            && res_cat.is_some();
                                                        let tel = ResolvedTelemetry {
                                                            requested_model: requested_model_str.clone(),
                                                            resolved_mode_category: res_cat,
                                                            resolved_thinking_level: res_think,
                                                            transport: "native_cdp".to_owned(),
                                                            downgraded,
                                                            fallback_note: parser.model_attribution.clone(),
                                                        };
                                                        let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                                        if let Some(c) = parser.last_cursor.take() {
                                                            let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                                        }
                                                        let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                        return;
                                                    }
                                                    if (200..300).contains(&status) && !emitted_any && native_attempt == 0 {
                                                        break true;
                                                    }
                                                    let err = if (200..300).contains(&status) {
                                                        GeminiError::Transport("native engine completed with empty response".to_owned())
                                                    } else {
                                                        GeminiError::Http {
                                                            status,
                                                            body: format!("native engine returned HTTP {status}"),
                                                        }
                                                    };
                                                    native.record_failure(&active_resolved.name, err.to_string());
                                                    let _ = tx.send(Err(err)).await;
                                                    return;
                                                }
                                                Some(RelayChunkEvent::Error { status, message }) => {
                                                    job_guard.mark_completed();
                                                    if native_attempt == 0 && req.cursor.is_some() && !emitted_any && matches!(status, 400 | 404 | 500 | 502) {
                                                        break true;
                                                    }
                                                    if status == 429 && let Some(ref acc) = native_acc {
                                                        let ms = t0.elapsed().as_millis() as u64;
                                                        let cd = pool.mark_rate_limited_adaptive(&acc.id);
                                                        emit_usage(
                                                            &usage_hook,
                                                            Some(acc),
                                                            &active_resolved.name,
                                                            thinking_label.clone(),
                                                            429,
                                                            ms,
                                                            chars_in,
                                                            0,
                                                            Some("rate_limited".to_owned()),
                                                            cd.map(|(_, until, _)| until),
                                                        );
                                                        excluded_ids.push(acc.id.clone());
                                                    }
                                                    native.record_failure(&active_resolved.name, format!("HTTP {status}: {message}"));
                                                    let _ = tx.send(Err(GeminiError::Http { status, body: message })).await;
                                                    return;
                                                }
                                                None => {
                                                    native.record_failure(&active_resolved.name, "native engine stream closed".to_owned());
                                                    let _ = tx.send(Err(GeminiError::Transport("native engine disconnected before completion".to_owned()))).await;
                                                    return;
                                                }
                                            }
                                        }
                                    }
                                };
                                if retry_empty {
                                    tokio::time::sleep(Duration::from_millis(300)).await;
                                    continue;
                                }
                            }
                            Err(e) => {
                                native.record_failure(&active_resolved.name, e.clone());
                                eprintln!("[native engine fallback] profile={profile_id} err={e}");
                            }
                        }
                        break;
                    }
                }
            }

            // Tier 2 Fallback: Chrome Extension Relay (backward-compatible if connected and no native profile).
            if crate::protocol::loopback_upstream_override().is_none()
                && let Some(ref relay) = extension_relay
                && relay.is_connected()
            {
                let relay_lease = pool.acquire_for_relay(
                    &resolved.name,
                    resolved.mode_id,
                    requested_account_id.as_deref(),
                    strategy,
                    pinned_id.as_deref(),
                    Some(&catalogs_map),
                    &excluded_ids,
                );
                let relay_acc = relay_lease.as_ref().map(|l| l.session.clone());
                let active_resolved = relay_acc
                    .as_ref()
                    .and_then(|a| catalogs_map.get(&a.id))
                    .and_then(|c| {
                        resolve_model_with_catalog(&requested_model_str, &resolved.name, Some(c))
                            .ok()
                    })
                    .unwrap_or_else(|| resolved.clone());
                let t0 = Instant::now();
                let bl = relay_acc
                    .as_ref()
                    .and_then(|a| a.gemini_bl.clone())
                    .unwrap_or_else(|| default_bl.clone());
                let xsrf = relay_acc
                    .as_ref()
                    .and_then(|a| a.xsrf_token.clone())
                    .or_else(|| default_xsrf.clone());
                let auth_user = relay_acc
                    .as_ref()
                    .and_then(|a| a.auth_user.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let reqid = unix_now_secs() % 1_000_000;
                let (url, body) = if active_resolved.task_mode {
                    (
                        build_task_generate_url(auth_user.as_deref(), &bl, reqid),
                        build_task_generate_body(
                            &req.prompt,
                            &active_resolved,
                            &req.file_refs,
                            req.temporary_chats,
                            req.cursor.as_ref(),
                            xsrf.as_deref(),
                        ),
                    )
                } else {
                    (
                        build_stream_generate_url(auth_user.as_deref(), &bl, reqid),
                        build_stream_generate_body(
                            &req.prompt,
                            &active_resolved,
                            &req.file_refs,
                            req.temporary_chats,
                            req.cursor.as_ref(),
                            xsrf.as_deref(),
                        ),
                    )
                };
                let referer = match auth_user.as_deref() {
                    Some(au) => format!("https://gemini.google.com/u/{au}/app"),
                    None => "https://gemini.google.com/app".to_owned(),
                };
                let jspb_header = BardAppMetadata {
                    mode_id: active_resolved.bard_mode_id.clone(),
                    mode_category: Some(active_resolved.mode_id),
                    thinking_level: Some(active_resolved.think_mode),
                    is_temporary_chat: req.temporary_chats,
                    gemini_bl: Some(bl.clone()),
                    mode_variant_id: active_resolved.mode_variant_id.clone(),
                    routing_variant_id: active_resolved.routing_variant_id.clone(),
                    locale: None,
                }
                .encode_525001261_jspb();

                let use_task_tab_ui = active_resolved.task_mode
                    && std::env::var("GEMINI_OMNI_TASK_TAB_UI")
                        .map(|v| {
                            let s = v.trim();
                            s == "1" || s.eq_ignore_ascii_case("true")
                        })
                        .unwrap_or(false);

                for relay_attempt in 0..2 {
                let job = RelayJobRequest {
                    job_id: uuid::Uuid::new_v4().to_string(),
                    auth_user: auth_user.clone(),
                    url: url.clone(),
                    body: body.clone(),
                    jspb_header: jspb_header.clone(),
                    referer: referer.clone(),
                    model: active_resolved.name.clone(),
                    account_id: relay_acc.as_ref().map(|a| a.id.clone()),
                    task_mode: use_task_tab_ui,
                    task_prompt: if use_task_tab_ui {
                        Some(req.prompt.clone())
                    } else {
                        None
                    },
                    session_id: requested_session_id.clone(),
                };

                if let Ok((mut chunk_rx, _job_guard)) = relay.dispatch_job(job) {
                    let mut parser = WrbStreamParser::new();
                    let mut chars_out: usize = 0;
                    let mut emitted_any = false;
                    let mut hb_iv = tokio::time::interval(Duration::from_secs(2));
                    hb_iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    let mut last_activity = Instant::now();

                    let relay_stall_timeout = Duration::from_secs(90);
                    let retry_empty = loop {
                        let stall_deadline =
                            tokio::time::Instant::from_std(last_activity + relay_stall_timeout);
                        tokio::select! {
                            _ = tokio::time::sleep_until(stall_deadline) => {
                                relay.record_note("extension relay stall timeout (120s)".to_owned());
                                let _ = tx.send(Err(GeminiError::Transport(
                                    "extension relay stream stall watchdog triggered after 120s".to_owned(),
                                ))).await;
                                return;
                            }
                            _ = hb_iv.tick(), if req.emit_heartbeats => {
                                if tx.send(Ok(StreamEvent::Heartbeat)).await.is_err() {
                                    return;
                                }
                            }
                            ev = chunk_rx.recv() => {
                                match ev {
                                    Some(RelayChunkEvent::Chunk(text)) => {
                                        last_activity = Instant::now();
                                        if use_task_tab_ui {
                                            let text = crate::protocol::unwrap_google_search_custom_urls(&text);
                                            if !text.is_empty() {
                                                emitted_any = true;
                                                chars_out += text.chars().count();
                                                if tx.send(Ok(StreamEvent::Delta(text))).await.is_err() {
                                                    return;
                                                }
                                            }
                                            continue;
                                        }
                                        match parser.push_chunk_detailed(&text) {
                                            Ok(batch) => {
                                                for th in batch.thought_deltas {
                                                    if tx.send(Ok(StreamEvent::Thought(th))).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                for d in batch.text_deltas {
                                                    emitted_any = true;
                                                    chars_out += d.chars().count();
                                                    if tx.send(Ok(StreamEvent::Delta(d))).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                for img in batch.images {
                                                    emitted_any = true;
                                                    if tx.send(Ok(StreamEvent::Image(img))).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                if batch.is_final && emitted_any {
                                                    let ms = t0.elapsed().as_millis() as u64;
                                                    if let Some(ref acc) = relay_acc {
                                                        pool.record_success(&acc.id, unix_now_secs() as i64);
                                                        pool.set_auth_warning(None);
                                                    }
                                                    emit_usage(
                                                        &usage_hook,
                                                        relay_acc.as_ref(),
                                                        &active_resolved.name,
                                                        thinking_label.clone(),
                                                        200,
                                                        ms,
                                                        chars_in,
                                                        chars_out,
                                                        None,
                                                        None,
                                                    );
                                                    let res_cat = parser
                                                        .resolved_mode_category
                                                        .map(|c| mode_id_to_category_name(c).to_owned());
                                                    let res_think = parser
                                                        .resolved_thinking_level
                                                        .map(|t| think_mode_to_level_name(t).to_owned());
                                                    let downgraded = res_cat.as_deref()
                                                        != Some(active_resolved.mode_category_name.as_str())
                                                        && res_cat.is_some();
                                                    let tel = ResolvedTelemetry {
                                                        requested_model: requested_model_str.clone(),
                                                        resolved_mode_category: res_cat,
                                                        resolved_thinking_level: res_think,
                                                        transport: "extension_relay".to_owned(),
                                                        downgraded,
                                                        fallback_note: parser.model_attribution.clone(),
                                                    };
                                                    let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                                    if let Some(c) = parser.last_cursor.take() {
                                                        let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                                    }
                                                    let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                    return;
                                                }
                                            }
                                            Err(e) => {
                                                relay.record_note(format!("relay parse error: {e}"));
                                                eprintln!(
                                                    "[relay parse err] model={} account={:?} err={}",
                                                    active_resolved.name,
                                                    relay_acc.as_ref().map(|a| a.id.as_str()),
                                                    e
                                                );
                                                let _ = tx.send(Err(e)).await;
                                                return;
                                            }
                                        }
                                    }
                                    Some(RelayChunkEvent::Done { status }) => {
                                        if let Ok(tail) = parser.finish() {
                                            for d in tail {
                                                emitted_any = true;
                                                chars_out += d.chars().count();
                                                let _ = tx.send(Ok(StreamEvent::Delta(d))).await;
                                            }
                                        }
                                        if (200..300).contains(&status) && emitted_any {
                                            let ms = t0.elapsed().as_millis() as u64;
                                            if let Some(ref acc) = relay_acc {
                                                pool.record_success(&acc.id, unix_now_secs() as i64);
                                                pool.set_auth_warning(None);
                                            }
                                            emit_usage(
                                                &usage_hook,
                                                relay_acc.as_ref(),
                                                &active_resolved.name,
                                                thinking_label.clone(),
                                                200,
                                                ms,
                                                chars_in,
                                                chars_out,
                                                None,
                                                None,
                                            );
                                            let res_cat = parser
                                                .resolved_mode_category
                                                .map(|c| mode_id_to_category_name(c).to_owned());
                                            let res_think = parser
                                                .resolved_thinking_level
                                                .map(|t| think_mode_to_level_name(t).to_owned());
                                            let downgraded = res_cat.as_deref()
                                                != Some(active_resolved.mode_category_name.as_str())
                                                && res_cat.is_some();
                                            let tel = ResolvedTelemetry {
                                                requested_model: requested_model_str.clone(),
                                                resolved_mode_category: res_cat,
                                                resolved_thinking_level: res_think,
                                                transport: "extension_relay".to_owned(),
                                                downgraded,
                                                fallback_note: None,
                                            };
                                            let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                            if let Some(c) = parser.last_cursor.take() {
                                                let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                            }
                                            let _ = tx.send(Ok(StreamEvent::Done)).await;
                                            return;
                                        }
                                        if (200..300).contains(&status) && !emitted_any && relay_attempt == 0 {
                                            eprintln!(
                                                "[relay empty retry] model={} account={:?} attempt=1",
                                                active_resolved.name,
                                                relay_acc.as_ref().map(|a| a.id.as_str()),
                                            );
                                            break true;
                                        }
                                        // Do NOT fall back to reqwest cookie replay when relay is active:
                                        // under Chrome DBSC, reqwest replay always returns HTTP 401 and poisons
                                        // every account in the pool with false-positive auth_error.
                                        eprintln!(
                                            "[relay empty/non-2xx] model={} account={:?} status={} emitted_any={}",
                                            active_resolved.name,
                                            relay_acc.as_ref().map(|a| a.id.as_str()),
                                            status,
                                            emitted_any
                                        );
                                        let err = if (200..300).contains(&status) {
                                            GeminiError::Transport(
                                                "extension relay completed with empty response".to_owned(),
                                            )
                                        } else {
                                            GeminiError::Http {
                                                status,
                                                body: format!("extension relay returned HTTP {status}"),
                                            }
                                        };
                                        let _ = tx.send(Err(err)).await;
                                        return;
                                    }
                                    Some(RelayChunkEvent::Error { status, message }) => {
                                        if status == 429 && let Some(ref acc) = relay_acc {
                                            let ms = t0.elapsed().as_millis() as u64;
                                            let cd = pool.mark_rate_limited_adaptive(&acc.id);
                                            emit_usage(
                                                &usage_hook,
                                                Some(acc),
                                                &active_resolved.name,
                                                thinking_label.clone(),
                                                429,
                                                ms,
                                                chars_in,
                                                0,
                                                Some("rate_limited".to_owned()),
                                                cd.map(|(_, until, _)| until),
                                            );
                                            excluded_ids.push(acc.id.clone());
                                        }
                                        eprintln!(
                                            "[relay error] model={} account={:?} status={} msg={}",
                                            active_resolved.name,
                                            relay_acc.as_ref().map(|a| a.id.as_str()),
                                            status,
                                            message
                                        );
                                        let _ = tx.send(Err(GeminiError::Http {
                                            status,
                                            body: message,
                                        })).await;
                                        return;
                                    }
                                    None => {
                                        let _ = tx.send(Err(GeminiError::Transport(
                                            "extension relay disconnected before response completed".to_owned(),
                                        ))).await;
                                        return;
                                    }
                                }
                            }
                        }
                    };
                    if retry_empty {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        continue;
                    }
                }
                break;
                }
            }

            // Try GEMINI_WEB_GRAPHQL/executeSubscription first for authenticated text requests
            // (skipped for Pro/Neon & Ultra/Carbon where StreamGenerate 525001261-jspb handles
            // mode routing reliably without browser BotGuard canned errors, and skipped when
            // loopback StreamGenerate test upstream override is active)
            if req.file_refs.is_empty()
                && !matches!(resolved.mode_id, 3 | 8)
                && crate::protocol::loopback_upstream_override().is_none()
            {
                let gql_attempts = pool.len().clamp(1, 16);
                for _ in 0..gql_attempts {
                    let Some(lease) = pool.acquire_for_request(
                        &resolved.name,
                        resolved.mode_id,
                        requested_account_id.as_deref(),
                        strategy,
                        pinned_id.as_deref(),
                        Some(&catalogs_map),
                        &excluded_ids,
                    ) else {
                        break;
                    };
                    if lease.session.cookie_str.trim().is_empty() {
                        break;
                    }
                    let acc = lease.session.clone();
                    let acc_resolved = catalogs_map
                        .get(&acc.id)
                        .and_then(|c| {
                            resolve_model_with_catalog(&requested_model_str, &resolved.name, Some(c))
                                .ok()
                        })
                        .unwrap_or_else(|| resolved.clone());
                    let bl_for_gql = acc
                        .gemini_bl
                        .clone()
                        .unwrap_or_else(|| default_bl.clone());
                    let t0 = Instant::now();
                    match execute_graphql_chat_detailed(
                        &client,
                        &acc,
                        &req.prompt,
                        &acc_resolved,
                        req.temporary_chats,
                        req.cursor.as_ref(),
                        &bl_for_gql,
                        &cached_sub_sig,
                    )
                    .await
                    {
                        Ok(out) => {
                            let text = out.text;
                            let thought = out.thought;
                            let out_cursor = out.cursor;
                            let out_images = out.images;
                            let mut tel = out.telemetry;
                            if !is_canned_gemini_error(&text)
                                && (!text.trim().is_empty() || !out_images.is_empty())
                            {
                                let ms = t0.elapsed().as_millis() as u64;
                                pool.record_success(&acc.id, unix_now_secs() as i64);
                                emit_usage(
                                    &usage_hook,
                                    Some(&acc),
                                    &acc_resolved.name,
                                    thinking_label.clone(),
                                    200,
                                    ms,
                                    chars_in,
                                    text.chars().count(),
                                    None,
                                    None,
                                );
                                tel.requested_model = requested_model_str.clone();
                                let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                if let Some(th) = thought
                                    && !th.trim().is_empty()
                                {
                                    let _ = tx.send(Ok(StreamEvent::Thought(th))).await;
                                }
                                for img in out_images {
                                    let _ = tx.send(Ok(StreamEvent::Image(img))).await;
                                }
                                if !text.is_empty() {
                                    let _ = tx.send(Ok(StreamEvent::Delta(text))).await;
                                }
                                if let Some(c) = out_cursor {
                                    let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                }
                                let _ = tx.send(Ok(StreamEvent::Done)).await;
                                return;
                            }
                            // Fall through to StreamGenerate instead of prematurely downgrading
                            break;
                        }
                        Err(GeminiError::Http { status: 429, .. }) => {
                            let ms = t0.elapsed().as_millis() as u64;
                            let cd = pool.mark_rate_limited_adaptive(&acc.id);
                            emit_usage(
                                &usage_hook,
                                Some(&acc),
                                &resolved.name,
                                thinking_label.clone(),
                                429,
                                ms,
                                chars_in,
                                0,
                                Some("rate_limited".to_owned()),
                                cd.map(|(_, until, _)| until),
                            );
                            excluded_ids.push(acc.id.clone());
                            continue;
                        }
                        Err(GeminiError::Http {
                            status: 401 | 403,
                            ..
                        }) => {
                            if !rotated_ids.contains(&acc.id) {
                                rotated_ids.push(acc.id.clone());
                                if let Some(rotated) =
                                    crate::cookies::rotate_google_cookies(&client, &acc.cookie_str)
                                        .await
                                {
                                    pool.update_cookies_by_id(&acc.id, &rotated);
                                    if let Some(ref persist) = cookie_persist_hook {
                                        persist(&acc.id, &rotated);
                                    }
                                    continue;
                                }
                            }
                            if !cdp_renewed_ids.contains(&acc.id)
                                && let Some(ref renewer) = cdp_renewer
                                && renewer.has_profile(&acc.id)
                            {
                                cdp_renewed_ids.push(acc.id.clone());
                                if let Ok(renewed) = renewer
                                    .renew_headless(
                                        &acc.id,
                                        Duration::from_secs(DEFAULT_CDP_HEADLESS_TIMEOUT_SECS),
                                    )
                                    .await
                                {
                                    pool.update_cookies_by_id(&acc.id, &renewed.cookie_str);
                                    if let Some(ref persist) = cookie_persist_hook {
                                        persist(&acc.id, &renewed.cookie_str);
                                    }
                                    continue;
                                }
                            }
                            // Google frequently returns false-positive HTTP 401/403 on non-browser
                            // GraphQL /executeSubscription requests even when the account session
                            // works on StreamGenerate. Do NOT mark auth_error or exclude the
                            // account here — fall through to StreamGenerate to verify/serve it.
                            break;
                        }
                        Err(_) => {
                            // Fall through to StreamGenerate with 525001261-jspb header
                            break;
                        }
                    }
                }
            }

            let mut last_err: Option<GeminiError> = None;
            let mut refreshed_tokens = false;
            let mut force_anonymous = false;
            // Each pooled account may retry after RotateCookies + token refresh; +2 guarantees
            // a final attempt for anonymous fallback even if every pooled account returns 401/403.
            let max_attempts = retries.max(pool.len().min(16) as u32 * 3 + 2).max(4);

            for attempt in 0..max_attempts {
                if jitter_ms > 0 {
                    let delay = (unix_now_secs() % jitter_ms).max(1);
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }

                let lease_opt = if force_anonymous {
                    None
                } else {
                    pool.acquire_for_request(
                        &resolved.name,
                        resolved.mode_id,
                        requested_account_id.as_deref(),
                        strategy,
                        pinned_id.as_deref(),
                        Some(&catalogs_map),
                        &excluded_ids,
                    )
                };
                if lease_opt.is_none() && requested_account_id.is_some() {
                    last_err = Some(GeminiError::InvalidRequest(
                        "requested account unavailable, disabled, or failed".to_owned(),
                    ));
                    break;
                }
                let acc_opt = lease_opt.as_ref().map(|l| l.session.clone());
                let active_resolved = acc_opt
                    .as_ref()
                    .and_then(|a| catalogs_map.get(&a.id))
                    .and_then(|c| {
                        resolve_model_with_catalog(&requested_model_str, &resolved.name, Some(c))
                            .ok()
                    })
                    .unwrap_or_else(|| resolved.clone());
                let t0 = Instant::now();

                let bl = acc_opt
                    .as_ref()
                    .and_then(|a| a.gemini_bl.clone())
                    .unwrap_or_else(|| default_bl.clone());
                let xsrf = if force_anonymous {
                    None
                } else {
                    acc_opt
                        .as_ref()
                        .and_then(|a| a.xsrf_token.clone())
                        .or_else(|| default_xsrf.clone())
                };
                let auth_user = acc_opt
                    .as_ref()
                    .and_then(|a| a.auth_user.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());

                let reqid = unix_now_secs() % 1_000_000;
                let tmp_flag = if force_anonymous {
                    true
                } else {
                    req.temporary_chats
                };
                let cur_opt = if force_anonymous {
                    None
                } else {
                    req.cursor.as_ref()
                };
                let (url, body) = if active_resolved.task_mode {
                    (
                        build_task_generate_url(auth_user, &bl, reqid),
                        build_task_generate_body(
                            &req.prompt,
                            &active_resolved,
                            &req.file_refs,
                            tmp_flag,
                            cur_opt,
                            xsrf.as_deref(),
                        ),
                    )
                } else {
                    (
                        build_stream_generate_url(auth_user, &bl, reqid),
                        build_stream_generate_body(
                            &req.prompt,
                            &active_resolved,
                            &req.file_refs,
                            tmp_flag,
                            cur_opt,
                            xsrf.as_deref(),
                        ),
                    )
                };

                let referer = match auth_user {
                    Some(au) => format!("https://gemini.google.com/u/{au}/app"),
                    None => "https://gemini.google.com/app".to_owned(),
                };

                let jspb_hdr = BardAppMetadata {
                    mode_id: active_resolved.bard_mode_id.clone(),
                    mode_category: Some(active_resolved.mode_id),
                    thinking_level: Some(active_resolved.think_mode),
                    is_temporary_chat: if force_anonymous {
                        true
                    } else {
                        req.temporary_chats
                    },
                    gemini_bl: Some(bl.clone()),
                    mode_variant_id: active_resolved.mode_variant_id.clone(),
                    routing_variant_id: active_resolved.routing_variant_id.clone(),
                    locale: None,
                }
                .encode_525001261_jspb();

                let fp = pick_fingerprint();
                let mut builder = client
                    .post(&url)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .header("Origin", "https://gemini.google.com")
                    .header("Referer", referer)
                    .header("X-Same-Domain", "1")
                    .header("x-goog-ext-525001261-jspb", jspb_hdr)
                    .header("User-Agent", fp.user_agent)
                    .header("Accept-Language", fp.accept_language);
                if let Some(ch) = fp.sec_ch_ua {
                    builder = builder.header("Sec-Ch-Ua", ch);
                }
                if let Some(plat) = fp.sec_ch_ua_platform {
                    builder = builder.header("Sec-Ch-Ua-Platform", plat);
                }
                if let Some(ref acc) = acc_opt {
                    if !acc.cookie_str.is_empty() {
                        builder = builder.header("Cookie", &acc.cookie_str);
                    }
                    if let Some(auth_hdr) = make_google_auth_header(
                        acc.sapisid.as_deref(),
                        acc.sapisid_1p.as_deref(),
                        acc.sapisid_3p.as_deref(),
                        unix_now_secs(),
                    ) {
                        builder = builder.header("Authorization", auth_hdr);
                    }
                    if let Some(au) = auth_user {
                        builder = builder.header("X-Goog-AuthUser", au);
                    }
                }

                match builder.body(body).send().await {
                    Ok(resp) => {
                        let status = resp.status().as_u16();
                        if status == 429
                            && let Some(ref acc) = acc_opt
                        {
                            let ms = t0.elapsed().as_millis() as u64;
                            let cd = pool.mark_rate_limited_adaptive(&acc.id);
                            emit_usage(
                                &usage_hook,
                                Some(acc),
                                &active_resolved.name,
                                thinking_label.clone(),
                                429,
                                ms,
                                chars_in,
                                0,
                                Some("rate_limited".to_owned()),
                                cd.map(|(_, until, _)| until),
                            );
                            excluded_ids.push(acc.id.clone());
                            last_err = Some(GeminiError::Http {
                                status,
                                body: "rate limited".to_owned(),
                            });
                            continue;
                        }
                        if (status == 401 || status == 403)
                            && let Some(ref acc) = acc_opt
                        {
                            if !rotated_ids.contains(&acc.id) {
                                rotated_ids.push(acc.id.clone());
                                if let Some(rotated) =
                                    crate::cookies::rotate_google_cookies(&client, &acc.cookie_str)
                                        .await
                                {
                                    pool.update_cookies_by_id(&acc.id, &rotated);
                                    if let Some(ref persist) = cookie_persist_hook {
                                        persist(&acc.id, &rotated);
                                    }
                                    refreshed_tokens = false;
                                    last_err = Some(GeminiError::Http {
                                        status,
                                        body: format!(
                                            "rotated Google cookies after HTTP {status}"
                                        ),
                                    });
                                    continue;
                                }
                            }
                            if status == 401 && !refreshed_tokens {
                                refreshed_tokens = true;
                                if let Ok(tokens) =
                                    fetch_page_tokens(&client, acc_opt.as_ref()).await
                                    && (tokens.xsrf_token.is_some() || tokens.gemini_bl.is_some())
                                {
                                    pool.update_page_tokens_by_id(&acc.id, &tokens);
                                    last_err = Some(GeminiError::Http {
                                        status,
                                        body: "refreshed page tokens after 401".to_owned(),
                                    });
                                    continue;
                                }
                            }
                            if !cdp_renewed_ids.contains(&acc.id)
                                && let Some(ref renewer) = cdp_renewer
                                && renewer.has_profile(&acc.id)
                            {
                                cdp_renewed_ids.push(acc.id.clone());
                                if let Ok(renewed) = renewer
                                    .renew_headless(
                                        &acc.id,
                                        Duration::from_secs(DEFAULT_CDP_HEADLESS_TIMEOUT_SECS),
                                    )
                                    .await
                                {
                                    pool.update_cookies_by_id(&acc.id, &renewed.cookie_str);
                                    if let Some(ref persist) = cookie_persist_hook {
                                        persist(&acc.id, &renewed.cookie_str);
                                    }
                                    refreshed_tokens = false;
                                    last_err = Some(GeminiError::Http {
                                        status,
                                        body: format!(
                                            "renewed cookies via headless CDP after HTTP {status}"
                                        ),
                                    });
                                    continue;
                                }
                            }
                            let ms = t0.elapsed().as_millis() as u64;
                            pool.mark_auth_error(
                                &acc.id,
                                format!("Cookie Gemini expired atau tidak lengkap (HTTP {status})"),
                            );
                            emit_usage(
                                &usage_hook,
                                Some(acc),
                                &active_resolved.name,
                                thinking_label.clone(),
                                status,
                                ms,
                                chars_in,
                                0,
                                Some("auth_error".to_owned()),
                                None,
                            );
                            excluded_ids.push(acc.id.clone());
                            refreshed_tokens = false;
                            // Non-mutating check so RoundRobin cursor is not double-advanced
                            let has_other = pool.has_eligible_account(
                                requested_account_id.as_deref(),
                                &excluded_ids,
                            );
                            if !has_other && requested_account_id.is_none() {
                                pool.set_auth_warning(Some(
                                    "Cookie Gemini expired atau tidak lengkap (HTTP 401/403). Gateway berjalan di mode anonim (Flash/Thinking/Auto). Sync ulang cookie dari ekstensi Chrome atau jalankan `gemini-omni cdp-login` untuk mode Pro."
                                        .to_owned(),
                                ));
                                force_anonymous = true;
                            }
                            last_err = Some(GeminiError::Http {
                                status,
                                body: format!("cookie unauthorized ({status})"),
                            });
                            continue;
                        }
                        if (status == 400 || status == 405)
                            && let Some(ref acc) = acc_opt
                            && let Ok(tokens) = fetch_page_tokens(&client, acc_opt.as_ref()).await
                        {
                            pool.update_page_tokens_by_id(&acc.id, &tokens);
                            last_err = Some(GeminiError::Http {
                                status,
                                body: "refreshed page tokens".to_owned(),
                            });
                            continue;
                        }
                        if !resp.status().is_success() {
                            let ms = t0.elapsed().as_millis() as u64;
                            let err_body = resp.text().await.unwrap_or_default();
                            emit_usage(
                                &usage_hook,
                                acc_opt.as_ref(),
                                &active_resolved.name,
                                thinking_label.clone(),
                                status,
                                ms,
                                chars_in,
                                0,
                                Some(format!("http_{status}")),
                                None,
                            );
                            last_err = Some(GeminiError::Http {
                                status,
                                body: err_body.chars().take(200).collect(),
                            });
                            if attempt + 1 < max_attempts {
                                tokio::time::sleep(Duration::from_secs(retry_delay)).await;
                            }
                            continue;
                        }
                        if acc_opt.is_some() {
                            pool.set_auth_warning(None);
                        }

                        let mut parser = WrbStreamParser::new();
                        let mut chars_out: usize = 0;
                        let mut emitted_images = false;
                        let mut stream = resp.bytes_stream();
                        let mut hb_iv = tokio::time::interval(Duration::from_secs(2));
                        hb_iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        let mut last_activity = Instant::now();

                        loop {
                            let stall_deadline =
                                tokio::time::Instant::from_std(last_activity + STREAM_STALL_TIMEOUT);
                            tokio::select! {
                                _ = tokio::time::sleep_until(stall_deadline) => {
                                    last_err = Some(GeminiError::Transport(
                                        "stream stall watchdog triggered after 35s".to_owned(),
                                    ));
                                    break;
                                }
                                _ = hb_iv.tick(), if req.emit_heartbeats => {
                                    if tx.send(Ok(StreamEvent::Heartbeat)).await.is_err() {
                                        return;
                                    }
                                }
                                item = stream.next() => {
                                    match item {
                                        Some(Ok(bytes)) => {
                                            let text = String::from_utf8_lossy(&bytes);
                                            match parser.push_chunk_detailed(&text) {
                                                Ok(batch) => {
                                                    if should_refresh_progress(
                                                        !batch.thought_deltas.is_empty(),
                                                        !batch.text_deltas.is_empty(),
                                                        !batch.images.is_empty(),
                                                        false,
                                                    ) {
                                                        last_activity = Instant::now();
                                                    }
                                                    for th in batch.thought_deltas {
                                                        if tx.send(Ok(StreamEvent::Thought(th))).await.is_err() {
                                                            return;
                                                        }
                                                    }
                                                    for d in batch.text_deltas {
                                                        chars_out += d.chars().count();
                                                        if tx.send(Ok(StreamEvent::Delta(d))).await.is_err() {
                                                            return;
                                                        }
                                                    }
                                                    for img in batch.images {
                                                        emitted_images = true;
                                                        if tx.send(Ok(StreamEvent::Image(img))).await.is_err() {
                                                            return;
                                                        }
                                                    }
                                                    if batch.is_final && (chars_out > 0 || emitted_images) {
                                                        let ms = t0.elapsed().as_millis() as u64;
                                                        if let Some(ref acc) = acc_opt {
                                                            pool.record_success(&acc.id, unix_now_secs() as i64);
                                                        }
                                                        emit_usage(
                                                            &usage_hook,
                                                            acc_opt.as_ref(),
                                                            &active_resolved.name,
                                                            thinking_label.clone(),
                                                            200,
                                                            ms,
                                                            chars_in,
                                                            chars_out,
                                                            None,
                                                            None,
                                                        );
                                                        let res_cat = parser
                                                            .resolved_mode_category
                                                            .map(|c| mode_id_to_category_name(c).to_owned());
                                                        let res_think = parser
                                                            .resolved_thinking_level
                                                            .map(|t| think_mode_to_level_name(t).to_owned());
                                                        let downgraded = res_cat.as_deref()
                                                            != Some(active_resolved.mode_category_name.as_str())
                                                            && res_cat.is_some();
                                                        let tel = ResolvedTelemetry {
                                                            requested_model: requested_model_str.clone(),
                                                            resolved_mode_category: res_cat,
                                                            resolved_thinking_level: res_think,
                                                            transport: "stream_generate".to_owned(),
                                                            downgraded,
                                                            fallback_note: parser.model_attribution.clone(),
                                                        };
                                                        let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                                        if let Some(c) = parser.last_cursor.take() {
                                                            let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                                        }
                                                        let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                        return;
                                                    }
                                                    if batch.is_final && chars_out == 0 && !emitted_images {
                                                        let _ = tx.send(Ok(StreamEvent::Done)).await;
                                                        return;
                                                    }
                                                }
                                                Err(e) => {
                                                    let _ = tx.send(Err(e)).await;
                                                    return;
                                                }
                                            }
                                        }
                                        Some(Err(e)) => {
                                            last_err = Some(GeminiError::Transport(e.to_string()));
                                            break;
                                        }
                                        None => {
                                            if let Ok(tail) = parser.finish() {
                                                for d in tail {
                                                    chars_out += d.chars().count();
                                                    let _ = tx.send(Ok(StreamEvent::Delta(d))).await;
                                                }
                                            }
                                            let ms = t0.elapsed().as_millis() as u64;
                                            if let Some(ref acc) = acc_opt {
                                                pool.record_success(&acc.id, unix_now_secs() as i64);
                                            }
                                            emit_usage(
                                                &usage_hook,
                                                acc_opt.as_ref(),
                                                &active_resolved.name,
                                                thinking_label.clone(),
                                                200,
                                                ms,
                                                chars_in,
                                                chars_out,
                                                None,
                                                None,
                                            );
                                            let res_cat = parser
                                                .resolved_mode_category
                                                .map(|c| mode_id_to_category_name(c).to_owned());
                                            let res_think = parser
                                                .resolved_thinking_level
                                                .map(|t| think_mode_to_level_name(t).to_owned());
                                            let downgraded = res_cat.as_deref()
                                                != Some(active_resolved.mode_category_name.as_str())
                                                && res_cat.is_some();
                                            let tel = ResolvedTelemetry {
                                                requested_model: requested_model_str.clone(),
                                                resolved_mode_category: res_cat,
                                                resolved_thinking_level: res_think,
                                                transport: "stream_generate".to_owned(),
                                                downgraded,
                                                fallback_note: if downgraded {
                                                    Some("Dialihkan oleh server Gemini Web saat StreamGenerate.".to_owned())
                                                } else {
                                                    None
                                                },
                                            };
                                            let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
                                            if let Some(c) = parser.last_cursor.take() {
                                                let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
                                            }
                                            let _ = tx.send(Ok(StreamEvent::Done)).await;
                                            return;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        last_err = Some(GeminiError::Transport(e.to_string()));
                    }
                }

                if attempt + 1 < retries {
                    tokio::time::sleep(Duration::from_secs(retry_delay)).await;
                }
            }

            let _ = tx
                .send(Err(last_err.unwrap_or_else(|| {
                    GeminiError::Transport("all attempts failed".to_owned())
                })))
                .await;
        });

        Ok(rx)
    }
}

pub enum ProviderBackend {
    GeminiWeb(Arc<GeminiWebClient>),
    OpenAiCompat(OpenAiCompatConfig),
    GeminiOfficialApi(GeminiOfficialConfig),
}

#[derive(Debug, Clone, Default)]
pub struct GeneratedResponse {
    pub text: String,
    pub thought: Option<String>,
    pub telemetry: Option<ResolvedTelemetry>,
    pub cursor: Option<ConversationCursor>,
    pub images: Vec<crate::types::GeneratedImage>,
}

pub struct ProviderRouter {
    client: Client,
    backends: Vec<ProviderBackend>,
}

impl ProviderRouter {
    pub fn new(backends: Vec<ProviderBackend>) -> Result<Self, GeminiError> {
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(120))
            .pool_max_idle_per_host(2)
            .pool_idle_timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| GeminiError::Transport(e.to_string()))?;
        Ok(Self { client, backends })
    }

    pub fn from_cookies_only(
        accounts: Vec<AccountSession>,
        default_model: String,
        default_bl: String,
    ) -> Result<Self, GeminiError> {
        let pool = Arc::new(AccountPool::new(accounts));
        let web = Arc::new(GeminiWebClient::new(
            pool,
            default_model,
            default_bl,
            None,
            180,
        )?);
        Self::new(vec![ProviderBackend::GeminiWeb(web)])
    }

    pub async fn generate_text_with_failover(
        &self,
        model: &str,
        prompt: &str,
    ) -> Result<String, GeminiError> {
        let (text, _) = self.generate_with_telemetry(model, prompt).await?;
        Ok(text)
    }

    pub async fn generate_with_telemetry(
        &self,
        model: &str,
        prompt: &str,
    ) -> Result<(String, Option<ResolvedTelemetry>), GeminiError> {
        self.generate_with_telemetry_for(model, prompt, None).await
    }

    pub async fn generate_with_telemetry_for(
        &self,
        model: &str,
        prompt: &str,
        account_id: Option<String>,
    ) -> Result<(String, Option<ResolvedTelemetry>), GeminiError> {
        self.generate_with_telemetry_and_files(model, prompt, Vec::new(), account_id)
            .await
    }

    pub async fn stream_generate_with_files(
        &self,
        model: &str,
        prompt: &str,
        file_refs: Vec<String>,
        account_id: Option<String>,
    ) -> Result<mpsc::Receiver<Result<StreamEvent, GeminiError>>, GeminiError> {
        self.stream_generate_with_cursor(model, prompt, file_refs, account_id, None)
            .await
    }

    pub async fn stream_generate_with_cursor(
        &self,
        model: &str,
        prompt: &str,
        file_refs: Vec<String>,
        account_id: Option<String>,
        cursor: Option<ConversationCursor>,
    ) -> Result<mpsc::Receiver<Result<StreamEvent, GeminiError>>, GeminiError> {
        self.stream_generate_with_options(model, prompt, file_refs, account_id, cursor, None, false)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn stream_generate_with_options(
        &self,
        model: &str,
        prompt: &str,
        file_refs: Vec<String>,
        account_id: Option<String>,
        cursor: Option<ConversationCursor>,
        mcp_connector_name: Option<String>,
        is_confirmation_response: bool,
    ) -> Result<mpsc::Receiver<Result<StreamEvent, GeminiError>>, GeminiError> {
        let mut last_err = GeminiError::Transport("no providers configured".to_owned());
        for backend in &self.backends {
            if let ProviderBackend::GeminiWeb(web) = backend {
                let req = GenerationRequest {
                    model: model.to_owned(),
                    prompt: prompt.to_owned(),
                    file_refs: file_refs.clone(),
                    temporary_chats: false,
                    cursor: cursor.clone(),
                    emit_heartbeats: true,
                    account_id: account_id.clone(),
                    session_id: cursor.as_ref().map(|c| c.conversation_id.clone()),
                    mcp_connector_name: mcp_connector_name.clone(),
                    is_confirmation_response,
                };
                match web.stream_generate(req).await {
                    Ok(rx) => return Ok(rx),
                    Err(e) => last_err = e,
                }
            }
        }
        // Fallback for non-GeminiWeb backends: run non-streaming and emit events
        let res = self
            .generate_detailed_with_cursor(model, prompt, file_refs, account_id, cursor)
            .await
            .map_err(|_| last_err)?;
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            if let Some(tel) = res.telemetry {
                let _ = tx.send(Ok(StreamEvent::Telemetry(tel))).await;
            }
            if let Some(th) = res.thought
                && !th.trim().is_empty()
            {
                let _ = tx.send(Ok(StreamEvent::Thought(th))).await;
            }
            if !res.text.is_empty() {
                let _ = tx.send(Ok(StreamEvent::Delta(res.text))).await;
            }
            if let Some(c) = res.cursor {
                let _ = tx.send(Ok(StreamEvent::Cursor(c))).await;
            }
            let _ = tx.send(Ok(StreamEvent::Done)).await;
        });
        Ok(rx)
    }

    pub async fn generate_with_telemetry_and_files(
        &self,
        model: &str,
        prompt: &str,
        file_refs: Vec<String>,
        account_id: Option<String>,
    ) -> Result<(String, Option<ResolvedTelemetry>), GeminiError> {
        let res = self
            .generate_detailed_with_files(model, prompt, file_refs, account_id)
            .await?;
        Ok((res.text, res.telemetry))
    }

    pub async fn generate_detailed_with_files(
        &self,
        model: &str,
        prompt: &str,
        file_refs: Vec<String>,
        account_id: Option<String>,
    ) -> Result<GeneratedResponse, GeminiError> {
        self.generate_detailed_with_cursor(model, prompt, file_refs, account_id, None)
            .await
    }

    pub async fn generate_detailed_with_cursor(
        &self,
        model: &str,
        prompt: &str,
        file_refs: Vec<String>,
        account_id: Option<String>,
        cursor: Option<ConversationCursor>,
    ) -> Result<GeneratedResponse, GeminiError> {
        self.generate_detailed_with_session(model, prompt, file_refs, account_id, cursor, None)
            .await
    }

    pub async fn generate_detailed_with_session(
        &self,
        model: &str,
        prompt: &str,
        file_refs: Vec<String>,
        account_id: Option<String>,
        cursor: Option<ConversationCursor>,
        session_id: Option<String>,
    ) -> Result<GeneratedResponse, GeminiError> {
        let mut last_err = GeminiError::Transport("no providers configured".to_owned());
        for backend in &self.backends {
            match backend {
                ProviderBackend::GeminiWeb(web) => {
                    let req = GenerationRequest {
                        model: model.to_owned(),
                        prompt: prompt.to_owned(),
                        file_refs: file_refs.clone(),
                        temporary_chats: false,
                        cursor: cursor.clone(),
                        emit_heartbeats: false,
                        account_id: account_id.clone(),
                        session_id: session_id.clone(),
                        mcp_connector_name: None,
                        is_confirmation_response: false,
                    };
                    match web.stream_generate(req).await {
                        Ok(mut rx) => {
                            let mut acc = String::new();
                            let mut thought_acc = String::new();
                            let mut tel: Option<ResolvedTelemetry> = None;
                            let mut out_cursor: Option<ConversationCursor> = None;
                            let mut images: Vec<crate::types::GeneratedImage> = Vec::new();
                            let mut stream_err = None;
                            while let Some(ev) = rx.recv().await {
                                match ev {
                                    Ok(StreamEvent::Delta(d)) => acc.push_str(&d),
                                    Ok(StreamEvent::Image(img)) => images.push(img),
                                    Ok(StreamEvent::Thought(th)) => {
                                        if !thought_acc.is_empty() && !thought_acc.ends_with('\n') {
                                            thought_acc.push_str("\n\n");
                                        }
                                        thought_acc.push_str(&th);
                                    }
                                    Ok(StreamEvent::Telemetry(t)) => {
                                        if let Ok(mut g) = web.last_telemetry.write() {
                                            *g = Some(t.clone());
                                        }
                                        tel = Some(t);
                                    }
                                    Ok(StreamEvent::Cursor(c)) => {
                                        out_cursor = Some(c);
                                    }
                                    Ok(StreamEvent::Done) => {
                                        return Ok(GeneratedResponse {
                                            text: acc,
                                            thought: if thought_acc.trim().is_empty() {
                                                None
                                            } else {
                                                Some(thought_acc)
                                            },
                                            telemetry: tel,
                                            cursor: out_cursor,
                                            images,
                                        });
                                    }
                                    Ok(_) => {}
                                    Err(e) => {
                                        stream_err = Some(e);
                                        break;
                                    }
                                }
                            }
                            if let Some(e) = stream_err {
                                last_err = e;
                            } else if !acc.is_empty() || !images.is_empty() {
                                return Ok(GeneratedResponse {
                                    text: acc,
                                    thought: if thought_acc.trim().is_empty() {
                                        None
                                    } else {
                                        Some(thought_acc)
                                    },
                                    telemetry: tel,
                                    cursor: out_cursor,
                                    images,
                                });
                            }
                        }
                        Err(e) => last_err = e,
                    }
                }
                ProviderBackend::OpenAiCompat(cfg) => {
                    let url = format!("{}/chat/completions", cfg.base_url.trim_end_matches('/'));
                    let target_model = if model.is_empty() {
                        &cfg.default_model
                    } else {
                        model
                    };
                    let body = serde_json::json!({
                        "model": target_model,
                        "messages": [{"role": "user", "content": prompt}],
                        "stream": false
                    });
                    let mut req = self.client.post(&url).json(&body);
                    if !cfg.api_key.is_empty() {
                        req = req.bearer_auth(&cfg.api_key);
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(json) = resp.json::<serde_json::Value>().await
                                && let Some(msg) = json.pointer("/choices/0/message")
                                && let Some(txt) = msg.get("content").and_then(|v| v.as_str())
                            {
                                let thought = msg
                                    .get("reasoning_content")
                                    .and_then(|v| v.as_str())
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_owned);
                                return Ok(GeneratedResponse {
                                    text: txt.to_owned(),
                                    thought,
                                    telemetry: None,
                                    cursor: None,
                                    images: Vec::new(),
                                });
                            }
                        }
                        Ok(resp) => {
                            last_err = GeminiError::Http {
                                status: resp.status().as_u16(),
                                body: "openai-compat error".to_owned(),
                            };
                        }
                        Err(e) => last_err = GeminiError::Transport(e.to_string()),
                    }
                }
                ProviderBackend::GeminiOfficialApi(cfg) => {
                    let url = format!(
                        "{}/v1beta/models/{}:generateContent?key={}",
                        cfg.base_url.trim_end_matches('/'),
                        model,
                        cfg.api_key
                    );
                    let body = serde_json::json!({
                        "contents": [{"role": "user", "parts": [{"text": prompt}]}]
                    });
                    match self.client.post(&url).json(&body).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(json) = resp.json::<serde_json::Value>().await
                                && let Some(txt) = json
                                    .pointer("/candidates/0/content/parts/0/text")
                                    .and_then(|v| v.as_str())
                            {
                                return Ok(GeneratedResponse {
                                    text: txt.to_owned(),
                                    thought: None,
                                    telemetry: None,
                                    cursor: None,
                                    images: Vec::new(),
                                });
                            }
                        }
                        Ok(resp) => {
                            last_err = GeminiError::Http {
                                status: resp.status().as_u16(),
                                body: "gemini official api error".to_owned(),
                            };
                        }
                        Err(e) => last_err = GeminiError::Transport(e.to_string()),
                    }
                }
            }
        }
        Err(last_err)
    }

    pub async fn generate_images(
        &self,
        model: &str,
        prompt: &str,
        aspect_ratio: Option<&str>,
        reference_images: Vec<crate::multimodal::ImageInput>,
        account_id: Option<String>,
        policy: Option<&omni_egress::EgressPolicy>,
    ) -> Result<
        (
            Vec<crate::multimodal::DownloadedImage>,
            String,
            Option<ResolvedTelemetry>,
        ),
        GeminiError,
    > {
        let web = self
            .backends
            .iter()
            .find_map(|b| match b {
                ProviderBackend::GeminiWeb(w) => Some(w),
                _ => None,
            })
            .ok_or_else(|| {
                GeminiError::Transport(
                    "no GeminiWeb backend configured for image generation".to_owned(),
                )
            })?;

        let account = if let Some(ref id) = account_id {
            web.pool.get_by_id(id)
        } else {
            web.pool.select().map(|(_, s)| s)
        }
        .ok_or_else(|| {
            GeminiError::Transport("no active account session for image generation".to_owned())
        })?;

        let mut file_refs: Vec<String> = Vec::new();
        for input in reference_images {
            let (bytes, mime) = match input {
                crate::multimodal::ImageInput::Bytes(b, m) => (b, m),
                other @ crate::multimodal::ImageInput::Url(..) => {
                    let pol = policy.ok_or_else(|| {
                        GeminiError::Transport(
                            "egress policy required to fetch reference image URL".to_owned(),
                        )
                    })?;
                    crate::multimodal::resolve_image_input(&other, pol).await?
                }
            };
            let file_ref = crate::multimodal::upload_image_scotty(
                &self.client,
                Some(&account),
                bytes,
                &mime,
            )
            .await?;
            file_refs.push(file_ref);
        }

        let trimmed = prompt.trim();
        let ar_clause = aspect_ratio
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| format!(" with aspect ratio {s}"))
            .unwrap_or_default();
        let formatted_prompt = if file_refs.is_empty() {
            format!("Generate an image{ar_clause}: {trimmed}")
        } else {
            format!(
                "Based on the attached reference image(s), generate/edit an image{ar_clause}: {trimmed}"
            )
        };

        let req = GenerationRequest {
            model: model.to_owned(),
            prompt: formatted_prompt,
            file_refs,
            temporary_chats: false,
            cursor: None,
            emit_heartbeats: false,
            account_id: Some(account.id.clone()),
            session_id: None,
            mcp_connector_name: None,
            is_confirmation_response: false,
        };

        let mut rx = web.stream_generate(req).await?;
        let mut caption = String::new();
        let mut generated: Vec<crate::types::GeneratedImage> = Vec::new();
        let mut tel: Option<ResolvedTelemetry> = None;
        let mut stream_err: Option<GeminiError> = None;

        while let Some(ev) = rx.recv().await {
            match ev {
                Ok(StreamEvent::Delta(d)) => caption.push_str(&d),
                Ok(StreamEvent::Image(img)) => generated.push(img),
                Ok(StreamEvent::Telemetry(t)) => {
                    if let Ok(mut g) = web.last_telemetry.write() {
                        *g = Some(t.clone());
                    }
                    tel = Some(t);
                }
                Ok(StreamEvent::Done) => break,
                Ok(_) => {}
                Err(e) => {
                    stream_err = Some(e);
                    break;
                }
            }
        }

        if let Some(e) = stream_err {
            return Err(e);
        }

        let mut downloaded = Vec::with_capacity(generated.len());
        for img in &generated {
            let dl = crate::multimodal::download_generated_image(
                &self.client,
                &account,
                img,
                policy,
            )
            .await?;
            downloaded.push(dl);
        }

        Ok((downloaded, caption, tel))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn test_provider_router_failover_to_openai_compat() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut s, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = s.read(&mut buf).await;
                let payload = r#"{"choices":[{"message":{"content":"fallback-ok"}}]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = s.write_all(resp.as_bytes()).await;
            }
        });

        let router = ProviderRouter::new(vec![ProviderBackend::OpenAiCompat(OpenAiCompatConfig {
            name: "mock-ollama".to_owned(),
            base_url: format!("http://127.0.0.1:{port}/v1"),
            api_key: String::new(),
            default_model: "llama3".to_owned(),
        })])
        .unwrap();

        let out = router
            .generate_text_with_failover("llama3", "hi")
            .await
            .unwrap();
        assert_eq!(out, "fallback-ok");
    }

    #[test]
    fn test_webchannel_watchdog_prevents_keepalive_infinite_hang() {
        // Empty noop keepalives / duplicate metadata frames must NEVER refresh progress.
        assert!(!should_refresh_progress(false, false, false, false));
        assert!(should_refresh_progress(true, false, false, false));
        assert!(should_refresh_progress(false, true, false, false));
        assert!(should_refresh_progress(false, false, true, false));
        assert!(should_refresh_progress(false, false, false, true));

        let (no_progress, no_output_cap) = webchannel_watchdog_timeouts(true, false, true, true);
        assert_eq!(no_progress, Duration::from_secs(120));
        assert_eq!(no_output_cap, Duration::from_secs(180));

        // Even if thinking deltas keep refreshing `last_real_progress` every 10s,
        // the deadline is still bounded by `attempt_start + no_output_cap` while `emitted_any == false`.
        let start = Instant::now();
        let after_170s = start + Duration::from_secs(170);
        let d_thought_only = next_webchannel_stall_deadline(
            after_170s,
            start,
            5,
            false,
            Duration::from_secs(75),
            no_progress,
            no_output_cap,
        );
        assert_eq!(d_thought_only, start + no_output_cap);

        // Zero real progress frames (`frames_seen == 0`) must stay bounded by `wc_zero_frame_timeout`
        // (e.g. 18s fast GGRAPH -> OXYGEN failover) and NEVER jump to `no_progress` (105-120s).
        let d_zero_progress = next_webchannel_stall_deadline(
            start,
            start,
            0,
            false,
            Duration::from_secs(18),
            no_progress,
            no_output_cap,
        );
        assert_eq!(d_zero_progress, start + Duration::from_secs(18));

        // Once real visible output is emitted, normal `no_progress` rolling deadline applies.
        let d_streaming = next_webchannel_stall_deadline(
            after_170s,
            start,
            5,
            true,
            Duration::from_secs(75),
            no_progress,
            no_output_cap,
        );
        assert_eq!(d_streaming, after_170s + no_progress);
    }

    #[test]
    fn test_oxygen_first_attempt_order_and_no_silent_thinking_downgrade() {
        let policy = WebChannelPolicy::default();
        assert!(policy.oxygen_first_chat);
        assert!(policy.disable_consumer_memory);
        assert_eq!(policy.interface_locale, "en");

        // 1. Chat Mode Neon High: OXYGEN first, GGRAPH fallback, BOTH strictly at EXTENDED (no silent downgrade to STANDARD)
        let attempts = build_webchannel_attempts(
            false,
            false,
            "THINKING_LEVEL_EXTENDED",
            2,
            false,
            &policy,
        );
        assert_eq!(attempts.len(), 2);
        assert_eq!(
            attempts[0],
            (
                "THINKING_LEVEL_EXTENDED".to_owned(),
                2,
                Some("FEATURE_MODE_REMY".to_owned())
            )
        );
        assert_eq!(attempts[1], ("THINKING_LEVEL_EXTENDED".to_owned(), 2, None));
        assert!(
            attempts.iter().all(|(lvl, _, _)| lvl == "THINKING_LEVEL_EXTENDED"),
            "must never silently downgrade High thinking to Low"
        );

        // 2. Task Mode (`*-task`): respects Gemini Web server lock to THINKING_LEVEL_STANDARD
        let task_attempts = build_webchannel_attempts(
            true,
            false,
            "THINKING_LEVEL_EXTENDED",
            2,
            false,
            &policy,
        );
        assert_eq!(
            task_attempts,
            vec![(
                "THINKING_LEVEL_STANDARD".to_owned(),
                1,
                Some("FEATURE_MODE_REMY".to_owned())
            )]
        );

        // 3. Coding Gem (`botId`) routes GGRAPH first (since botId requires GGRAPH), OXYGEN fallback, preserving EXTENDED
        let gem_policy = WebChannelPolicy {
            coding_gem_id: Some("gem_coding_123".to_owned()),
            ..policy
        };
        let gem_attempts = build_webchannel_attempts(
            false,
            false,
            "THINKING_LEVEL_EXTENDED",
            2,
            false,
            &gem_policy,
        );
        assert_eq!(gem_attempts[0].2, None);
        assert_eq!(gem_attempts[1].2.as_deref(), Some("FEATURE_MODE_REMY"));
        assert!(gem_attempts.iter().all(|(lvl, _, _)| lvl == "THINKING_LEVEL_EXTENDED"));

        // 4. Opt-in last-resort step-down appends STANDARD only after OXYGEN & GGRAPH at requested level
        let stepdown_attempts = build_webchannel_attempts_with_stepdown(
            false,
            false,
            "THINKING_LEVEL_EXTENDED",
            2,
            false,
            &WebChannelPolicy::default(),
            true,
        );
        assert_eq!(stepdown_attempts.len(), 3);
        assert_eq!(stepdown_attempts[0].0, "THINKING_LEVEL_EXTENDED");
        assert_eq!(stepdown_attempts[1].0, "THINKING_LEVEL_EXTENDED");
        assert_eq!(
            stepdown_attempts[2],
            (
                "THINKING_LEVEL_STANDARD".to_owned(),
                1,
                Some("FEATURE_MODE_REMY".to_owned())
            )
        );
    }
}
