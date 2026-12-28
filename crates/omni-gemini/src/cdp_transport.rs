//! Built-in Persistent Warm Chromium CDP Transport (`NativeBrowserEngine`).
//!
//! Eliminates the need for an external Chrome/Edge extension while bypassing Google DBSC
//! (Device Bound Session Credentials) cleanly and eliminating MV3 service-worker suspension
//! and Edge Sleeping Tabs throttling.
//!
//! Architecture:
//! - Launches a single persistent headless Chromium/Edge process per bound profile directory
//!   with anti-throttling flags (`--headless=new --disable-background-timer-throttling
//!   --disable-renderer-backgrounding --disable-backgrounding-occluded-windows`).
//! - Keeps one warm `gemini.google.com` page per `auth_user` slot (`0`, `1`, `3`, `5`, ...)
//!   connected over a persistent multiplexed CDP WebSocket (`Runtime.addBinding`).
//! - Streaming chunks flow from Chromium `fetch().body.getReader()` -> `window.__omniStreamEmit`
//!   -> CDP `Runtime.bindingCalled` -> Tokio `mpsc::Sender<RelayChunkEvent>` in < 1 ms.
//! - Dropping `NativeJobGuard` immediately triggers `AbortController.abort()` inside Chromium
//!   (used for early-completion on `is_final` and cancellation on client disconnect/timeout).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use crate::catalog::{
    AccountCatalog, DEFAULT_BOOTSTRAP_QUERY_SIG, DEFAULT_USAGE_QUERY_SIG, RealtimeUsageQuota,
    parse_usage_quota_payload, parse_viewer_status,
};
use crate::cdp_renew::{
    CdpCookie, RenewedCookies, extract_google_cookie_string, find_chromium_binary,
    parse_devtools_active_port, sanitize_profile_id,
};
use crate::extension_relay::RelayChunkEvent;

pub const DEFAULT_NATIVE_PROFILE_ID: &str = "native-default";
const BINDING_NAME: &str = "__omniStreamEmit";
const USAGE_QUERY_VARS_JSON: &str = r#"{"includeUsageLimits":true,"g1Request":{"entrypoints":["GEMINI_USAGE_SETTINGS_UPGRADE_BANNER"]},"workspaceRequest":{"recommendationsForSurfaceRequests":[{"recommendationSurface":{"rpOnramp":"GEMINI_CHAT_USAGE_LIMITS_UPSELL","version":"1"},"maxRecommendationCount":1}]}}"#;

#[derive(Debug, Clone)]
pub struct NativeStreamRequest {
    pub job_id: String,
    pub auth_user: Option<String>,
    pub url: String,
    pub body: String,
    pub jspb_header: String,
    pub model: String,
    pub account_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NativeWebChannelRequest {
    pub job_id: String,
    pub auth_user: Option<String>,
    pub auth_header: String,
    pub bin_525001261: String,
    pub prompt: String,
    pub mode_id: Option<String>,
    pub mode_category: String,
    pub thinking_level: String,
    pub mode_variant_id: Option<String>,
    pub routing_variant_id: Option<String>,
    pub interface_locale: String,
    pub disable_consumer_memory: bool,
    pub smart_model_selection: bool,
    pub coding_gem_id: Option<String>,
    pub disable_builtin_tools: bool,
    pub temporary_chat: bool,
    pub conversation_id: Option<String>,
    pub parent_request_id: Option<String>,
    pub parent_response_id: Option<String>,
    pub task_mode: bool,
    pub feature_mode: Option<String>,
    pub mcp_connector_name: Option<String>,
    pub is_confirmation_response: bool,
    pub persisted_query_id: String,
    pub model: String,
    pub account_id: Option<String>,
    pub attachments: Vec<crate::multimodal::WebChannelAttachment>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct NativeEngineStats {
    pub available: bool,
    pub chromium_path: Option<String>,
    pub active_profiles: Vec<String>,
    pub bound_profiles: Vec<String>,
    pub warm_pages: usize,
    pub jobs_dispatched: u64,
    pub jobs_succeeded: u64,
    pub jobs_failed: u64,
    pub avg_ttft_ms: u64,
    pub avg_total_ms: u64,
    pub last_ttft_ms: Option<u64>,
    pub last_total_ms: Option<u64>,
    pub last_model: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NativeCatalogSyncResult {
    pub profile_id: String,
    pub auth_user: String,
    pub authenticated: bool,
    pub xsrf_token: Option<String>,
    pub gemini_bl: Option<String>,
    pub cookies: Option<RenewedCookies>,
    pub catalog: Option<AccountCatalog>,
    pub quota: Option<RealtimeUsageQuota>,
}

enum PageCmd {
    DispatchStream {
        job_id: String,
        url: String,
        body: String,
        jspb_header: String,
        auth_user: String,
        tx: mpsc::Sender<RelayChunkEvent>,
    },
    DispatchWebChannel {
        job_id: String,
        cfg_json: String,
        tx: mpsc::Sender<RelayChunkEvent>,
    },
    AbortJob {
        job_id: String,
    },
    ScheduleDrain {
        job_id: String,
        delay_ms: u64,
    },
    EvalJson {
        expression: String,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    GetCookies {
        reply: oneshot::Sender<Result<Vec<CdpCookie>, String>>,
    },
    Shutdown,
}

/// Automatically aborts the in-browser `fetch()` via `AbortController` if the consumer
/// finishes early (e.g. `is_final` early-complete), disconnects, or times out.
pub struct NativeJobGuard {
    cmd_tx: mpsc::Sender<PageCmd>,
    job_id: String,
    completed: bool,
}

impl NativeJobGuard {
    pub fn mark_completed(&mut self) {
        self.completed = true;
    }
}

impl Drop for NativeJobGuard {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self.cmd_tx.try_send(PageCmd::AbortJob {
                job_id: self.job_id.clone(),
            });
        } else {
            // Allow 4s for trailing history-commit drain, then guarantee cleanup so controllers never leak
            let _ = self.cmd_tx.try_send(PageCmd::ScheduleDrain {
                job_id: self.job_id.clone(),
                delay_ms: 4000,
            });
        }
    }
}

struct WarmPage {
    cmd_tx: mpsc::Sender<PageCmd>,
    alive: Arc<std::sync::atomic::AtomicBool>,
}

impl WarmPage {
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Relaxed) && !self.cmd_tx.is_closed()
    }
}

struct WarmBrowser {
    child: Child,
    port: u16,
    pages: HashMap<String, WarmPage>,
    #[cfg(windows)]
    _win_job: Option<win32job::Job>,
}

impl WarmBrowser {
    fn is_running(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    async fn kill(&mut self) {
        for (_, page) in self.pages.drain() {
            let _ = page.cmd_tx.try_send(PageCmd::Shutdown);
        }
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

#[derive(Default)]
struct EngineMetrics {
    jobs_dispatched: u64,
    jobs_succeeded: u64,
    jobs_failed: u64,
    ttft_sum_ms: u64,
    ttft_count: u64,
    total_sum_ms: u64,
    total_count: u64,
    last_ttft_ms: Option<u64>,
    last_total_ms: Option<u64>,
    last_model: Option<String>,
    last_error: Option<String>,
}

pub struct NativeBrowserEngine {
    profiles_root: PathBuf,
    browsers: Arc<AsyncMutex<HashMap<String, WarmBrowser>>>,
    profile_locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    metrics: Mutex<EngineMetrics>,
}

impl NativeBrowserEngine {
    pub fn new(profiles_root: PathBuf) -> Self {
        Self {
            profiles_root,
            browsers: Arc::new(AsyncMutex::new(HashMap::new())),
            profile_locks: Mutex::new(HashMap::new()),
            metrics: Mutex::new(EngineMetrics::default()),
        }
    }

    pub fn profiles_root(&self) -> &Path {
        &self.profiles_root
    }

    pub fn profile_dir(&self, profile_id: &str) -> Result<PathBuf, String> {
        let safe = sanitize_profile_id(profile_id)?;
        Ok(self.profiles_root.join(safe))
    }

    pub fn profile_has_session(dir: &Path) -> bool {
        if !dir.is_dir() {
            return false;
        }
        let has_nonempty = |p: PathBuf| {
            std::fs::metadata(p)
                .map(|m| m.is_file() && m.len() > 0)
                .unwrap_or(false)
        };
        has_nonempty(dir.join("Default").join("Network").join("Cookies"))
            || has_nonempty(dir.join("Default").join("Cookies"))
    }

    pub fn list_bound_profiles(&self) -> Vec<String> {
        let Ok(rd) = std::fs::read_dir(&self.profiles_root) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for entry in rd.flatten() {
            let p = entry.path();
            if Self::profile_has_session(&p)
                && let Some(name) = entry.file_name().to_str()
            {
                out.push(name.to_owned());
            }
        }
        out.sort();
        out
    }

    /// Resolves which native Chromium profile should serve an account:
    /// 1. Dedicated `cdp-profiles/<account_id>` if it exists and has a session.
    /// 2. Unified multi-account `cdp-profiles/native-default` if it exists and has a session.
    pub fn resolve_profile_for_account(&self, account_id: Option<&str>) -> Option<String> {
        if let Some(aid) = account_id.map(str::trim).filter(|s| !s.is_empty())
            && let Ok(dir) = self.profile_dir(aid)
            && Self::profile_has_session(&dir)
        {
            return Some(aid.to_owned());
        }
        if let Ok(default_dir) = self.profile_dir(DEFAULT_NATIVE_PROFILE_ID)
            && Self::profile_has_session(&default_dir)
        {
            return Some(DEFAULT_NATIVE_PROFILE_ID.to_owned());
        }
        None
    }

    pub fn has_any_bound_profile(&self) -> bool {
        !self.list_bound_profiles().is_empty()
    }

    pub fn is_available(&self) -> bool {
        find_chromium_binary().is_some()
    }

    pub async fn stats_snapshot(&self) -> NativeEngineStats {
        let chromium = find_chromium_binary().map(|p| p.display().to_string());
        let bound_profiles = self.list_bound_profiles();
        let (active_profiles, warm_pages) = {
            let mut g = self.browsers.lock().await;
            let mut active = Vec::new();
            let mut pages = 0usize;
            for (k, b) in g.iter_mut() {
                if b.is_running() {
                    active.push(k.clone());
                    pages += b.pages.values().filter(|p| p.is_alive()).count();
                }
            }
            active.sort();
            (active, pages)
        };
        let m = self.metrics.lock().ok();
        let (
            jobs_dispatched,
            jobs_succeeded,
            jobs_failed,
            avg_ttft_ms,
            avg_total_ms,
            last_ttft_ms,
            last_total_ms,
            last_model,
            last_error,
        ) = match m {
            Some(g) => (
                g.jobs_dispatched,
                g.jobs_succeeded,
                g.jobs_failed,
                g.ttft_sum_ms.checked_div(g.ttft_count).unwrap_or(0),
                g.total_sum_ms.checked_div(g.total_count).unwrap_or(0),
                g.last_ttft_ms,
                g.last_total_ms,
                g.last_model.clone(),
                g.last_error.clone(),
            ),
            None => (0, 0, 0, 0, 0, None, None, None, None),
        };
        NativeEngineStats {
            available: chromium.is_some(),
            chromium_path: chromium,
            active_profiles,
            bound_profiles,
            warm_pages,
            jobs_dispatched,
            jobs_succeeded,
            jobs_failed,
            avg_ttft_ms,
            avg_total_ms,
            last_ttft_ms,
            last_total_ms,
            last_model,
            last_error,
        }
    }

    pub fn record_success(&self, model: &str, ttft_ms: Option<u64>, total_ms: u64) {
        if let Ok(mut g) = self.metrics.lock() {
            g.jobs_succeeded = g.jobs_succeeded.saturating_add(1);
            g.total_sum_ms = g.total_sum_ms.saturating_add(total_ms);
            g.total_count = g.total_count.saturating_add(1);
            g.last_total_ms = Some(total_ms);
            if let Some(t) = ttft_ms {
                g.ttft_sum_ms = g.ttft_sum_ms.saturating_add(t);
                g.ttft_count = g.ttft_count.saturating_add(1);
                g.last_ttft_ms = Some(t);
            }
            g.last_model = Some(model.to_owned());
            g.last_error = None;
        }
    }

    pub fn record_failure(&self, model: &str, err: String) {
        if let Ok(mut g) = self.metrics.lock() {
            g.jobs_failed = g.jobs_failed.saturating_add(1);
            g.last_model = Some(model.to_owned());
            g.last_error = Some(err);
        }
    }

    fn profile_lock(&self, profile_id: &str) -> Arc<AsyncMutex<()>> {
        let mut g = self.profile_locks.lock().expect("profile locks");
        Arc::clone(
            g.entry(profile_id.to_owned())
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    /// Stops any warm headless browser holding `profile_id` (required before interactive login).
    pub async fn stop_profile(&self, profile_id: &str) {
        let mut g = self.browsers.lock().await;
        if let Some(mut b) = g.remove(profile_id) {
            b.kill().await;
        }
    }

    /// Gracefully shuts down all managed headless Chromium processes on daemon exit.
    pub async fn shutdown_all(&self) {
        let mut g = self.browsers.lock().await;
        for (_, mut b) in g.drain() {
            b.kill().await;
        }
    }

    /// Pre-warms a bound profile and its `auth_user` page so the first API call has zero boot latency.
    pub async fn warm_profile(
        &self,
        profile_id: &str,
        auth_user: Option<&str>,
    ) -> Result<(), String> {
        let _ = self.ensure_warm_page(profile_id, auth_user).await?;
        Ok(())
    }

    /// Dispatches a live streaming `StreamGenerate` request inside the warm headless Chromium page
    /// over persistent CDP WebSocket (`Runtime.addBinding`).
    pub async fn dispatch_stream(
        &self,
        profile_id: &str,
        req: NativeStreamRequest,
    ) -> Result<(mpsc::Receiver<RelayChunkEvent>, NativeJobGuard), String> {
        if let Ok(mut g) = self.metrics.lock() {
            g.jobs_dispatched = g.jobs_dispatched.saturating_add(1);
            g.last_model = Some(req.model.clone());
        }
        let norm_au = norm_auth_user(req.auth_user.as_deref());
        let cmd_tx = self.ensure_warm_page(profile_id, Some(&norm_au)).await?;
        let (chunk_tx, chunk_rx) = mpsc::channel(128);
        let job_id = if req.job_id.trim().is_empty() {
            Uuid::new_v4().to_string()
        } else {
            req.job_id
        };
        cmd_tx
            .send(PageCmd::DispatchStream {
                job_id: job_id.clone(),
                url: req.url,
                body: req.body,
                jspb_header: req.jspb_header,
                auth_user: norm_au,
                tx: chunk_tx,
            })
            .await
            .map_err(|_| "warm browser page channel closed".to_owned())?;

        Ok((
            chunk_rx,
            NativeJobGuard {
                cmd_tx,
                job_id,
                completed: false,
            },
        ))
    }

    /// Dispatches a live streaming Gemini Web 2026 `executeGraphqlStream` (WebChannel VER=8)
    /// request inside the warm Chromium page — matching Gemini Web UI's native 2–5s latency.
    pub async fn dispatch_webchannel(
        &self,
        profile_id: &str,
        req: NativeWebChannelRequest,
    ) -> Result<(mpsc::Receiver<RelayChunkEvent>, NativeJobGuard), String> {
        if let Ok(mut g) = self.metrics.lock() {
            g.jobs_dispatched = g.jobs_dispatched.saturating_add(1);
            g.last_model = Some(req.model.clone());
        }
        let norm_au = norm_auth_user(req.auth_user.as_deref());
        let cmd_tx = self.ensure_warm_page(profile_id, Some(&norm_au)).await?;
        let (chunk_tx, chunk_rx) = mpsc::channel(128);
        let job_id = if req.job_id.trim().is_empty() {
            Uuid::new_v4().to_string()
        } else {
            req.job_id
        };
        let cfg_val = json!({
            "auth": req.auth_header,
            "authUser": norm_au,
            "bin525001261": req.bin_525001261,
            "prompt": req.prompt,
            "modeId": req.mode_id,
            "modeCategory": req.mode_category,
            "thinkingLevel": req.thinking_level,
            "modeVariantId": req.mode_variant_id,
            "routingVariantId": req.routing_variant_id,
            "interfaceLocale": req.interface_locale,
            "disableConsumerMemory": req.disable_consumer_memory,
            "smartModelSelection": req.smart_model_selection,
            "codingGemId": req.coding_gem_id,
            "disableBuiltinTools": req.disable_builtin_tools,
            "temporaryChat": req.temporary_chat,
            "conversationId": req.conversation_id,
            "parentRequestId": req.parent_request_id,
            "parentResponseId": req.parent_response_id,
            "taskMode": req.task_mode,
            "featureMode": req.feature_mode,
            "mcpConnectorName": req.mcp_connector_name,
            "isConfirmationResponse": req.is_confirmation_response,
            "persistedQueryId": req.persisted_query_id,
            "attachments": req.attachments,
        });
        let cfg_json = serde_json::to_string(&cfg_val).map_err(|e| e.to_string())?;
        cmd_tx
            .send(PageCmd::DispatchWebChannel {
                job_id: job_id.clone(),
                cfg_json,
                tx: chunk_tx,
            })
            .await
            .map_err(|_| "warm browser page channel closed".to_owned())?;

        Ok((
            chunk_rx,
            NativeJobGuard {
                cmd_tx,
                job_id,
                completed: false,
            },
        ))
    }

    /// Fetches live authenticated model catalog, usage quota, page tokens (`SNlM0e`/`cfb2h`),
    /// and cookies directly from inside the warm same-origin Chromium page (zero 401 DBSC errors).
    pub async fn sync_catalog_and_cookies(
        &self,
        profile_id: &str,
        auth_user: Option<&str>,
        bootstrap_sig: Option<&str>,
    ) -> Result<NativeCatalogSyncResult, String> {
        let norm_au = norm_auth_user(auth_user);
        let cmd_tx = self.ensure_warm_page(profile_id, Some(&norm_au)).await?;

        let sig = bootstrap_sig
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_BOOTSTRAP_QUERY_SIG);
        let usage_sig = DEFAULT_USAGE_QUERY_SIG;
        let prefix = if norm_au == "0" {
            String::new()
        } else {
            format!("/u/{norm_au}")
        };
        let sig_json = serde_json::to_string(sig).unwrap_or_else(|_| "\"\"".to_owned());
        let usage_sig_json = serde_json::to_string(usage_sig).unwrap_or_else(|_| "\"\"".to_owned());
        let usage_vars_json = serde_json::to_string(USAGE_QUERY_VARS_JSON)
            .unwrap_or_else(|_| "\"{}\"".to_owned());
        let prefix_json = serde_json::to_string(&prefix).unwrap_or_else(|_| "\"\"".to_owned());
        let au_json = serde_json::to_string(&norm_au).unwrap_or_else(|_| "\"0\"".to_owned());

        let expr = format!(
            r#"(async () => {{
                const prefix = {prefix_json};
                const au = {au_json};
                const wiz = window.WIZ_global_data || {{}};
                const hdrs = {{ 'Accept': 'application/json', 'X-Same-Domain': '1' }};
                if (au && au !== '0') hdrs['X-Goog-AuthUser'] = au;
                let catRaw = null, catStatus = 0;
                try {{
                    const r = await fetch(prefix + '/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery?query_signature=' + encodeURIComponent({sig_json}), {{
                        credentials: 'same-origin', headers: hdrs
                    }});
                    catStatus = r.status;
                    if (r.ok) catRaw = await r.text();
                }} catch {{}}
                let quotaRaw = null, quotaStatus = 0;
                try {{
                    const r2 = await fetch(
                        prefix + '/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery?query_signature='
                            + encodeURIComponent({usage_sig_json})
                            + '&variables=' + encodeURIComponent({usage_vars_json}),
                        {{ credentials: 'same-origin', headers: hdrs }}
                    );
                    quotaStatus = r2.status;
                    if (r2.ok) quotaRaw = await r2.text();
                }} catch {{}}
                return {{
                    href: location.href,
                    xsrf: wiz.SNlM0e || null,
                    bl: wiz.cfb2h || null,
                    catStatus,
                    catRaw,
                    quotaStatus,
                    quotaRaw
                }};
            }})()"#
        );

        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx
            .send(PageCmd::EvalJson {
                expression: expr,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "warm page closed during sync".to_owned())?;
        let val = tokio::time::timeout(Duration::from_secs(20), reply_rx)
            .await
            .map_err(|_| "native catalog sync timed out".to_owned())?
            .map_err(|_| "native catalog sync cancelled".to_owned())??;

        let xsrf_token = val
            .get("xsrf")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let gemini_bl = val
            .get("bl")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let catalog = val
            .get("catRaw")
            .and_then(Value::as_str)
            .and_then(|raw| {
                let clean = raw
                    .trim_start()
                    .strip_prefix(")]}'")
                    .map(str::trim_start)
                    .unwrap_or(raw);
                serde_json::from_str::<Value>(clean).ok()
            })
            .map(|parsed| parse_viewer_status(&parsed, "native_engine_live", sig, gemini_bl.clone()));

        let quota = val.get("quotaRaw").and_then(Value::as_str).and_then(|raw| {
            parse_usage_quota_payload(raw, crate::cookies::unix_now_secs()).ok()
        });

        let (ck_tx, ck_rx) = oneshot::channel();
        let cookies = if cmd_tx.send(PageCmd::GetCookies { reply: ck_tx }).await.is_ok() {
            tokio::time::timeout(Duration::from_secs(8), ck_rx)
                .await
                .ok()
                .and_then(Result::ok)
                .and_then(Result::ok)
                .and_then(|list| extract_google_cookie_string(&list))
        } else {
            None
        };

        let authenticated = catalog
            .as_ref()
            .map(|c| c.authenticated)
            .unwrap_or(false)
            || (xsrf_token.is_some() && cookies.is_some());

        Ok(NativeCatalogSyncResult {
            profile_id: profile_id.to_owned(),
            auth_user: norm_au,
            authenticated,
            xsrf_token,
            gemini_bl,
            cookies,
            catalog,
            quota,
        })
    }

    /// Fetches real-time 5-hour & weekly usage quota directly inside the warm same-origin
    /// Chromium page (zero 401 DBSC errors). Automatically retries by discovering the live
    /// `UsagePageQuery` signature from `/usage` if Google rotated the default query signature.
    pub async fn fetch_usage_quota(
        &self,
        profile_id: &str,
        auth_user: Option<&str>,
        usage_sig: Option<&str>,
    ) -> Result<RealtimeUsageQuota, String> {
        let norm_au = norm_auth_user(auth_user);
        let cmd_tx = self.ensure_warm_page(profile_id, Some(&norm_au)).await?;
        let sig = usage_sig
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_USAGE_QUERY_SIG);
        let prefix = if norm_au == "0" {
            String::new()
        } else {
            format!("/u/{norm_au}")
        };
        let sig_json = serde_json::to_string(sig).unwrap_or_else(|_| "\"\"".to_owned());
        let vars_json = serde_json::to_string(USAGE_QUERY_VARS_JSON)
            .unwrap_or_else(|_| "\"{}\"".to_owned());
        let prefix_json = serde_json::to_string(&prefix).unwrap_or_else(|_| "\"\"".to_owned());
        let au_json = serde_json::to_string(&norm_au).unwrap_or_else(|_| "\"0\"".to_owned());

        let expr = format!(
            r#"(async () => {{
                const prefix = {prefix_json};
                const au = {au_json};
                const vars = {vars_json};
                const hdrs = {{ 'Accept': 'application/json', 'X-Same-Domain': '1' }};
                if (au && au !== '0') hdrs['X-Goog-AuthUser'] = au;
                const callQ = async (qsig) => {{
                    const r = await fetch(
                        prefix + '/_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery?query_signature='
                            + encodeURIComponent(qsig)
                            + '&variables=' + encodeURIComponent(vars),
                        {{ credentials: 'same-origin', cache: 'no-store', headers: hdrs }}
                    );
                    const text = await r.text();
                    return {{ status: r.status, ok: r.ok, text }};
                }};
                let res = await callQ({sig_json});
                if (!res.ok && (res.status === 400 || res.status === 404)) {{
                    try {{
                        const html = await (await fetch(prefix + '/usage', {{ credentials: 'same-origin' }})).text();
                        const m = html.match(/UsagePageQuery[\s\S]{{0,300}}?([A-Za-z0-9+/=]{{32,64}})/);
                        if (m && m[1]) {{
                            res = await callQ(m[1]);
                        }}
                    }} catch {{}}
                }}
                return res;
            }})()"#
        );

        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx
            .send(PageCmd::EvalJson {
                expression: expr,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "warm page closed during quota fetch".to_owned())?;
        let val = tokio::time::timeout(Duration::from_secs(15), reply_rx)
            .await
            .map_err(|_| "native quota fetch timed out".to_owned())?
            .map_err(|_| "native quota fetch cancelled".to_owned())??;

        let status = val.get("status").and_then(Value::as_u64).unwrap_or(0);
        let raw = val.get("text").and_then(Value::as_str).unwrap_or("");
        if !(200..300).contains(&status) || raw.is_empty() {
            return Err(format!("native UsagePageQuery returned HTTP {status}"));
        }
        parse_usage_quota_payload(raw, crate::cookies::unix_now_secs())
            .map_err(|e| format!("failed to parse native usage quota: {e}"))
    }

    /// Launches a clean, visible Chrome/Edge window (WITHOUT `--remote-debugging-port` so Google
    /// never blocks sign-in) bound to `cdp-profiles/<profile_id>`. Once the user finishes signing
    /// in and closes the window, automatically warms the headless engine and syncs catalog + cookies.
    pub async fn interactive_login_and_sync(
        &self,
        profile_id: &str,
        auth_user: Option<&str>,
        timeout: Duration,
    ) -> Result<NativeCatalogSyncResult, String> {
        let profile_dir = self.profile_dir(profile_id)?;
        std::fs::create_dir_all(&profile_dir)
            .map_err(|e| format!("failed to create native profile dir: {e}"))?;

        let lock = self.profile_lock(profile_id);
        let _guard = lock.lock().await;

        // Release profile lock if headless browser is already running on it
        self.stop_profile(profile_id).await;

        let bin = find_chromium_binary()
            .ok_or_else(|| "Chrome/Edge/Brave tidak ditemukan di sistem".to_owned())?;

        // Ensure no orphaned headless Chrome from a prior run still locks this profile dir.
        release_stale_profile_processes(&profile_dir).await;
        wait_for_profile_unlock(&profile_dir, Duration::from_secs(3)).await;

        let target_url = match auth_user.map(str::trim).filter(|s| !s.is_empty() && *s != "0") {
            Some(au) => format!("https://gemini.google.com/u/{au}/app"),
            None => "https://gemini.google.com/app".to_owned(),
        };

        let clean_profile = clean_path_for_chromium(&profile_dir);
        let mut cmd = Command::new(&bin);
        cmd.arg(format!("--user-data-dir={clean_profile}"))
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg("--disable-background-mode")
            .arg("--new-window")
            .arg(&target_url)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("gagal meluncurkan {}: {e}", bin.display()))?;

        let deadline = Instant::now() + timeout;
        let launched_at = Instant::now();
        loop {
            if let Ok(Some(_)) = child.try_wait() {
                // On Windows, Chrome may occasionally delegate to a child process and return
                // the launcher immediately. If the profile is still locked after a quick exit,
                // wait until the user closes that window instead of jumping ahead to headless.
                if launched_at.elapsed() < Duration::from_secs(4) && is_profile_locked(&profile_dir)
                {
                    if Instant::now() >= deadline {
                        release_stale_profile_processes(&profile_dir).await;
                        return Err("waktu tunggu login browser habis".to_owned());
                    }
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    continue;
                }
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = child.wait().await;
                release_stale_profile_processes(&profile_dir).await;
                return Err("waktu tunggu login browser habis".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        // Wait cleanly for Chrome to flush Cookies SQLite and release profile lockfile.
        tokio::time::sleep(Duration::from_millis(800)).await;
        if !wait_for_profile_unlock(&profile_dir, Duration::from_secs(5)).await {
            release_stale_profile_processes(&profile_dir).await;
            let _ = wait_for_profile_unlock(&profile_dir, Duration::from_secs(3)).await;
        }
        drop(_guard);

        self.sync_catalog_and_cookies(profile_id, auth_user, None)
            .await
    }

    async fn ensure_warm_page(
        &self,
        profile_id: &str,
        auth_user: Option<&str>,
    ) -> Result<mpsc::Sender<PageCmd>, String> {
        let au_key = norm_auth_user(auth_user);

        // Fast path: already warm & alive
        {
            let mut g = self.browsers.lock().await;
            if let Some(browser) = g.get_mut(profile_id)
                && browser.is_running()
                && let Some(page) = browser.pages.get(&au_key)
                && page.is_alive()
            {
                return Ok(page.cmd_tx.clone());
            }
        }

        // Slow path: serialize boot/tab creation per profile
        let lock = self.profile_lock(profile_id);
        let _guard = lock.lock().await;

        // Re-check after lock
        {
            let mut g = self.browsers.lock().await;
            if let Some(browser) = g.get_mut(profile_id)
                && browser.is_running()
                && let Some(page) = browser.pages.get(&au_key)
                && page.is_alive()
            {
                return Ok(page.cmd_tx.clone());
            }
        }

        let profile_dir = self.profile_dir(profile_id)?;
        std::fs::create_dir_all(&profile_dir)
            .map_err(|e| format!("failed to create profile dir: {e}"))?;

        let port = {
            let mut g = self.browsers.lock().await;
            let need_spawn = match g.get_mut(profile_id) {
                Some(b) => {
                    if b.is_running() {
                        false
                    } else {
                        b.kill().await;
                        g.remove(profile_id);
                        true
                    }
                }
                None => true,
            };
            if need_spawn {
                let (child, port, win_job) = spawn_headless_chromium(&profile_dir).await?;
                g.insert(
                    profile_id.to_owned(),
                    WarmBrowser {
                        child,
                        port,
                        pages: HashMap::new(),
                        #[cfg(windows)]
                        _win_job: win_job,
                    },
                );
                #[cfg(not(windows))]
                let _ = win_job;
                port
            } else {
                g.get(profile_id).map(|b| b.port).unwrap_or(0)
            }
        };

        let (page_ws, needs_nav) = ensure_gemini_page_target(port, &au_key).await?;
        let warm_page = spawn_page_ws_worker(page_ws, au_key.clone(), port, needs_nav).await?;
        let cmd_tx = warm_page.cmd_tx.clone();

        {
            let mut g = self.browsers.lock().await;
            if let Some(browser) = g.get_mut(profile_id) {
                browser.pages.insert(au_key, warm_page);
            }
        }

        Ok(cmd_tx)
    }
}

pub fn norm_auth_user(au: Option<&str>) -> String {
    let s = au.unwrap_or("").trim();
    if s.is_empty() {
        "0".to_owned()
    } else {
        s.to_owned()
    }
}

pub fn parse_auth_user_from_url(url_str: &str) -> String {
    if let Ok(parsed) = url::Url::parse(url_str) {
        let mut segs = parsed.path_segments().into_iter().flatten();
        if segs.next() == Some("u")
            && let Some(slot) = segs.next()
            && !slot.is_empty()
            && slot.chars().all(|c| c.is_ascii_digit())
        {
            return slot.to_owned();
        }
    }
    "0".to_owned()
}

pub fn clean_path_for_chromium(path: &Path) -> String {
    let raw = path.display().to_string();
    #[cfg(windows)]
    {
        if let Some(stripped) = raw.strip_prefix(r"\\?\") {
            return stripped.to_owned();
        }
    }
    raw
}

pub(crate) fn is_profile_locked(profile_dir: &Path) -> bool {
    let lockfile = profile_dir.join("lockfile");
    if lockfile.exists() {
        // On Windows, a stale lockfile can be opened for write/delete; an active Chrome lock cannot.
        #[cfg(windows)]
        {
            match std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&lockfile)
            {
                Ok(_) => return false,
                Err(_) => return true,
            }
        }
        #[cfg(not(windows))]
        {
            return true;
        }
    }
    profile_dir.join("SingletonLock").exists()
}

pub(crate) async fn wait_for_profile_unlock(profile_dir: &Path, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if !is_profile_locked(profile_dir) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Terminates ONLY orphaned Chromium/Edge/Brave processes whose command line references
/// this exact `profile_dir` (never touches the user's normal browsing session).
pub(crate) async fn release_stale_profile_processes(profile_dir: &Path) {
    let needle = clean_path_for_chromium(profile_dir);
    if needle.len() < 8 {
        return;
    }
    #[cfg(windows)]
    {
        let needle_ps = needle.replace('\'', "''");
        let script = format!(
            "$n = '{needle_ps}'; Get-CimInstance Win32_Process -Filter \"Name='chrome.exe' OR Name='msedge.exe' OR Name='brave.exe'\" -ErrorAction SilentlyContinue | Where-Object {{ $_.CommandLine -and ($_.CommandLine.IndexOf($n, [System.StringComparison]::OrdinalIgnoreCase) -ge 0) }} | ForEach-Object {{ Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }}"
        );
        let mut cmd = Command::new("powershell");
        cmd.arg("-NoProfile")
            .arg("-NonInteractive")
            .arg("-Command")
            .arg(script)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000);
        if let Ok(mut child) = cmd.spawn() {
            let _ = tokio::time::timeout(Duration::from_secs(6), child.wait()).await;
        }
        let _ = std::fs::remove_file(profile_dir.join("lockfile"));
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    #[cfg(not(windows))]
    {
        let _ = needle;
    }
}

#[cfg(windows)]
type WinJobHandle = Option<win32job::Job>;
#[cfg(not(windows))]
type WinJobHandle = ();

async fn spawn_headless_chromium(
    profile_dir: &Path,
) -> Result<(Child, u16, WinJobHandle), String> {
    let bin = find_chromium_binary()
        .ok_or_else(|| "no Chrome/Edge/Brave binary found for NativeBrowserEngine".to_owned())?;

    let clean_profile = clean_path_for_chromium(profile_dir);
    let port_file = profile_dir.join("DevToolsActivePort");

    for attempt in 0..2 {
        if attempt > 0 || is_profile_locked(profile_dir) {
            release_stale_profile_processes(profile_dir).await;
            let _ = wait_for_profile_unlock(profile_dir, Duration::from_secs(3)).await;
        }
        let _ = std::fs::remove_file(&port_file);

        let mut cmd = Command::new(&bin);
        let use_headless = std::env::var("GEMINI_OMNI_CHROME_HEADLESS")
            .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off"))
            .unwrap_or(true);
        if use_headless {
            cmd.arg("--headless=new");
        }
        #[cfg(target_os = "linux")]
        cmd.arg("--password-store=basic");
        cmd.arg("--disable-gpu")
            .arg("--disable-blink-features=AutomationControlled")
            .arg("--window-size=1280,800")
            .arg("--disable-background-timer-throttling")
            .arg("--disable-renderer-backgrounding")
            .arg("--disable-backgrounding-occluded-windows")
            .arg("--disable-sync")
            .arg("--disable-default-apps")
            .arg("--disable-translate")
            .arg("--blink-settings=imagesEnabled=false")
            .arg("--disable-extensions")
            .arg("--mute-audio")
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg("--remote-debugging-port=0")
            .arg("--remote-debugging-address=127.0.0.1")
            .arg(format!("--user-data-dir={clean_profile}"))
            .arg("about:blank")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to launch {}: {e}", bin.display()))?;

        #[cfg(windows)]
        let win_job: WinJobHandle = {
            let mut assigned = None;
            if let Ok(job) = win32job::Job::create() {
                let mut info = win32job::ExtendedLimitInfo::new();
                info.limit_kill_on_job_close();
                if job.set_extended_limit_info(&info).is_ok()
                    && let Some(raw_h) = child.raw_handle()
                {
                    let _ = job.assign_process(raw_h as isize);
                    assigned = Some(job);
                }
            }
            assigned
        };
        #[cfg(not(windows))]
        let win_job: WinJobHandle = ();

        let deadline = Instant::now() + Duration::from_secs(15);
        let res = loop {
            if let Ok(Some(status)) = child.try_wait() {
                break Err((status.code(), format!("headless Chromium exited prematurely ({status})")));
            }
            if let Ok(raw) = std::fs::read_to_string(&port_file)
                && let Ok((port, _ws_path)) = parse_devtools_active_port(&raw)
            {
                break Ok((child, port, win_job));
            }
            if Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = child.wait().await;
                break Err((None, "timed out waiting for Chromium DevToolsActivePort".to_owned()));
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
        };

        match res {
            Ok(ok) => return Ok(ok),
            Err((Some(21), _)) if attempt == 0 => {
                // RESULT_CODE_PROFILE_IN_USE: clear orphaned Chrome holding the profile and retry once
                continue;
            }
            Err((_, msg)) => return Err(msg),
        }
    }

    Err("headless Chromium exited prematurely (profile still locked)".to_owned())
}

async fn fetch_clean_desktop_ua(port: u16) -> (String, String, String) {
    let fallback_ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36".to_owned();
    let client = match reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
    {
        Ok(c) => c,
        Err(_) => return (fallback_ua, "136".to_owned(), "136.0.0.0".to_owned()),
    };
    let ver_url = format!("http://127.0.0.1:{port}/json/version");
    if let Ok(resp) = client.get(&ver_url).send().await
        && let Ok(val) = resp.json::<Value>().await
        && let Some(raw_ua) = val.get("User-Agent").and_then(Value::as_str)
    {
        let clean_ua = raw_ua.replace("HeadlessChrome/", "Chrome/");
        let full_ver = clean_ua
            .split("Chrome/")
            .nth(1)
            .and_then(|s| s.split_whitespace().next())
            .unwrap_or("136.0.0.0")
            .to_owned();
        let major = full_ver.split('.').next().unwrap_or("136").to_owned();
        return (clean_ua, major, full_ver);
    }
    (fallback_ua, "136".to_owned(), "136.0.0.0".to_owned())
}

async fn ensure_gemini_page_target(port: u16, auth_user: &str) -> Result<(String, bool), String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(6))
        .build()
        .map_err(|e| e.to_string())?;

    let list_url = format!("http://127.0.0.1:{port}/json/list");

    // Wait briefly on initial boot for the startup page target to appear
    for attempt in 0..16 {
        if let Ok(resp) = client.get(&list_url).send().await
            && let Ok(Value::Array(pages)) = resp.json::<Value>().await
        {
            for p in &pages {
                if p.get("type").and_then(Value::as_str) != Some("page") {
                    continue;
                }
                let u = p.get("url").and_then(Value::as_str).unwrap_or("");
                if u.contains("gemini.google.com") && parse_auth_user_from_url(u) == auth_user {
                    if let Some(ws) = p.get("webSocketDebuggerUrl").and_then(Value::as_str) {
                        return Ok((ws.to_owned(), false));
                    }
                }
            }
            // Reuse the clean startup about:blank tab so we can apply desktop UA override BEFORE navigating
            for p in &pages {
                if p.get("type").and_then(Value::as_str) != Some("page") {
                    continue;
                }
                let u = p.get("url").and_then(Value::as_str).unwrap_or("");
                if u == "about:blank" || u.is_empty() {
                    if let Some(ws) = p.get("webSocketDebuggerUrl").and_then(Value::as_str) {
                        return Ok((ws.to_owned(), true));
                    }
                }
            }
            if !pages.is_empty() && attempt >= 4 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    // Create a fresh about:blank tab via PUT /json/new?about:blank (fallback GET)
    let new_url = format!("http://127.0.0.1:{port}/json/new?about%3Ablank");
    let created = match client.put(&new_url).send().await {
        Ok(r) if r.status().is_success() => r.json::<Value>().await.ok(),
        _ => match client.get(&new_url).send().await {
            Ok(r) if r.status().is_success() => r.json::<Value>().await.ok(),
            _ => None,
        },
    };
    if let Some(val) = created
        && let Some(ws) = val.get("webSocketDebuggerUrl").and_then(Value::as_str)
    {
        return Ok((ws.to_owned(), true));
    }

    Err(format!(
        "failed to find or create warm gemini.google.com page for auth_user={auth_user}"
    ))
}

const HELPER_BOOTSTRAP_JS: &str = r#"(() => {
  if (window.__omniNativeHelperVersion === 11) return true;
  window.__omniControllers = window.__omniControllers || new Map();
  window.__omniAbort = (jobId) => {
    const ctrl = window.__omniControllers.get(jobId);
    if (ctrl) {
      window.__omniControllers.delete(jobId);
      try { ctrl.abort(); } catch {}
    }
  };
  window.__omniScheduleDrain = (jobId, delayMs) => {
    setTimeout(() => {
      if (window.__omniControllers && window.__omniControllers.has(jobId)) {
        window.__omniAbort(jobId);
      }
    }, Math.max(500, Number(delayMs) || 4000));
  };
  window.__omniPatchBody = (bodyStr, xsrf) => {
    if (!xsrf) return bodyStr;
    const params = new URLSearchParams(bodyStr);
    params.set('at', xsrf);
    return params.toString();
  };
  window.__omniPatchUrl = (urlStr, bl, authUser, fsid) => {
    try {
      const u = new URL(urlStr, location.origin);
      const stripped = u.pathname.replace(/^\/u\/\d+(?=\/)/, '');
      const slot = (authUser && authUser !== '0') ? authUser : '';
      u.pathname = slot ? ('/u/' + slot + stripped) : stripped;
      if (bl) u.searchParams.set('bl', bl);
      if (fsid) u.searchParams.set('f.sid', String(fsid));
      return u.toString();
    } catch {
      return urlStr;
    }
  };
  window.__omniStreamFetch = (jobId, rawUrl, rawBody, jspbHeader, authUser) => {
    const ctrl = new AbortController();
    window.__omniControllers.set(jobId, ctrl);
    const emit = (obj) => {
      try { window.__omniStreamEmit(JSON.stringify(obj)); } catch {}
    };
    (async () => {
      try {
        const wiz = window.WIZ_global_data || {};
        const xsrf = wiz.SNlM0e || null;
        const bl = wiz.cfb2h || null;
        const fsid = wiz.FdrFJe || null;
        const targetUrl = window.__omniPatchUrl(rawUrl, bl, authUser, fsid);
        const targetBody = window.__omniPatchBody(rawBody, xsrf);
        const headers = {
          'Content-Type': 'application/x-www-form-urlencoded;charset=UTF-8',
          'X-Same-Domain': '1'
        };
        if (authUser && authUser !== '0') headers['X-Goog-AuthUser'] = String(authUser);
        if (jspbHeader) headers['x-goog-ext-525001261-jspb'] = jspbHeader;
        const resp = await fetch(targetUrl, {
          method: 'POST',
          credentials: 'same-origin',
          headers,
          body: targetBody,
          signal: ctrl.signal
        });
        if (!resp.ok) {
          const errText = await resp.text().catch(() => '');
          emit({ job_id: jobId, t: 'err', status: resp.status, message: errText.slice(0, 300) || ('HTTP ' + resp.status) });
          return;
        }
        if (resp.body && typeof resp.body.getReader === 'function') {
          const reader = resp.body.getReader();
          const dec = new TextDecoder('utf-8');
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            const txt = dec.decode(value, { stream: true });
            if (txt) emit({ job_id: jobId, t: 'c', data: txt });
          }
          const tail = dec.decode();
          if (tail) emit({ job_id: jobId, t: 'c', data: tail });
        } else {
          const full = await resp.text();
          if (full) emit({ job_id: jobId, t: 'c', data: full });
        }
        emit({ job_id: jobId, t: 'done', status: resp.status });
      } catch (err) {
        if (err && err.name === 'AbortError') return;
        emit({ job_id: jobId, t: 'err', status: 502, message: String(err && err.message || err || 'native fetch failed') });
      } finally {
        window.__omniControllers.delete(jobId);
      }
    })();
    return true;
  };
  window.__omniWebChannelFetch = (jobId, cfg) => {
    const ctrl = new AbortController();
    window.__omniControllers.set(jobId, ctrl);
    const emit = (obj) => {
      try { window.__omniStreamEmit(JSON.stringify(obj)); } catch {}
    };
    (async () => {
      let gsessionid = '';
      let sid = '';
      let bridgeSid = null;
      let rid = Math.floor(Math.random() * 80000) + 10000;
      const endpoint = 'https://geminiweb-pa.clients6.google.com/v1/executeGraphqlStream';
      const zx = () => Math.random().toString(36).slice(2, 14);
      let baseHdrs = '';
      const bbx = window['__bbxboq-bard-web'] || {};
      const closeBridgeSafely = () => {
        if (bridgeSid !== null && bbx.webChannelBridge && typeof bbx.webChannelBridge.closeSession === 'function') {
          const toClose = bridgeSid;
          bridgeSid = null;
          try { Promise.resolve(bbx.webChannelBridge.closeSession(toClose)).catch(() => {}); } catch {}
        }
      };
      ctrl.signal.addEventListener('abort', closeBridgeSafely, { once: true });
      try {
        const wiz = window.WIZ_global_data || {};
        const apiKey = wiz.d2zJAe || '';
        const srvTok = wiz.PI9WOb || '';
        const turnId = 'client:chat:["document-' + crypto.randomUUID() + '","attempt","' + crypto.randomUUID() + '","1"]';
        const effModeCat = cfg.modeCategory || 'MODE_CATEGORY_FAST';
        const effFeatureMode = cfg.featureMode || (cfg.taskMode ? 'FEATURE_MODE_REMY' : null);
        const effThinking = cfg.taskMode
          ? (cfg.thinkingLevel || 'THINKING_LEVEL_STANDARD')
          : (cfg.thinkingLevel || 'THINKING_LEVEL_STANDARD');
        const omitModeIdForMcp = Boolean((cfg.mcpConnectorName || cfg.isConfirmationResponse) && !cfg.taskMode);
        const caps = [
          'AST',
          'SIMPLIFIED_CONVERSATION_TURN_CONTRACT',
          'MULTI_MODE_PICKER',
          'IN_CHAT_PROMO_INLINE',
          'IN_CHAT_PROMO_OVERLAY',
          'IN_CHAT_PROMO_MODAL',
          'REMY_CONFIRMATION_BOOKING_CARD'
        ];

        // Dynamically discover custom MCP connector toolMention from live Gemini Relay store (zero hardcode)
        const discoverMcpMention = (wantedName) => {
          try {
            let startFiber = null;
            for (const el of document.querySelectorAll('*')) {
              const k = Object.keys(el).find(k => k.startsWith('__reactFiber$') || k.startsWith('__reactContainer$'));
              if (k) { startFiber = el[k]; break; }
            }
            if (!startFiber) return null;
            while (startFiber.return) startFiber = startFiber.return;
            const visited = new Set();
            const q = [startFiber];
            let env = null;
            while (q.length && visited.size < 6000) {
              const n = q.shift();
              if (!n || visited.has(n)) continue;
              visited.add(n);
              const props = n.memoizedProps;
              for (const c of [props && props.environment, props && props.value && props.value.environment, props && props.value]) {
                if (c && typeof c.getStore === 'function') { env = c; break; }
              }
              if (env) break;
              if (n.child) q.push(n.child);
              if (n.sibling) q.push(n.sibling);
            }
            if (!env) return null;
            const recs = env.getStore().getSource().toJSON();
            const allCustom = [];
            for (const v of Object.values(recs)) {
              if (v && v.__typename === 'assistant_lamda_ToolMention' && String(v.toolName || '').startsWith('custom_mcp__')) {
                allCustom.push({ toolName: String(v.toolName), appName: String(v.appName || '') });
              }
            }
            if (!allCustom.length) return null;
            const want = String(wantedName || '').trim().toLowerCase();
            if (want && want !== '*') {
              const exact = allCustom.find(x => x.appName.toLowerCase() === want);
              if (exact) return exact;
              const sub = allCustom.find(x => x.appName.toLowerCase().includes(want) || want.includes(x.appName.toLowerCase()));
              if (sub) return sub;
            }
            return allCustom[0];
          } catch (_) {
            return null;
          }
        };

        const idsObj = cfg.conversationId ? {
          conversationId: cfg.conversationId,
          ...(cfg.parentRequestId ? { parentRequestId: cfg.parentRequestId } : {}),
          ...(cfg.parentResponseId ? { parentResponseId: cfg.parentResponseId } : {})
        } : {};

        let promptText = String(cfg.prompt || '');
        let mcpMention = null;
        if (!cfg.isConfirmationResponse && cfg.mcpConnectorName) {
          mcpMention = discoverMcpMention(cfg.mcpConnectorName);
          for (let tries = 0; !mcpMention && tries < 6; tries++) {
            await new Promise(r => setTimeout(r, 350));
            mcpMention = discoverMcpMention(cfg.mcpConnectorName);
          }
          if (mcpMention && mcpMention.appName) {
            const atTag = '@' + mcpMention.appName;
            if (!promptText.toLowerCase().includes(atTag.toLowerCase())) {
              promptText = atTag + ' ' + promptText;
            }
          }
        }

        const effLocale = String(cfg.interfaceLocale || 'en').trim() || 'en';
        const disableMem = Boolean(cfg.disableConsumerMemory);
        const reqObj = {
          interfaceLocale: { languageCode: effLocale },
          enableTokenStreaming: true,
          disableQuiz: true,
          clientCapabilities: caps,
          requestedModeCategory: effModeCat,
          requestedThinkingLevel: effThinking,
          smartModelSelectionEnabled: Boolean(cfg.smartModelSelection),
          memoryOptions: { retrievalMode: disableMem ? 'RETRIEVAL_MODE_DISABLED' : 'RETRIEVAL_MODE_ENABLED' },
          isPersonalContextDisabled: disableMem,
          clientTheme: 'CLIENT_THEME_LIGHT',
          uiProperties: { darkModeEnabled: false },
          query: { text: '', isZeroStatePrompt: false },
          identifiers: idsObj,
          clientTurnId: turnId
        };
        if (cfg.temporaryChat) reqObj.isTemporaryChat = true;
        if (cfg.modeId && !omitModeIdForMcp) reqObj.requestedModeId = cfg.modeId;
        if (cfg.modeVariantId) reqObj.requestedModeVariantId = cfg.modeVariantId;
        if (cfg.routingVariantId) reqObj.requestedRoutingVariantId = cfg.routingVariantId;
        if (cfg.codingGemId && !cfg.taskMode) reqObj.botId = String(cfg.codingGemId).trim();
        if (cfg.disableBuiltinTools && !cfg.taskMode && !cfg.mcpConnectorName) reqObj.disableTools = true;
        if (effFeatureMode) reqObj.userSelectedFeatureMode = effFeatureMode;
        if (cfg.taskMode) {
          reqObj.isAgentChat = true;
          reqObj.deviceContext = {
            supportedClientCapabilities: ['CAPABILITY_REMY_PASSWORD_SHARING']
          };
        }

        const wcAttachments = Array.isArray(cfg.attachments)
          ? cfg.attachments
              .filter(a => a && a.blob_id && a.mime_type)
              .map((a, idx) => {
                const ext = a.mime_type === 'image/png' ? '.png'
                  : a.mime_type === 'image/webp' ? '.webp'
                  : a.mime_type === 'image/gif' ? '.gif'
                  : a.mime_type === 'application/pdf' ? '.pdf'
                  : '.jpg';
                return {
                  name: a.name || ('attachment_' + (idx + 1) + ext),
                  blob: {
                    blobId: a.blob_id,
                    mimeType: a.mime_type,
                    fileSource: 'FILE_SOURCE_USER_UPLOADED'
                  }
                };
              })
          : [];
        const reqPrompt = Object.assign({}, reqObj, {
          query: {
            text: promptText,
            isZeroStatePrompt: false,
            ...(wcAttachments.length > 0 ? { attachments: wcAttachments } : {})
          }
        });
        if (cfg.isConfirmationResponse) {
          reqPrompt.isConfirmationResponse = true;
        } else if (mcpMention) {
          reqPrompt.toolMentions = [{ toolName: mcpMention.toolName, appName: mcpMention.appName }];
        }

        // Parallel BotGuard attestation + Bidi session metadata to cut pre-flight latency
        let bgSeed = null;
        let bgPrompt = null;
        let bridgeMeta = null;
        const attestTask = (bbx.botguardBridge && typeof bbx.botguardBridge.attestTurn === 'function')
          ? Promise.all([
              bbx.botguardBridge.attestTurn({
                queryText: '',
                conversationId: cfg.conversationId || '',
                parentRequestId: cfg.parentRequestId || '',
                parentResponseId: cfg.parentResponseId || ''
              }).catch(() => null),
              bbx.botguardBridge.attestTurn({
                queryText: promptText,
                conversationId: cfg.conversationId || '',
                parentRequestId: cfg.parentRequestId || '',
                parentResponseId: cfg.parentResponseId || ''
              }).catch(() => null)
            ])
          : Promise.resolve([null, null]);
        const metaTask = (bbx.googleApiBridge && typeof bbx.googleApiBridge.getBardBidiSessionMetadata === 'function')
          ? (() => {
              const metaReq = {
                modeCategory: effModeCat,
                thinkingLevel: effThinking,
                isTemporaryChat: Boolean(cfg.temporaryChat),
                clientTurnId: turnId,
                userSelectedFeatureMode: effFeatureMode || 'FEATURE_MODE_UNSPECIFIED'
              };
              if (cfg.modeId && !omitModeIdForMcp) metaReq.modeId = cfg.modeId;
              if (cfg.modeVariantId) metaReq.modeVariantId = cfg.modeVariantId;
              if (cfg.routingVariantId) metaReq.routingVariantId = cfg.routingVariantId;
              return Promise.resolve(bbx.googleApiBridge.getBardBidiSessionMetadata(metaReq)).catch(() => null);
            })()
          : Promise.resolve(null);
        const [attestPair, resolvedMeta] = await Promise.all([attestTask, metaTask]);
        if (ctrl.signal.aborted) return;
        bgSeed = attestPair && attestPair[0] ? attestPair[0] : null;
        bgPrompt = attestPair && attestPair[1] ? attestPair[1] : null;
        bridgeMeta = resolvedMeta || null;

        const reqTemplate = Object.assign(
          {},
          reqObj,
          bgSeed && bgSeed.botguardResponse && bgSeed.botguardSalt
            ? { botguardResponse: bgSeed.botguardResponse, botguardSalt: bgSeed.botguardSalt }
            : {}
        );
        if (bgPrompt && bgPrompt.botguardResponse && bgPrompt.botguardSalt) {
          reqPrompt.botguardResponse = bgPrompt.botguardResponse;
          reqPrompt.botguardSalt = bgPrompt.botguardSalt;
        }

        const clientMeta = Object.assign(
          { locale: effLocale, requestSource: 1, turnId },
          bridgeMeta && bridgeMeta.clientMetadata ? bridgeMeta.clientMetadata : {}
        );
        if (cfg.modeId && !omitModeIdForMcp && !clientMeta.modeId) {
          clientMeta.modeId = cfg.modeId;
        }

        const sessionStart = {
          sessionRequest: {
            initialRequest: {
              clientSessionTimeUsec: '0',
              clientMetadata: clientMeta,
              sessionStart: { bard: { requestTemplate: reqTemplate, interactionMode: 'BARD_INTERACTION_MODE_CLASSIC' } }
            }
          }
        };
        const subStart = {
          start: {
            subscriptionId: '1',
            persistedQueryId: cfg.persistedQueryId || '2/WlDwdNFhy/DgMRKj1eT1RjHBBNKQqOyl7NHSLhXlbuU=',
            operationName: 'graphqlSubscriptionChatTransportSubscription',
            variablesJson: JSON.stringify({
              input: {
                request: reqPrompt,
                clientTurnId: turnId
              },
              isAgentDirectMessage: false,
              includeClientMutatingOps: false,
              includeTurnDebugInfo: false,
              includeDebugResponseProtos: false
            })
          }
        };

        // Primary Path: Native Gemini Web 2026 webChannelBridge (exact match to live UI:
        // includes x-gemini-client-experiment-token, x-gemini-mendel-flags, fresh auth, and framing).
        const hasNativeBridge = Boolean(
          bbx.webChannelBridge
          && typeof bbx.webChannelBridge.openSession === 'function'
          && typeof bbx.webChannelBridge.sendMessage === 'function'
          && typeof bbx.webChannelBridge.pullEvents === 'function'
        );
        if (hasNativeBridge) {
          const openHeaders = Object.assign(
            { 'X-WebChannel-Content-Type': 'application/json' },
            bridgeMeta && bridgeMeta.headers ? bridgeMeta.headers : {}
          );
          if (!openHeaders['x-goog-ext-525001261-bin'] && cfg.bin525001261) {
            openHeaders['x-goog-ext-525001261-bin'] = cfg.bin525001261;
          }
          bridgeSid = await bbx.webChannelBridge.openSession({
            path: '/v1/executeGraphqlStream',
            headers: openHeaders
          });
          if (ctrl.signal.aborted) return;
          let sentStart = false;
          let completed = false;
          while (!completed && !ctrl.signal.aborted) {
            const events = await bbx.webChannelBridge.pullEvents(bridgeSid);
            if (ctrl.signal.aborted) return;
            let emittedPayload = false;
            for (const ev of (events || [])) {
              if (ctrl.signal.aborted) return;
              if (ev.type === 'open' && !sentStart) {
                sentStart = true;
                await bbx.webChannelBridge.sendMessage(bridgeSid, JSON.stringify(sessionStart));
                if (ctrl.signal.aborted) return;
                await bbx.webChannelBridge.sendMessage(bridgeSid, JSON.stringify(subStart));
                emit({ job_id: jobId, t: 'c', data: '' });
              } else if (ev.type === 'error') {
                emit({ job_id: jobId, t: 'err', status: 502, message: 'webchannel bridge error: ' + String(ev.errorMessage || ev.errorCode || 'unknown') });
                return;
              } else if (ev.type === 'close') {
                completed = true;
                break;
              } else if (ev.messageJson) {
                try {
                  const msg = JSON.parse(ev.messageJson);
                  if (msg && msg.event && typeof msg.event.payloadJson === 'string') {
                    const pj = msg.event.payloadJson;
                    emit({ job_id: jobId, t: 'c', data: pj });
                    emittedPayload = true;
                    if (pj.includes('"phase": "COMPLETED"') || pj.includes('"phase":"COMPLETED"') || pj.includes('"phase": "FAILED"') || pj.includes('"phase":"FAILED"')) {
                      completed = true;
                    }
                  }
                  if (msg && msg.complete && msg.subscriptionId) {
                    completed = true;
                  }
                } catch {}
              }
            }
            if (!emittedPayload && !completed) {
              emit({ job_id: jobId, t: 'c', data: '' });
            }
          }
          emit({ job_id: jobId, t: 'done', status: 200 });
          return;
        }

        // Fallback Path: Direct WebChannel VER=8 fetch (used on Free/legacy Angular tabs without __bbxboq-bard-web).
        if (!apiKey || !srvTok || !cfg || !cfg.auth) {
          emit({ job_id: jobId, t: 'err', status: 503, message: 'webchannel missing page tokens or auth' });
          return;
        }
        const au = String(cfg.authUser || '0');
        baseHdrs = 'Authorization:' + cfg.auth + '\r\nX-Goog-AuthUser:' + au + '\r\nX-Goog-Api-Key:' + apiKey + '\r\nX-Server-Token:' + srvTok + '\r\n';
        const encTurnHdr = (s) => {
          const tb = new TextEncoder().encode(s);
          const out = [0x0a];
          let n = tb.length;
          while (n >= 0x80) { out.push((n & 0x7f) | 0x80); n >>= 7; }
          out.push(n);
          for (let i = 0; i < tb.length; i++) out.push(tb[i]);
          out.push(0x10, 0x01);
          return btoa(String.fromCharCode.apply(null, out));
        };
        let fullHdrs = baseHdrs + 'X-WebChannel-Content-Type:application/json\r\n';
        if (bridgeMeta && bridgeMeta.headers && Object.keys(bridgeMeta.headers).length > 0) {
          for (const [k, v] of Object.entries(bridgeMeta.headers)) {
            fullHdrs += k + ':' + v + '\r\n';
          }
        } else {
          if (cfg.bin525001261) {
            fullHdrs += 'x-goog-ext-525001261-bin:' + cfg.bin525001261 + '\r\n';
          }
          fullHdrs += 'x-goog-ext-73010989-bin:CAA=\r\n'
            + 'x-goog-ext-525005358-bin:' + encTurnHdr(turnId) + '\r\n'
            + 'x-goog-ext-73010990-bin:\r\n';
        }

        // Step 1: WebChannel handshake ($httpHeaders=baseHdrs, POST body headers=fullHdrs&count=0)
        const q1 = new URLSearchParams({
          VER: '8',
          '$httpHeaders': baseHdrs,
          RID: String(rid++),
          CVER: '22',
          'X-HTTP-Session-Id': 'gsessionid',
          zx: zx(),
          t: '1'
        });
        const b1Str = new URLSearchParams({ headers: fullHdrs, count: '0' }).toString();
        const r1 = await fetch(endpoint + '?' + q1.toString(), {
          method: 'POST', credentials: 'include',
          headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
          body: b1Str, signal: ctrl.signal
        });
        gsessionid = r1.headers.get('X-HTTP-Session-Id') || '';
        const t1 = await r1.text();
        const sidMatch = t1.match(/\["c","([^"]+)"/);
        sid = sidMatch ? sidMatch[1] : '';
        if (!r1.ok || !sid || !gsessionid) {
          emit({ job_id: jobId, t: 'err', status: r1.status || 502, message: 'webchannel handshake failed: ' + t1.slice(0, 180) });
          return;
        }

        // Step 2: Open streaming GET backchannel
        const q2 = new URLSearchParams({ gsessionid, VER: '8', '$httpHeaders': baseHdrs, RID: 'rpc', SID: sid, AID: '0', CI: '0', TYPE: 'xmlhttp', zx: zx(), t: '1' });
        const getPromise = fetch(endpoint + '?' + q2.toString(), { method: 'GET', credentials: 'include', signal: ctrl.signal });

        // Step 3: POST sessionStart (ofs=0)
        const q3 = new URLSearchParams({ VER: '8', '$httpHeaders': baseHdrs, gsessionid, SID: sid, RID: String(rid++), AID: '0', zx: zx(), t: '1' });
        const r3 = await fetch(endpoint + '?' + q3.toString(), {
          method: 'POST', credentials: 'include',
          headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
          body: new URLSearchParams({ count: '1', ofs: '0', 'req0___data__': JSON.stringify(sessionStart) }).toString(),
          signal: ctrl.signal
        });
        if (!r3.ok) {
          emit({ job_id: jobId, t: 'err', status: r3.status, message: 'webchannel sessionStart HTTP ' + r3.status });
          return;
        }

        // Step 4: POST subscription start (ofs=1)
        const q4 = new URLSearchParams({ VER: '8', '$httpHeaders': baseHdrs, gsessionid, SID: sid, RID: String(rid++), AID: '0', zx: zx(), t: '1' });
        const r4 = await fetch(endpoint + '?' + q4.toString(), {
          method: 'POST', credentials: 'include',
          headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
          body: new URLSearchParams({ count: '1', ofs: '1', 'req0___data__': JSON.stringify(subStart) }).toString(),
          signal: ctrl.signal
        });
        if (!r4.ok) {
          emit({ job_id: jobId, t: 'err', status: r4.status, message: 'webchannel start HTTP ' + r4.status });
          return;
        }

        const rGet = await getPromise;
        if (!rGet.ok) {
          emit({ job_id: jobId, t: 'err', status: rGet.status, message: 'webchannel stream HTTP ' + rGet.status });
          return;
        }
        const reader = rGet.body.getReader();
        const dec = new TextDecoder('utf-8');
        let buf = '';
        let completed = false;
        const pjRe = /"payloadJson"\s*:\s*"((?:[^"\\]|\\.)*)"/g;
        while (!completed) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          let lastIdx = 0;
          pjRe.lastIndex = 0;
          let m;
          let emittedPayload = false;
          while ((m = pjRe.exec(buf)) !== null) {
            lastIdx = pjRe.lastIndex;
            try {
              const pj = JSON.parse('"' + m[1] + '"');
              emit({ job_id: jobId, t: 'c', data: pj });
              emittedPayload = true;
              if (pj.includes('"phase": "COMPLETED"') || pj.includes('"phase":"COMPLETED"')) {
                completed = true;
              }
            } catch {}
          }
          if (!emittedPayload && value && value.length > 0) {
            emit({ job_id: jobId, t: 'c', data: '' });
          }
          if (lastIdx > 0) buf = buf.slice(lastIdx);
          if (buf.includes('"complete"') && buf.includes('"subscriptionId"')) {
            completed = true;
          }
        }
        try { reader.cancel(); } catch {}
        emit({ job_id: jobId, t: 'done', status: 200 });
      } catch (err) {
        if (err && err.name === 'AbortError') return;
        emit({ job_id: jobId, t: 'err', status: 502, message: String(err && err.message || err || 'webchannel failed') });
      } finally {
        window.__omniControllers.delete(jobId);
        closeBridgeSafely();
        if (gsessionid && sid && baseHdrs) {
          try {
            const qTerm = new URLSearchParams({ VER: '8', '$httpHeaders': baseHdrs, gsessionid, SID: sid, RID: String(rid++), TYPE: 'terminate', zx: zx() });
            fetch(endpoint + '?' + qTerm.toString(), { method: 'POST', credentials: 'include' }).catch(() => {});
          } catch {}
        }
      }
    })();
    return true;
  };
  window.__omniNativeHelperInstalled = true;
  window.__omniNativeHelperVersion = 11;
  return true;
})()"#;

async fn spawn_page_ws_worker(
    ws_url: String,
    auth_user: String,
    port: u16,
    needs_navigate: bool,
) -> Result<WarmPage, String> {
    let (clean_ua, chrome_major, chrome_full) = fetch_clean_desktop_ua(port).await;
    let (ws, _) = tokio::time::timeout(Duration::from_secs(8), connect_async(&ws_url))
        .await
        .map_err(|_| format!("CDP page connect timed out: {ws_url}"))?
        .map_err(|e| format!("CDP page connect failed: {e}"))?;

    let (mut ws_write, mut ws_read) = ws.split();
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<PageCmd>(64);
    let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let alive_bg = Arc::clone(&alive);

    let next_id = Arc::new(AtomicU64::new(1));
    let cdp_id = || next_id.fetch_add(1, Ordering::Relaxed);

    // 1. Apply genuine Desktop Chrome UA & Sec-Ch-Ua metadata BEFORE navigating to gemini.google.com
    // so Google never sees "HeadlessChrome" in User-Agent or Client Hints (which causes 30-75s tarpit delays).
    let ua_params = json!({
        "userAgent": clean_ua,
        "acceptLanguage": "id-ID,id;q=0.9,en-US;q=0.8,en;q=0.7",
        "platform": "Win32",
        "userAgentMetadata": {
            "brands": [
                { "brand": "Google Chrome", "version": chrome_major },
                { "brand": "Chromium", "version": chrome_major },
                { "brand": "Not?A_Brand", "version": "99" }
            ],
            "fullVersionList": [
                { "brand": "Google Chrome", "version": chrome_full },
                { "brand": "Chromium", "version": chrome_full },
                { "brand": "Not?A_Brand", "version": "99.0.0.0" }
            ],
            "fullVersion": chrome_full,
            "platform": "Windows",
            "platformVersion": "15.0.0",
            "architecture": "x86",
            "model": "",
            "mobile": false,
            "bitness": "64",
            "wow64": false
        }
    });

    // Enable Runtime, apply clean desktop UA, block heavy media/fonts (keep Google telemetry intact),
    // and register the streaming binding.
    let mut init_cmds: Vec<(&str, Value)> = vec![
        ("Page.enable", json!({})),
        ("Runtime.enable", json!({})),
        ("Emulation.setUserAgentOverride", ua_params),
        ("Network.enable", json!({ "maxTotalBufferSize": 1_048_576, "maxResourceBufferSize": 524_288 })),
        (
            "Network.setBlockedURLs",
            json!({
                "urls": [
                    "*.png", "*.jpg", "*.jpeg", "*.gif", "*.webp", "*.svg", "*.ico",
                    "*.woff", "*.woff2", "*.ttf", "*.otf",
                    "*.mp4", "*.webm", "*.mp3", "*.wav",
                    "*google-analytics.com*", "*googletagmanager.com*",
                    "*doubleclick.net*", "*youtube.com*"
                ]
            }),
        ),
        ("Runtime.addBinding", json!({ "name": BINDING_NAME })),
    ];
    if needs_navigate {
        let target_url = if auth_user == "0" {
            "https://gemini.google.com/app".to_owned()
        } else {
            format!("https://gemini.google.com/u/{auth_user}/app")
        };
        init_cmds.push(("Page.navigate", json!({ "url": target_url })));
    }
    for (method, params) in init_cmds {
        let msg = json!({ "id": cdp_id(), "method": method, "params": params });
        ws_write
            .send(Message::Text(msg.to_string().into()))
            .await
            .map_err(|e| format!("CDP init send failed ({method}): {e}"))?;
    }

    if needs_navigate {
        let nav_deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < nav_deadline {
            let rem = nav_deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(rem, ws_read.next()).await {
                Ok(Some(Ok(Message::Text(txt)))) => {
                    if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                        let m = val.get("method").and_then(Value::as_str).unwrap_or("");
                        if m == "Page.domContentEventFired" || m == "Page.loadEventFired" {
                            break;
                        }
                    }
                }
                Ok(Some(Ok(_))) => {}
                _ => break,
            }
        }
    }

    // Wait briefly until WIZ_global_data is loaded (up to 6s on cold boot, instant if already ready)
    let wait_ready_id = cdp_id();
    let wait_ready_expr = r#"(async () => {
        for (let i = 0; i < 40; i++) {
            const w = window.WIZ_global_data;
            if (w && (w.SNlM0e || w.cfb2h)) return { ready: true, has_xsrf: Boolean(w.SNlM0e), bl: w.cfb2h || null };
            await new Promise(r => setTimeout(r, 150));
        }
        return { ready: false, href: location.href };
    })()"#;
    ws_write
        .send(Message::Text(
            json!({
                "id": wait_ready_id,
                "method": "Runtime.evaluate",
                "params": { "expression": wait_ready_expr, "awaitPromise": true, "returnByValue": true }
            })
            .to_string()
            .into(),
        ))
        .await
        .map_err(|e| format!("CDP readiness check failed: {e}"))?;

    let ready_deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < ready_deadline {
        let rem = ready_deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(rem, ws_read.next()).await {
            Ok(Some(Ok(Message::Text(txt)))) => {
                if let Ok(val) = serde_json::from_str::<Value>(&txt)
                    && val.get("id").and_then(Value::as_u64) == Some(wait_ready_id)
                {
                    break;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }

    // Install helper JS once
    let helper_id = cdp_id();
    ws_write
        .send(Message::Text(
            json!({
                "id": helper_id,
                "method": "Runtime.evaluate",
                "params": { "expression": HELPER_BOOTSTRAP_JS, "returnByValue": true }
            })
            .to_string()
            .into(),
        ))
        .await
        .map_err(|e| format!("CDP helper install failed: {e}"))?;

    let _au_label = auth_user;

    tokio::spawn(async move {
        let mut pending_jobs: HashMap<String, mpsc::Sender<RelayChunkEvent>> = HashMap::new();
        let mut pending_evals: HashMap<u64, oneshot::Sender<Result<Value, String>>> = HashMap::new();
        let mut pending_cookies: HashMap<u64, oneshot::Sender<Result<Vec<CdpCookie>, String>>> =
            HashMap::new();
        let mut keepalive_iv = tokio::time::interval(Duration::from_secs(25));
        keepalive_iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = keepalive_iv.tick() => {
                    if ws_write.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(PageCmd::DispatchStream { job_id, url, body, jspb_header, auth_user, tx }) => {
                            pending_jobs.insert(job_id.clone(), tx);
                            // Fast-path: skip executing bootstrap when already installed, but
                            // self-heal instantly if the Gemini tab navigated/reloaded.
                            let call_expr = format!(
                                "(() => {{ if (typeof window.__omniStreamFetch !== 'function') {{ {HELPER_BOOTSTRAP_JS}; }} return window.__omniStreamFetch({}, {}, {}, {}, {}); }})()",
                                serde_json::to_string(&job_id).unwrap_or_else(|_| "\"\"".to_owned()),
                                serde_json::to_string(&url).unwrap_or_else(|_| "\"\"".to_owned()),
                                serde_json::to_string(&body).unwrap_or_else(|_| "\"\"".to_owned()),
                                serde_json::to_string(&jspb_header).unwrap_or_else(|_| "\"\"".to_owned()),
                                serde_json::to_string(&auth_user).unwrap_or_else(|_| "\"0\"".to_owned()),
                            );
                            let mid = next_id.fetch_add(1, Ordering::Relaxed);
                            let msg = json!({
                                "id": mid,
                                "method": "Runtime.evaluate",
                                "params": { "expression": call_expr, "returnByValue": true }
                            });
                            if ws_write.send(Message::Text(msg.to_string().into())).await.is_err() {
                                if let Some(tx) = pending_jobs.remove(&job_id) {
                                    let _ = tx.try_send(RelayChunkEvent::Error {
                                        status: 502,
                                        message: "native browser websocket send failed".to_owned(),
                                    });
                                }
                                break;
                            }
                        }
                        Some(PageCmd::DispatchWebChannel { job_id, cfg_json, tx }) => {
                            pending_jobs.insert(job_id.clone(), tx);
                            let call_expr = format!(
                                "(() => {{ if (window.__omniNativeHelperVersion !== 11 || typeof window.__omniWebChannelFetch !== 'function') {{ {HELPER_BOOTSTRAP_JS}; }} return window.__omniWebChannelFetch({}, {}); }})()",
                                serde_json::to_string(&job_id).unwrap_or_else(|_| "\"\"".to_owned()),
                                cfg_json,
                            );
                            let mid = next_id.fetch_add(1, Ordering::Relaxed);
                            let msg = json!({
                                "id": mid,
                                "method": "Runtime.evaluate",
                                "params": { "expression": call_expr, "returnByValue": true }
                            });
                            if ws_write.send(Message::Text(msg.to_string().into())).await.is_err() {
                                if let Some(tx) = pending_jobs.remove(&job_id) {
                                    let _ = tx.try_send(RelayChunkEvent::Error {
                                        status: 502,
                                        message: "native browser websocket send failed".to_owned(),
                                    });
                                }
                                break;
                            }
                        }
                        Some(PageCmd::AbortJob { job_id }) => {
                            pending_jobs.remove(&job_id);
                            let expr = format!(
                                "window.__omniAbort && window.__omniAbort({})",
                                serde_json::to_string(&job_id).unwrap_or_else(|_| "\"\"".to_owned()),
                            );
                            let mid = next_id.fetch_add(1, Ordering::Relaxed);
                            let _ = ws_write.send(Message::Text(json!({
                                "id": mid,
                                "method": "Runtime.evaluate",
                                "params": { "expression": expr }
                            }).to_string().into())).await;
                        }
                        Some(PageCmd::ScheduleDrain { job_id, delay_ms }) => {
                            pending_jobs.remove(&job_id);
                            let expr = format!(
                                "window.__omniScheduleDrain && window.__omniScheduleDrain({}, {})",
                                serde_json::to_string(&job_id).unwrap_or_else(|_| "\"\"".to_owned()),
                                delay_ms,
                            );
                            let mid = next_id.fetch_add(1, Ordering::Relaxed);
                            let _ = ws_write.send(Message::Text(json!({
                                "id": mid,
                                "method": "Runtime.evaluate",
                                "params": { "expression": expr }
                            }).to_string().into())).await;
                        }
                        Some(PageCmd::EvalJson { expression, reply }) => {
                            let mid = next_id.fetch_add(1, Ordering::Relaxed);
                            pending_evals.insert(mid, reply);
                            let msg = json!({
                                "id": mid,
                                "method": "Runtime.evaluate",
                                "params": {
                                    "expression": expression,
                                    "awaitPromise": true,
                                    "returnByValue": true
                                }
                            });
                            if ws_write.send(Message::Text(msg.to_string().into())).await.is_err() {
                                if let Some(tx) = pending_evals.remove(&mid) {
                                    let _ = tx.send(Err("CDP websocket write failed".to_owned()));
                                }
                                break;
                            }
                        }
                        Some(PageCmd::GetCookies { reply }) => {
                            let mid = next_id.fetch_add(1, Ordering::Relaxed);
                            pending_cookies.insert(mid, reply);
                            let msg = json!({
                                "id": mid,
                                "method": "Network.getAllCookies",
                                "params": {}
                            });
                            if ws_write.send(Message::Text(msg.to_string().into())).await.is_err() {
                                if let Some(tx) = pending_cookies.remove(&mid) {
                                    let _ = tx.send(Err("CDP websocket write failed".to_owned()));
                                }
                                break;
                            }
                        }
                        Some(PageCmd::Shutdown) | None => {
                            let _ = ws_write.close().await;
                            break;
                        }
                    }
                }
                ws_msg = ws_read.next() => {
                    match ws_msg {
                        Some(Ok(Message::Text(txt))) => {
                            let Ok(val) = serde_json::from_str::<Value>(&txt) else {
                                continue;
                            };
                            // 1. Handle streaming binding events
                            if val.get("method").and_then(Value::as_str) == Some("Runtime.bindingCalled")
                                && val.pointer("/params/name").and_then(Value::as_str) == Some(BINDING_NAME)
                                && let Some(payload_str) = val.pointer("/params/payload").and_then(Value::as_str)
                                && let Ok(ev) = serde_json::from_str::<Value>(payload_str)
                                && let Some(jid) = ev.get("job_id").and_then(Value::as_str)
                            {
                                match ev.get("t").and_then(Value::as_str) {
                                    Some("c") => {
                                        if let Some(data) = ev.get("data").and_then(Value::as_str)
                                            && let Some(tx) = pending_jobs.get(jid)
                                        {
                                            if tx.send(RelayChunkEvent::Chunk(data.to_owned())).await.is_err() {
                                                pending_jobs.remove(jid);
                                            }
                                        }
                                    }
                                    Some("done") => {
                                        let status = ev.get("status").and_then(Value::as_u64).unwrap_or(200) as u16;
                                        if let Some(tx) = pending_jobs.remove(jid) {
                                            let _ = tx.send(RelayChunkEvent::Done { status }).await;
                                        }
                                    }
                                    Some("err") => {
                                        let status = ev.get("status").and_then(Value::as_u64).unwrap_or(502) as u16;
                                        let msg = ev.get("message").and_then(Value::as_str).unwrap_or("native fetch error").to_owned();
                                        if let Some(tx) = pending_jobs.remove(jid) {
                                            let _ = tx.send(RelayChunkEvent::Error { status, message: msg }).await;
                                        }
                                    }
                                    _ => {}
                                }
                                continue;
                            }

                            // 2. Handle RPC command responses
                            if let Some(id) = val.get("id").and_then(Value::as_u64) {
                                if let Some(tx) = pending_evals.remove(&id) {
                                    if let Some(err) = val.get("error") {
                                        let _ = tx.send(Err(format!("CDP eval error: {err}")));
                                    } else if let Some(exc) = val.pointer("/result/exceptionDetails") {
                                        let _ = tx.send(Err(format!("JS exception: {exc}")));
                                    } else {
                                        let out = val
                                            .pointer("/result/result/value")
                                            .cloned()
                                            .unwrap_or(Value::Null);
                                        let _ = tx.send(Ok(out));
                                    }
                                } else if let Some(tx) = pending_cookies.remove(&id) {
                                    if let Some(err) = val.get("error") {
                                        let _ = tx.send(Err(format!("CDP cookies error: {err}")));
                                    } else {
                                        let cookies = val
                                            .pointer("/result/cookies")
                                            .cloned()
                                            .and_then(|v| serde_json::from_value::<Vec<CdpCookie>>(v).ok())
                                            .unwrap_or_default();
                                        let _ = tx.send(Ok(cookies));
                                    }
                                }
                            }
                        }
                        Some(Ok(Message::Ping(data))) => {
                            let _ = ws_write.send(Message::Pong(data)).await;
                        }
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        alive_bg.store(false, Ordering::Relaxed);
        for (_, tx) in pending_jobs.drain() {
            let _ = tx.try_send(RelayChunkEvent::Error {
                status: 502,
                message: "native browser page disconnected".to_owned(),
            });
        }
        for (_, tx) in pending_evals.drain() {
            let _ = tx.send(Err("native browser page disconnected".to_owned()));
        }
        for (_, tx) in pending_cookies.drain() {
            let _ = tx.send(Err("native browser page disconnected".to_owned()));
        }
    });

    Ok(WarmPage { cmd_tx, alive })
}

#[derive(Debug, Clone)]
struct AstImageItem {
    title: String,
    raw_url: String,
    thumb_url: String,
    credit: String,
}

fn collect_ast_images(val: &Value, out: &mut Vec<AstImageItem>, depth: usize) {
    if depth > 10 {
        return;
    }
    match val {
        Value::Array(arr) => {
            for item in arr {
                collect_ast_images(item, out, depth + 1);
            }
        }
        Value::Object(map) => {
            if let Some(contents) = map.get("imageContents").and_then(Value::as_array) {
                for ic in contents {
                    let raw_url = ic
                        .pointer("/image/url/rawUrl")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_owned();
                    let thumb_url = ic
                        .pointer("/thumbnail/url/rawUrl")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_owned();
                    let best_url = if !raw_url.is_empty() {
                        raw_url.clone()
                    } else {
                        thumb_url.clone()
                    };
                    if best_url.is_empty() {
                        continue;
                    }
                    let title = ic
                        .pointer("/contentMetadata/title")
                        .and_then(Value::as_str)
                        .or_else(|| ic.pointer("/image/title").and_then(Value::as_str))
                        .unwrap_or("")
                        .trim()
                        .to_owned();
                    let credit = ic
                        .pointer("/attribution/domainName")
                        .and_then(Value::as_str)
                        .or_else(|| ic.pointer("/image/creditLine").and_then(Value::as_str))
                        .unwrap_or("")
                        .trim()
                        .to_owned();
                    out.push(AstImageItem {
                        title,
                        raw_url: best_url,
                        thumb_url,
                        credit,
                    });
                }
            }
            for (k, v) in map {
                if k == "constrainedChildren" || k == "flatEntries" || k == "leaf" || k == "children" {
                    collect_ast_images(v, out, depth + 1);
                }
            }
        }
        _ => {}
    }
}

fn extract_xml_attr(tag: &str, attr: &str) -> String {
    let needle = format!("{attr}=\"");
    if let Some(start) = tag.find(&needle) {
        let rest = &tag[start + needle.len()..];
        if let Some(end) = rest.find('"') {
            return rest[..end].trim().to_owned();
        }
    }
    String::new()
}

/// Replaces Gemini Web `<Image alt="..." caption="..." src="image_agent_tag_..."/>` tags
/// with real Markdown images (`![caption](https://...)`) resolved from `selectedParsedResponse`.
/// While streaming (`!is_final`), holds back any unclosed `<Image...` or still-unresolved
/// `image_agent_tag_` tag so partial/raw XML is never leaked to the caller.
fn resolve_webchannel_image_tags(
    text: &str,
    images: &[AstImageItem],
    is_final: bool,
) -> String {
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    let mut img_idx = 0usize;

    while let Some(rel_start) = text[cursor..].find("<Image") {
        let start = cursor + rel_start;
        out.push_str(&text[cursor..start]);
        let after = &text[start..];
        let Some(rel_end) = after.find("/>") else {
            // Unclosed `<Image ...` mid-stream: hold back until closing `/>` arrives
            if is_final {
                // Drop truncated dangling tag on final frame
                return out;
            }
            return out;
        };
        let end = start + rel_end + 2;
        let tag = &text[start..end];
        let alt = extract_xml_attr(tag, "alt");
        let caption = extract_xml_attr(tag, "caption");
        let src = extract_xml_attr(tag, "src");
        let label = if !caption.is_empty() {
            caption.clone()
        } else if !alt.is_empty() {
            alt.clone()
        } else {
            "Gambar".to_owned()
        };

        if src.starts_with("http://") || src.starts_with("https://") {
            let safe_lbl = label.replace(['[', ']'], "");
            out.push_str(&format!("\n\n![{safe_lbl}]({src})\n\n"));
        } else {
            // Match image_agent_tag_* against ast_Image items by caption/title or positional index
            let matched = if !caption.is_empty() {
                images
                    .iter()
                    .find(|im| !im.title.is_empty() && im.title.eq_ignore_ascii_case(&caption))
                    .or_else(|| images.get(img_idx))
            } else {
                images.get(img_idx)
            };
            if let Some(im) = matched {
                img_idx += 1;
                let safe_lbl = label.replace(['[', ']'], "");
                let url = if !im.raw_url.is_empty() {
                    &im.raw_url
                } else {
                    &im.thumb_url
                };
                out.push_str(&format!("\n\n![{safe_lbl}]({url})"));
                if !caption.is_empty() {
                    if !im.credit.is_empty() {
                        out.push_str(&format!("\n*{caption} ({})*\n\n", im.credit));
                    } else {
                        out.push_str(&format!("\n*{caption}*\n\n"));
                    }
                } else {
                    out.push_str("\n\n");
                }
            } else if !is_final {
                // Wait for next frame where selectedParsedResponse populates imageContents
                return out;
            } else if !caption.is_empty() {
                // Final frame without resolvable URL: keep clean caption instead of raw XML tag
                out.push_str(&format!("\n*{caption}*\n"));
            }
        }
        cursor = end;
    }

    out.push_str(&text[cursor..]);
    out
}

/// Incremental streaming parser for Gemini Web 2026 `executeGraphqlStream` JSON frames.
fn is_generated_image_url(url: &str) -> bool {
    let trimmed = url.trim();
    if !trimmed.starts_with("https://") {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if !(lower.contains("googleusercontent.com/")
        || lower.contains("usercontent.google.com/")
        || lower.contains("ggpht.com/"))
    {
        return false;
    }
    // Exclude non-image Gemini card/placeholder marker URLs
    !lower.contains("googleusercontent.com/action_card_content/")
        && !lower.contains("googleusercontent.com/card_content/")
        && !lower.contains("googleusercontent.com/image_generation_content/")
        && !lower.contains("googleusercontent.com/youtube_content/")
        && !lower.contains("googleusercontent.com/map_content/")
}

fn json_u32_dim(v: Option<&Value>) -> Option<u32> {
    let val = v?;
    val.as_u64()
        .map(|n| n as u32)
        .or_else(|| val.as_f64().filter(|f| *f > 0.0).map(|f| f.round() as u32))
}

fn collect_generated_images(
    val: &Value,
    out: &mut Vec<crate::types::GeneratedImage>,
    depth: usize,
) {
    if depth > 24 {
        return;
    }
    match val {
        Value::Array(arr) => {
            for item in arr {
                collect_generated_images(item, out, depth + 1);
            }
        }
        Value::Object(map) => {
            // Gemini Web 2026 Nano Banana AST node:
            // `assistant_boq_bard_application_ast_ImageGenerationOutput.generatedImageContent[*]`
            // with `image.downloadFileAttachment.servingUrl` / `image.fileAttachment.servingUrl`
            if let Some(gen_contents) = map.get("generatedImageContent").and_then(Value::as_array) {
                for gc in gen_contents {
                    if gc.get("isDeleted").and_then(Value::as_bool) == Some(true) {
                        continue;
                    }
                    let raw_url = gc
                        .pointer("/image/downloadFileAttachment/servingUrl")
                        .or_else(|| gc.pointer("/image/fileAttachment/servingUrl"))
                        .or_else(|| gc.pointer("/image/downloadFileAttachment/servingUrls/0"))
                        .or_else(|| gc.pointer("/image/fileAttachment/servingUrls/0"))
                        .or_else(|| gc.pointer("/image/url/rawUrl"))
                        .or_else(|| gc.pointer("/image/url"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if is_generated_image_url(raw_url) && !out.iter().any(|x| x.url == raw_url) {
                        let title = gc
                            .pointer("/contentMetadata/title")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        let alt = gc
                            .pointer("/contentMetadata/modelDescription")
                            .or_else(|| gc.get("altText"))
                            .or_else(|| gc.pointer("/image/altText"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .or_else(|| title.clone());
                        let width = json_u32_dim(
                            gc.pointer("/image/downloadFileAttachment/imageMetadata/width")
                                .or_else(|| gc.pointer("/image/fileAttachment/imageMetadata/width"))
                                .or_else(|| gc.pointer("/image/width")),
                        );
                        let height = json_u32_dim(
                            gc.pointer("/image/downloadFileAttachment/imageMetadata/height")
                                .or_else(|| gc.pointer("/image/fileAttachment/imageMetadata/height"))
                                .or_else(|| gc.pointer("/image/height")),
                        );
                        out.push(crate::types::GeneratedImage {
                            url: raw_url.to_owned(),
                            alt,
                            title,
                            mime_type: None,
                            width,
                            height,
                        });
                    }
                }
            }
            if let Some(contents) = map.get("imageContents").and_then(Value::as_array) {
                for ic in contents {
                    let raw_url = ic
                        .pointer("/image/url/rawUrl")
                        .or_else(|| ic.pointer("/image/url"))
                        .or_else(|| ic.pointer("/thumbnail/url/rawUrl"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if is_generated_image_url(raw_url)
                        && !out.iter().any(|x| x.url == raw_url)
                    {
                        let title = ic
                            .pointer("/contentMetadata/title")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        let alt = ic
                            .get("altText")
                            .or_else(|| ic.pointer("/image/altText"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .or_else(|| title.clone());
                        let width = json_u32_dim(ic.pointer("/image/width"));
                        let height = json_u32_dim(ic.pointer("/image/height"));
                        out.push(crate::types::GeneratedImage {
                            url: raw_url.to_owned(),
                            alt,
                            title,
                            mime_type: None,
                            width,
                            height,
                        });
                    }
                }
            }
            // Direct generated-image objects: `{ "servingUrl" | "rawUrl" | "imageUrl" | "url": "https://lh3.googleusercontent.com/...", ... }`
            let candidate_url = map
                .get("servingUrl")
                .or_else(|| map.get("rawUrl"))
                .or_else(|| map.get("imageUrl"))
                .or_else(|| map.get("url"))
                .and_then(Value::as_str)
                .map(str::trim);
            if let Some(u) = candidate_url
                && is_generated_image_url(u)
                && !out.iter().any(|x| x.url == u)
            {
                let title = map
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let alt = map
                    .get("alt")
                    .or_else(|| map.get("altText"))
                    .or_else(|| map.get("prompt"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .or_else(|| title.clone());
                let mime_type = map
                    .get("mimeType")
                    .or_else(|| map.get("mime_type"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let width = json_u32_dim(
                    map.get("width")
                        .or_else(|| val.pointer("/imageMetadata/width")),
                );
                let height = json_u32_dim(
                    map.get("height")
                        .or_else(|| val.pointer("/imageMetadata/height")),
                );
                out.push(crate::types::GeneratedImage {
                    url: u.to_owned(),
                    alt,
                    title,
                    mime_type,
                    width,
                    height,
                });
            }
            for v in map.values() {
                collect_generated_images(v, out, depth + 1);
            }
        }
        _ => {}
    }
}

#[derive(Debug, Default)]
pub struct WebChannelStreamParser {
    emitted_text: String,
    latest_resolved_text: String,
    emitted_thoughts: Vec<String>,
    emitted_tool_states: Vec<String>,
    resolved_images: Vec<AstImageItem>,
    emitted_image_urls: Vec<String>,
    pub last_cursor: Option<crate::protocol::ConversationCursor>,
    pub is_final: bool,
    pub signed_in_nudge_fallback: bool,
    pub resolved_mode_category: Option<String>,
    pub resolved_thinking_level: Option<String>,
    pub model_attribution: Option<String>,
}

fn extract_wc_thoughts(val: &Value, out: &mut Vec<String>, depth: usize) {
    if depth > 8 {
        return;
    }
    match val {
        Value::String(s) => {
            let t = s.trim();
            if !t.is_empty() && !out.iter().any(|x| x == t) {
                out.push(t.to_owned());
            }
        }
        Value::Array(arr) => {
            for item in arr {
                extract_wc_thoughts(item, out, depth + 1);
            }
        }
        Value::Object(map) => {
            let hdr = ["thoughtHeader", "header", "title"]
                .iter()
                .find_map(|k| map.get(*k).and_then(Value::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut matched_body = false;
            for bk in ["thoughtBody", "thoughtText", "thoughtSnippet", "summaryText", "summary", "text", "body"] {
                if let Some(bv) = map.get(bk) {
                    matched_body = true;
                    if let Some(s) = bv.as_str() {
                        let b = s.trim();
                        if !b.is_empty() {
                            let combined = match hdr {
                                Some(h) if h != b => format!("**{h}**\n{b}"),
                                _ => b.to_owned(),
                            };
                            if !out.iter().any(|x| x == &combined) {
                                out.push(combined);
                            }
                        }
                    } else {
                        extract_wc_thoughts(bv, out, depth + 1);
                    }
                }
            }
            if !matched_body {
                for (k, v) in map {
                    if k.contains("thought") || k.contains("Thought") || k == "thoughtSteps" || k == "steps" {
                        extract_wc_thoughts(v, out, depth + 1);
                    }
                }
            }
        }
        _ => {}
    }
}

impl WebChannelStreamParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_payload_json(
        &mut self,
        payload_json: &str,
    ) -> Result<crate::protocol::WrbDeltaBatch, crate::types::GeminiError> {
        let mut batch = crate::protocol::WrbDeltaBatch::default();
        let Ok(val) = serde_json::from_str::<Value>(payload_json) else {
            return Ok(batch);
        };
        let Some(gen_obj) = val.pointer("/data/generate") else {
            return Ok(batch);
        };

        if let Some(err) = gen_obj.get("error")
            && !err.is_null()
        {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| err.to_string());
            return Err(crate::types::GeminiError::BardError(msg));
        }

        let cid = gen_obj
            .get("conversationId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let rid = gen_obj
            .get("requestId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        if gen_obj
            .get("containsFallbackForSignedInNudge")
            .and_then(Value::as_bool)
            == Some(true)
        {
            self.signed_in_nudge_fallback = true;
        }

        let resp = gen_obj.pointer("/turn/response");
        if let Some(r) = resp {
            if let Some(cat) = r
                .get("resolvedModeCategory")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                self.resolved_mode_category = Some(cat.to_owned());
            }
            if let Some(tl) = r
                .get("thinkingLevel")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                self.resolved_thinking_level = Some(tl.to_owned());
            }
            if let Some(attr) = r
                .get("modelAttributionName")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                self.model_attribution = Some(attr.to_owned());
            }
        }
        let rcid = resp
            .and_then(|r| r.get("selectedResponseId"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        if let (Some(conversation_id), Some(response_id), Some(choice_id)) = (cid, rid, rcid) {
            self.last_cursor = Some(crate::protocol::ConversationCursor {
                conversation_id,
                response_id,
                choice_id,
            });
        }

        let phase_done = gen_obj.get("phase").and_then(Value::as_str) == Some("COMPLETED");
        let final_resp = resp
            .and_then(|r| r.get("finalResponse"))
            .and_then(Value::as_bool)
            == Some(true);

        let mut latest_text: Option<String> = None;
        let mut state_complete = false;
        let mut found_thoughts: Vec<String> = Vec::new();
        let mut confirmation_card: Option<crate::types::ConfirmationCard> = None;

        // 1. Extract live MCP / connector & Task Mode (Remy) processing status updates
        if let Some(updates) = resp
            .and_then(|r| r.get("statusUpdateResponses"))
            .and_then(Value::as_array)
        {
            for upd in updates {
                if let Some(remy) = upd.get("remyProcessingState") {
                    if let Some(summary) = remy
                        .get("summary")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        let key = format!("prog:{summary}");
                        if !self.emitted_tool_states.iter().any(|k| k == &key) {
                            self.emitted_tool_states.push(key);
                            found_thoughts.push(format!("[progress] {summary}"));
                        }
                    }
                    let thought_sum = remy
                        .get("modelThoughtSummary")
                        .and_then(Value::as_str)
                        .or_else(|| {
                            remy.pointer("/remyModelThoughtSummary/text")
                                .and_then(Value::as_str)
                        })
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(tsum) = thought_sum {
                        let clean = tsum.lines().next().unwrap_or(tsum).trim();
                        if !clean.is_empty() {
                            let key = format!("prog:{clean}");
                            if !self.emitted_tool_states.iter().any(|k| k == &key) {
                                self.emitted_tool_states.push(key);
                                found_thoughts.push(format!("[progress] {clean}"));
                            }
                        }
                    }
                    if let Some(tcalls) = remy.get("toolCalls").and_then(Value::as_array) {
                        for tc in tcalls {
                            let tname = tc
                                .get("name")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .unwrap_or("");
                            let fname = tc
                                .pointer("/permissionId/functionCallId/functionName")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .unwrap_or("");
                            if !tname.is_empty() {
                                let key = format!("mcptool:{tname}:{fname}");
                                if !self.emitted_tool_states.iter().any(|k| k == &key) {
                                    self.emitted_tool_states.push(key);
                                    if fname.is_empty() {
                                        found_thoughts.push(format!("[mcp_tool] {tname}"));
                                    } else {
                                        found_thoughts.push(format!("[mcp_tool] {tname} | {fname}"));
                                    }
                                }
                            }
                        }
                    }
                    if remy
                        .pointer("/goalStatusChanged/status")
                        .and_then(Value::as_str)
                        == Some("GOAL_STATUS_COMPLETED")
                    {
                        let key = "prog_done:completed".to_owned();
                        if !self.emitted_tool_states.iter().any(|k| k == &key) {
                            self.emitted_tool_states.push(key);
                            found_thoughts.push("[progress_done] Selesai".to_owned());
                        }
                    }
                }
                if let Some(tps) = upd.get("toolProcessingState") {
                    let st = tps.get("state").and_then(Value::as_str).unwrap_or("");
                    let disp = tps
                        .pointer("/toolData/toolDisplayName")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if !disp.is_empty() && matches!(st, "STATE_PROCESSING" | "STATE_FINISHED") {
                        let key = format!("{disp}:{st}");
                        if !self.emitted_tool_states.iter().any(|k| k == &key) {
                            self.emitted_tool_states.push(key);
                            let label = if st == "STATE_PROCESSING" {
                                format!("[mcp_tool] {disp}")
                            } else {
                                format!("[mcp_done] {disp}")
                            };
                            found_thoughts.push(label);
                        }
                    }
                }
            }
        }

        // 2. Detect Gemini Web RemyConfirmationActionCardVariant (Allow / Deny MCP tool permission card)
        if let Some(children) = resp
            .and_then(|r| r.pointer("/selectedParsedResponse/constrainedChildren"))
            .and_then(Value::as_array)
        {
            for ch in children {
                let is_confirm_variant = ch
                    .pointer("/variant/__typename")
                    .and_then(Value::as_str)
                    == Some("RemyConfirmationActionCardVariant");
                if is_confirm_variant
                    && let Some(card_obj) =
                        ch.pointer("/variant/actionCard/remyConfirmationCard")
                {
                    let header_text = card_obj
                        .get("headerText")
                        .and_then(Value::as_str)
                        .unwrap_or("MCP Connector")
                        .trim()
                        .to_owned();
                    let body_text = card_obj
                        .get("bodyText")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_owned();
                    let mut details_parts = Vec::new();
                    if let Some(details) = card_obj.get("collapsedDetails").and_then(Value::as_array) {
                        for d in details {
                            if let Some(bt) = d.get("bodyText").and_then(Value::as_str)
                                && !bt.trim().is_empty()
                            {
                                details_parts.push(bt.trim().to_owned());
                            }
                        }
                    }
                    let primary = card_obj
                        .get("groupedPrimaryActions")
                        .and_then(Value::as_array)
                        .and_then(|a| a.first())
                        .or_else(|| {
                            card_obj
                                .get("primaryButtons")
                                .and_then(Value::as_array)
                                .and_then(|a| a.first())
                        });
                    let allow_label = primary
                        .and_then(|p| p.get("labelText").and_then(Value::as_str))
                        .unwrap_or("Allow")
                        .trim()
                        .to_owned();
                    let allow_query = primary
                        .and_then(|p| p.pointer("/action/userQuery").and_then(Value::as_str))
                        .unwrap_or(&allow_label)
                        .trim()
                        .to_owned();

                    let secondary = card_obj
                        .get("secondaryNeverGroupedActions")
                        .and_then(Value::as_array)
                        .and_then(|a| a.first())
                        .or_else(|| {
                            card_obj
                                .get("secondaryButtons")
                                .and_then(Value::as_array)
                                .and_then(|a| a.first())
                        });
                    let deny_label = secondary
                        .and_then(|s| s.get("labelText").and_then(Value::as_str))
                        .unwrap_or("Deny")
                        .trim()
                        .to_owned();
                    let deny_query = secondary
                        .and_then(|s| s.pointer("/action/userQuery").and_then(Value::as_str))
                        .unwrap_or(&deny_label)
                        .trim()
                        .to_owned();

                    let cur_cid = self
                        .last_cursor
                        .as_ref()
                        .map(|c| c.conversation_id.clone())
                        .unwrap_or_default();
                    let cur_rid = self
                        .last_cursor
                        .as_ref()
                        .map(|c| c.response_id.clone())
                        .unwrap_or_default();
                    let cur_rcid = self
                        .last_cursor
                        .as_ref()
                        .map(|c| c.choice_id.clone())
                        .unwrap_or_default();

                    if !body_text.is_empty() || !header_text.is_empty() {
                        confirmation_card = Some(crate::types::ConfirmationCard {
                            header_text,
                            body_text,
                            details_text: details_parts.join("\n"),
                            allow_label,
                            allow_query,
                            deny_label,
                            deny_query,
                            conversation_id: cur_cid,
                            request_id: cur_rid,
                            response_id: cur_rcid,
                        });
                        break;
                    }
                }
            }
        }

        if let Some(mr0) = resp
            .and_then(|r| r.get("modelResponses"))
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
        {
            if mr0.pointer("/completeness/state").and_then(Value::as_str) == Some("STATE_COMPLETE")
            {
                state_complete = true;
            }
            if let Some(t) = mr0
                .pointer("/textResponse/text")
                .and_then(Value::as_str)
                .or_else(|| mr0.pointer("/markdownResponse/text").and_then(Value::as_str))
                && !t.is_empty()
            {
                latest_text = Some(t.to_owned());
            }
            if let Some(th) = mr0.get("thoughts")
                && !th.is_null()
            {
                extract_wc_thoughts(th, &mut found_thoughts, 0);
            }
            if let Some(st) = mr0.get("structuredThought")
                && !st.is_null()
            {
                extract_wc_thoughts(st, &mut found_thoughts, 0);
            }
        }

        if latest_text.is_none()
            && let Some(children) = resp
                .and_then(|r| r.pointer("/selectedParsedResponse/constrainedChildren"))
                .and_then(Value::as_array)
        {
            let mut joined = String::new();
            for ch in children {
                if let Some(t) = ch.get("text").and_then(Value::as_str) {
                    if !joined.is_empty() && !t.is_empty() {
                        joined.push('\n');
                    }
                    joined.push_str(t);
                }
            }
            if !joined.is_empty() {
                latest_text = Some(joined);
            }
        }

        if let Some(children) = resp.and_then(|r| r.pointer("/selectedParsedResponse/constrainedChildren")) {
            let mut found_imgs = Vec::new();
            collect_ast_images(children, &mut found_imgs, 0);
            if !found_imgs.is_empty() {
                self.resolved_images = found_imgs;
            }
        }

        if let Some(r) = resp {
            let mut found_gen_imgs = Vec::new();
            collect_generated_images(r, &mut found_gen_imgs, 0);
            for gi in found_gen_imgs {
                if !self.emitted_image_urls.iter().any(|u| u == &gi.url) {
                    self.emitted_image_urls.push(gi.url.clone());
                    batch.images.push(gi);
                }
            }
        }

        let will_be_final = phase_done || final_resp || state_complete;

        for th in found_thoughts {
            let first_ln = th.lines().next().unwrap_or(&th).trim();
            if !th.starts_with('[')
                && self
                    .emitted_tool_states
                    .iter()
                    .any(|k| k.strip_prefix("prog:") == Some(first_ln))
            {
                continue;
            }
            if !self.emitted_thoughts.iter().any(|e| e == &th) {
                self.emitted_thoughts.push(th.clone());
                batch.thought_deltas.push(th);
            }
        }

        if let Some(card) = confirmation_card {
            batch.confirmation_card = Some(card);
            self.is_final = true;
            batch.is_final = true;
            return Ok(batch);
        }

        if let Some(raw_txt) = latest_text {
            let raw_txt = if raw_txt.contains("googleusercontent.com/action_card_content/") {
                raw_txt
                    .lines()
                    .filter(|l| !l.contains("googleusercontent.com/action_card_content/"))
                    .collect::<Vec<_>>()
                    .join("\n")
            } else {
                raw_txt
            };
            self.latest_resolved_text = resolve_webchannel_image_tags(
                &raw_txt,
                &self.resolved_images,
                will_be_final,
            );
            if let Some(delta) = self.emit_cleaned_delta(will_be_final) {
                batch.text_deltas.push(delta);
            }
        } else if will_be_final && !self.latest_resolved_text.is_empty() {
            if let Some(delta) = self.emit_cleaned_delta(true) {
                batch.text_deltas.push(delta);
            }
        }

        if phase_done || final_resp || state_complete {
            self.is_final = true;
            batch.is_final = true;
        }
        Ok(batch)
    }

    fn emit_cleaned_delta(&mut self, flush_all: bool) -> Option<String> {
        let safe_end = if flush_all {
            self.latest_resolved_text.len()
        } else {
            crate::protocol::safe_stream_prefix_len(&self.latest_resolved_text)
        };
        let cleaned = crate::protocol::clean_text(&self.latest_resolved_text[..safe_end], false);
        if cleaned == self.emitted_text || self.emitted_text.starts_with(&cleaned) {
            return None;
        }
        let delta = crate::protocol::compute_incremental_delta(&self.emitted_text, &cleaned);
        self.emitted_text = cleaned;
        if delta.is_empty() {
            None
        } else {
            Some(delta)
        }
    }

    /// Flushes any trailing buffered text (such as a bare Google Search custom
    /// protocol URL at EOF when the stream closes without an explicit final frame).
    pub fn flush_pending(&mut self) -> Option<String> {
        if self.latest_resolved_text.is_empty() {
            return None;
        }
        self.emit_cleaned_delta(true)
    }

    pub fn full_text(&self) -> &str {
        &self.emitted_text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_webchannel_stream_parser() {
        let mut p = WebChannelStreamParser::new();
        let f1 = r#"{"data":{"generate":{"phase":"STREAMING","conversationId":"c_abc","requestId":"r_123","turn":{"response":{"finalResponse":false,"selectedResponseId":"rc_9","modelResponses":[{"responseId":"rc_9","textResponse":{"text":"Halo "},"completeness":{"state":"STATE_PARTIAL"},"thoughts":{"thoughtSteps":[{"header":"Menganalisis","summary":"Cek cepat"}]}}]}}}}}"#;
        let b1 = p.push_payload_json(f1).unwrap();
        assert_eq!(b1.text_deltas, vec!["Halo "]);
        assert_eq!(b1.thought_deltas.len(), 1);
        assert!(!b1.is_final);
        assert_eq!(p.last_cursor.as_ref().unwrap().conversation_id, "c_abc");

        let f2 = json!({
            "data": {
                "generate": {
                    "phase": "COMPLETED",
                    "conversationId": "c_abc",
                    "requestId": "r_123",
                    "turn": {
                        "response": {
                            "finalResponse": true,
                            "selectedResponseId": "rc_9",
                            "modelResponses": [{
                                "responseId": "rc_9",
                                "textResponse": { "text": "Halo dunia!" },
                                "completeness": { "state": "STATE_COMPLETE" }
                            }]
                        }
                    }
                }
            }
        })
        .to_string();
        let b2 = p.push_payload_json(&f2).unwrap();
        assert_eq!(b2.text_deltas, vec!["dunia!"]);
        assert!(b2.is_final);
        assert_eq!(p.full_text(), "Halo dunia!");
    }

    #[test]
    fn test_webchannel_image_tag_resolution() {
        let mut p = WebChannelStreamParser::new();
        let frame = json!({
            "data": {
                "generate": {
                    "phase": "COMPLETED",
                    "conversationId": "c_img",
                    "requestId": "r_img",
                    "turn": {
                        "response": {
                            "finalResponse": true,
                            "selectedResponseId": "rc_img",
                            "selectedParsedResponse": {
                                "constrainedChildren": [{
                                    "__typename": "assistant_boq_bard_application_ast_Image",
                                    "imageContents": [{
                                        "contentMetadata": { "title": "Menara Eiffel di Kota Paris" },
                                        "image": { "url": { "rawUrl": "https://upload.wikimedia.org/eiffel.jpg" } },
                                        "attribution": { "domainName": "Wikipedia" }
                                    }]
                                }]
                            },
                            "modelResponses": [{
                                "responseId": "rc_img",
                                "textResponse": {
                                    "text": "Halo!\n\n<Image alt=\"Foto Menara\" caption=\"Menara Eiffel di Kota Paris\" src=\"image_agent_tag_13174705161758471411\"/>\n\nSelesai."
                                },
                                "completeness": { "state": "STATE_COMPLETE" }
                            }]
                        }
                    }
                }
            }
        })
        .to_string();
        let b = p.push_payload_json(&frame).unwrap();
        assert!(b.is_final);
        let full = p.full_text();
        assert!(!full.contains("image_agent_tag_"), "raw tag leaked: {full}");
        assert!(full.contains("![Menara Eiffel di Kota Paris](https://upload.wikimedia.org/eiffel.jpg)"));
        assert!(full.contains("Wikipedia"));
    }

    #[test]
    fn test_norm_and_parse_auth_user() {
        assert_eq!(norm_auth_user(None), "0");
        assert_eq!(norm_auth_user(Some("")), "0");
        assert_eq!(norm_auth_user(Some(" 5 ")), "5");
        assert_eq!(parse_auth_user_from_url("https://gemini.google.com/app"), "0");
        assert_eq!(
            parse_auth_user_from_url("https://gemini.google.com/u/5/app"),
            "5"
        );
        assert_eq!(
            parse_auth_user_from_url("https://gemini.google.com/u/3/app/abc123"),
            "3"
        );
    }

    #[test]
    fn test_profile_resolution_prefers_account_then_default() {
        let tmp = std::env::temp_dir().join(format!(
            "omni_native_engine_test_{}",
            Uuid::new_v4().simple()
        ));
        let engine = NativeBrowserEngine::new(tmp.clone());
        assert!(engine.resolve_profile_for_account(Some("acc-1")).is_none());

        // Create default profile with Cookies file
        let def_net = tmp.join(DEFAULT_NATIVE_PROFILE_ID).join("Default").join("Network");
        std::fs::create_dir_all(&def_net).unwrap();
        std::fs::write(def_net.join("Cookies"), b"sqlite").unwrap();
        assert_eq!(
            engine.resolve_profile_for_account(Some("acc-1")).as_deref(),
            Some(DEFAULT_NATIVE_PROFILE_ID)
        );

        // Create dedicated account profile -> takes priority
        let acc_net = tmp.join("acc-1").join("Default").join("Network");
        std::fs::create_dir_all(&acc_net).unwrap();
        std::fs::write(acc_net.join("Cookies"), b"sqlite").unwrap();
        assert_eq!(
            engine.resolve_profile_for_account(Some("acc-1")).as_deref(),
            Some("acc-1")
        );

        // Metrics tracking
        engine.record_success("gemini-4-neon", Some(220), 2100);
        engine.record_success("gemini-helium", Some(180), 1500);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let snap = rt.block_on(engine.stats_snapshot());
        assert_eq!(snap.jobs_succeeded, 2);
        assert_eq!(snap.avg_ttft_ms, 200);
        assert_eq!(snap.avg_total_ms, 1800);
        assert_eq!(snap.last_model.as_deref(), Some("gemini-helium"));

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_webchannel_parses_mcp_confirmation_card() {
        let mut p = WebChannelStreamParser::new();
        let payload = serde_json::json!({
            "data": {
                "generate": {
                    "phase": "STREAMING",
                    "conversationId": "c_test123",
                    "requestId": "r_req456",
                    "turn": {
                        "response": {
                            "finalResponse": true,
                            "selectedResponseId": "rc_resp789",
                            "selectedParsedResponse": {
                                "constrainedChildren": [{
                                    "variant": {
                                        "__typename": "RemyConfirmationActionCardVariant",
                                        "actionCard": {
                                            "remyConfirmationCard": {
                                                "headerText": "Antigravity Omni Bridge MCP",
                                                "bodyText": "Let Gemini use \"agy run command\" from Antigravity Omni Bridge MCP",
                                                "groupedPrimaryActions": [{
                                                    "labelText": "Izinkan",
                                                    "action": {"userQuery": "Izinkan"}
                                                }],
                                                "secondaryNeverGroupedActions": [{
                                                    "labelText": "Tolak",
                                                    "action": {"userQuery": "Tolak"}
                                                }],
                                                "collapsedDetails": [{
                                                    "headerText": "Details",
                                                    "bodyText": "Tool: agy run command\n\n* command: echo hi"
                                                }]
                                            }
                                        }
                                    }
                                }]
                            },
                            "modelResponses": [{
                                "responseId": "rc_resp789",
                                "textResponse": {
                                    "text": " \n\nhttp://googleusercontent.com/action_card_content/abc"
                                }
                            }]
                        }
                    }
                }
            }
        });
        let batch = p.push_payload_json(&payload.to_string()).unwrap();
        assert!(batch.is_final);
        assert!(batch.text_deltas.is_empty());
        let card = batch.confirmation_card.expect("confirmation card");
        assert_eq!(card.header_text, "Antigravity Omni Bridge MCP");
        assert_eq!(card.allow_label, "Izinkan");
        assert_eq!(card.deny_label, "Tolak");
        assert_eq!(card.conversation_id, "c_test123");
        assert_eq!(card.request_id, "r_req456");
        assert_eq!(card.response_id, "rc_resp789");
        assert!(card.details_text.contains("agy run command"));
    }

    #[test]
    fn test_webchannel_parses_remy_progress_steps() {
        let mut p = WebChannelStreamParser::new();
        let payload = serde_json::json!({
            "data": {
                "generate": {
                    "phase": "STREAMING",
                    "turn": {
                        "response": {
                            "statusUpdateResponses": [
                                {
                                    "remyProcessingState": {
                                        "summary": "Checking Antigravity Omni Bridge connection status"
                                    }
                                },
                                {
                                    "remyProcessingState": {
                                        "modelThoughtSummary": "Testing your custom MCP connection status\n\n"
                                    }
                                },
                                {
                                    "remyProcessingState": {
                                        "toolCalls": [{
                                            "name": "Antigravity Omni Bridge MCP",
                                            "permissionId": {
                                                "functionCallId": {
                                                    "functionName": "agy_list_mcp_servers"
                                                }
                                            }
                                        }]
                                    }
                                },
                                {
                                    "remyProcessingState": {
                                        "goalStatusChanged": { "status": "GOAL_STATUS_COMPLETED" }
                                    }
                                }
                            ],
                            "modelResponses": [{
                                "thoughts": {
                                    "thoughtSteps": [{
                                        "thoughtBody": "Testing your custom MCP connection status\n\n"
                                    }]
                                }
                            }]
                        }
                    }
                }
            }
        });
        let batch = p.push_payload_json(&payload.to_string()).unwrap();
        assert_eq!(
            batch.thought_deltas,
            vec![
                "[progress] Checking Antigravity Omni Bridge connection status",
                "[progress] Testing your custom MCP connection status",
                "[mcp_tool] Antigravity Omni Bridge MCP | agy_list_mcp_servers",
                "[progress_done] Selesai",
            ]
        );
    }

    #[test]
    fn test_webchannel_stream_parser_unwraps_split_google_search_custom_url() {
        let make_frame = |text: &str, final_resp: bool| {
            json!({
                "data": {
                    "generate": {
                        "phase": if final_resp { "COMPLETED" } else { "STREAMING" },
                        "conversationId": "c_sw1",
                        "requestId": "r_sw1",
                        "turn": {
                            "response": {
                                "finalResponse": final_resp,
                                "selectedResponseId": "rc_sw1",
                                "modelResponses": [{
                                    "responseId": "rc_sw1",
                                    "textResponse": { "text": text },
                                    "completeness": {
                                        "state": if final_resp { "STATE_COMPLETE" } else { "STATE_PARTIAL" }
                                    }
                                }]
                            }
                        }
                    }
                }
            })
            .to_string()
        };

        let mut p = WebChannelStreamParser::new();
        let mut streamed = String::new();

        // Frame 1: ends mid-Google Search prefix
        let b1 = p
            .push_payload_json(&make_frame(
                "[Open the Swarm UI](https://www.google.com/search?q=",
                false,
            ))
            .unwrap();
        for d in b1.text_deltas {
            streamed.push_str(&d);
        }
        assert_eq!(streamed, "[Open the Swarm UI](");

        // Frame 2: mid-URL with partial %3 escape
        let b2 = p
            .push_payload_json(&make_frame(
                "[Open the Swarm UI](https://www.google.com/search?q=sidecar://swarm/swarm_board/%3",
                false,
            ))
            .unwrap();
        for d in b2.text_deltas {
            streamed.push_str(&d);
        }
        assert_eq!(streamed, "[Open the Swarm UI](");

        // Frame 3: closes sidecar link, keeps normal Google search link untouched
        let b3 = p
            .push_payload_json(&make_frame(
                "[Open the Swarm UI](https://www.google.com/search?q=sidecar://swarm/swarm_board/%3Fauto_open%3Dfalse) dan [Rust](https://www.google.com/search?q=rust+lang)",
                true,
            ))
            .unwrap();
        for d in b3.text_deltas {
            streamed.push_str(&d);
        }
        assert!(b3.is_final);
        assert_eq!(
            streamed,
            "[Open the Swarm UI](sidecar://swarm/swarm_board/?auto_open=false) dan [Rust](https://www.google.com/search?q=rust+lang)"
        );
        assert_eq!(p.full_text(), streamed);
    }

    #[test]
    fn test_webchannel_stream_parser_flushes_bare_custom_url_on_eof() {
        let mut p = WebChannelStreamParser::new();
        let f1 = json!({
            "data": {
                "generate": {
                    "phase": "STREAMING",
                    "conversationId": "c_sw2",
                    "requestId": "r_sw2",
                    "turn": {
                        "response": {
                            "finalResponse": false,
                            "selectedResponseId": "rc_sw2",
                            "modelResponses": [{
                                "responseId": "rc_sw2",
                                "textResponse": {
                                    "text": "File: https://www.google.com/search?q=file:///C:/work/test.rs%23L1-L5"
                                },
                                "completeness": { "state": "STATE_PARTIAL" }
                            }]
                        }
                    }
                }
            }
        })
        .to_string();

        let b1 = p.push_payload_json(&f1).unwrap();
        let mut out = b1.text_deltas.concat();
        assert_eq!(out, "File: ");

        if let Some(tail) = p.flush_pending() {
            out.push_str(&tail);
        }
        assert_eq!(out, "File: file:///C:/work/test.rs#L1-L5");
    }

    #[test]
    fn test_webchannel_stream_parser_detects_signed_in_nudge_and_telemetry() {
        let mut p = WebChannelStreamParser::new();
        let f = json!({
            "data": {
                "generate": {
                    "phase": "COMPLETED",
                    "containsFallbackForSignedInNudge": true,
                    "conversationId": "c_nudge",
                    "requestId": "r_nudge",
                    "turn": {
                        "response": {
                            "finalResponse": true,
                            "selectedResponseId": "rc_nudge",
                            "resolvedModeCategory": "MODE_CATEGORY_PRO",
                            "thinkingLevel": "THINKING_LEVEL_EXTENDED",
                            "modelAttributionName": "Neon High",
                            "modelResponses": [{
                                "responseId": "rc_nudge",
                                "textResponse": {
                                    "text": "I'm having a hard time fulfilling your request. Can I help you with something else instead?"
                                },
                                "completeness": { "state": "STATE_COMPLETE" }
                            }]
                        }
                    }
                }
            }
        })
        .to_string();
        let b = p.push_payload_json(&f).unwrap();
        assert!(b.is_final);
        assert!(p.signed_in_nudge_fallback);
        assert_eq!(
            p.resolved_mode_category.as_deref(),
            Some("MODE_CATEGORY_PRO")
        );
        assert_eq!(
            p.resolved_thinking_level.as_deref(),
            Some("THINKING_LEVEL_EXTENDED")
        );
        assert_eq!(p.model_attribution.as_deref(), Some("Neon High"));
    }

    #[test]
    fn test_webchannel_stream_parser_no_duplicate_on_leading_revision() {
        let mut p = WebChannelStreamParser::new();
        let make_frame = |txt: &str, final_resp: bool| {
            json!({
                "data": {
                    "generate": {
                        "phase": if final_resp { "COMPLETED" } else { "STREAMING" },
                        "conversationId": "c_dedup",
                        "requestId": "r_dedup",
                        "turn": {
                            "response": {
                                "finalResponse": final_resp,
                                "selectedResponseId": "rc_dedup",
                                "modelResponses": [{
                                    "responseId": "rc_dedup",
                                    "textResponse": { "text": txt },
                                    "completeness": { "state": if final_resp { "STATE_COMPLETE" } else { "STATE_PARTIAL" } }
                                }]
                            }
                        }
                    }
                }
            })
            .to_string()
        };

        let mut out = String::new();
        let b1 = p
            .push_payload_json(&make_frame(
                "Now let's edit gateway.rs to insert the Nano Banana helper functions cleanly.",
                false,
            ))
            .unwrap();
        out.push_str(&b1.text_deltas.concat());

        // Cumulative frame slightly edits prefix (adds backticks / leading newline) + appends new sentence
        let b2 = p
            .push_payload_json(&make_frame(
                "\nNow let's edit `gateway.rs` to insert the Nano Banana helper functions cleanly. Let's apply this edit now.",
                true,
            ))
            .unwrap();
        out.push_str(&b2.text_deltas.concat());

        assert_eq!(
            out.matches("insert the Nano Banana helper functions cleanly.").count(),
            1,
            "WebChannelStreamParser must not re-emit already streamed text: {out}"
        );
        assert!(out.ends_with("Let's apply this edit now."));
    }

    #[test]
    fn test_webchannel_stream_parser_emits_generated_images_deduped() {
        let mut p = WebChannelStreamParser::new();
        let f1 = json!({
            "data": {
                "generate": {
                    "phase": "STREAMING",
                    "conversationId": "c_img",
                    "requestId": "r_img",
                    "turn": {
                        "response": {
                            "finalResponse": false,
                            "selectedResponseId": "rc_img",
                            "selectedParsedResponse": {
                                "constrainedChildren": [{
                                    "imageContents": [{
                                        "image": {
                                            "url": { "rawUrl": "https://lh3.googleusercontent.com/gg-dl/banana_001" },
                                            "width": 1024,
                                            "height": 1024
                                        },
                                        "contentMetadata": { "title": "Neon Banana" }
                                    }]
                                }]
                            },
                            "modelResponses": [{
                                "responseId": "rc_img",
                                "textResponse": { "text": "Here is your image." },
                                "completeness": { "state": "STATE_PARTIAL" }
                            }]
                        }
                    }
                }
            }
        })
        .to_string();

        let b1 = p.push_payload_json(&f1).unwrap();
        assert_eq!(b1.images.len(), 1);
        assert_eq!(
            b1.images[0].url,
            "https://lh3.googleusercontent.com/gg-dl/banana_001"
        );
        assert_eq!(b1.images[0].title.as_deref(), Some("Neon Banana"));
        assert_eq!(b1.images[0].width, Some(1024));

        // Second cumulative frame repeating same URL must not duplicate
        let b2 = p.push_payload_json(&f1).unwrap();
        assert!(b2.images.is_empty());

        // Real 2026 Nano Banana `generatedImageContent` + `fileAttachment.servingUrl` + float dimensions
        let f_nano = json!({
            "data": {
                "generate": {
                    "phase": "COMPLETED",
                    "conversationId": "c_img",
                    "requestId": "r_img",
                    "turn": {
                        "response": {
                            "finalResponse": true,
                            "selectedResponseId": "rc_img",
                            "selectedParsedResponse": {
                                "constrainedChildren": [{
                                    "__typename": "assistant_boq_bard_application_ast_ImageGenerationOutput",
                                    "generatedImageContent": [{
                                        "contentMetadata": { "title": null, "modelDescription": "Golden Banana" },
                                        "image": {
                                            "fileAttachment": {
                                                "servingUrl": "https://lh3.googleusercontent.com/gg-dl/nano_real_2026",
                                                "imageMetadata": { "width": 1024.0, "height": 1024.0 }
                                            }
                                        }
                                    }]
                                }]
                            },
                            "modelResponses": [{
                                "responseId": "rc_img",
                                "textResponse": { "text": "Your image is ready." },
                                "completeness": { "state": "STATE_COMPLETE" }
                            }]
                        }
                    }
                }
            }
        })
        .to_string();
        let b3 = p.push_payload_json(&f_nano).unwrap();
        assert_eq!(b3.images.len(), 1);
        assert_eq!(
            b3.images[0].url,
            "https://lh3.googleusercontent.com/gg-dl/nano_real_2026"
        );
        assert_eq!(b3.images[0].alt.as_deref(), Some("Golden Banana"));
        assert_eq!(b3.images[0].width, Some(1024));
        assert_eq!(b3.images[0].height, Some(1024));
    }
}
