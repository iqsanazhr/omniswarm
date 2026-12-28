//! Native Pure-Rust Warm Chromium CDP Transport for **OpenAI (ChatGPT)** and **Muse (Meta Hatch)**.
//!
//! - **OpenAI (`chatgpt.com`)**: Pure Direct-Wire via dynamic `__webpack_require__` Sentinel Bridge
//!   (`prepare -> PoW + Turnstile DX VM -> finalize` ~500 ms) + `POST /backend-api/f/conversation/prepare`
//!   + `POST /backend-api/f/conversation` streamed over CDP `Runtime.addBinding("__omniProviderEmit")`.
//!   Zero DOM clicking, zero npm/Node runtime, automatic `usage_limit` failover to `gpt-6-mini`.
//! - **Muse (`muse.ai`)**: Warm headless Chromium tab with `New side chat` session isolation,
//!   React-safe textarea dispatch, and `MutationObserver` delta streaming (`muse-1.3-spark`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use crate::catalog::{AccountCatalog, AccountModel, RealtimeUsageQuota};
use crate::cdp_renew::{find_chromium_binary, parse_devtools_active_port, sanitize_profile_id};
use crate::cdp_transport::{
    clean_path_for_chromium, is_profile_locked, release_stale_profile_processes,
    wait_for_profile_unlock,
};
use crate::protocol::ConversationCursor;
use crate::provider::StreamEvent;

const PROVIDER_BINDING: &str = "__omniProviderEmit";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WebProviderKind {
    Gemini,
    OpenAi,
    Muse,
    Claude,
}

impl WebProviderKind {
    pub fn from_str_lossy(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "openai" | "chatgpt" | "gpt" => Self::OpenAi,
            "muse" | "muse.ai" | "atlas" => Self::Muse,
            "claude" | "anthropic" | "claude.ai" => Self::Claude,
            _ => Self::Gemini,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Gemini => "gemini",
            Self::OpenAi => "openai",
            Self::Muse => "muse",
            Self::Claude => "claude",
        }
    }

    pub fn login_url(&self) -> &'static str {
        match self {
            Self::Gemini => "https://gemini.google.com/app",
            Self::OpenAi => "https://chatgpt.com/",
            Self::Muse => "https://muse.ai/",
            Self::Claude => "https://claude.ai/",
        }
    }

    pub fn warm_url(&self) -> &'static str {
        match self {
            Self::Gemini => "https://gemini.google.com/app",
            Self::OpenAi => "https://chatgpt.com/?temporary-chat=true",
            Self::Muse => "https://muse.ai/",
            Self::Claude => "https://claude.ai/new",
        }
    }
}

#[derive(Debug, Clone)]
pub struct WebProviderSyncResult {
    pub profile_id: String,
    pub provider: WebProviderKind,
    pub authenticated: bool,
    pub tier: String,
    pub label_hint: Option<String>,
    pub catalog: AccountCatalog,
    pub quota: Option<RealtimeUsageQuota>,
}

fn epoch_secs_to_iso8601(secs: i64) -> Option<String> {
    if secs <= 0 {
        return None;
    }
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3_600;
    let minute = (rem % 3_600) / 60;
    let second = rem % 60;
    // Howard Hinnant civil-from-days algorithm (UTC)
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    Some(format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z"))
}

fn parse_openai_wham_quota(usage: Option<&Value>, tier: &str, synced_at: u64) -> RealtimeUsageQuota {
    let mut five_hourly_pct: Option<u32> = None;
    let mut five_hourly_remaining: Option<String> = None;
    let mut five_hourly_resets_at: Option<String> = None;
    let mut weekly_pct: Option<u32> = None;
    let mut weekly_remaining: Option<String> = None;
    let mut weekly_resets_at: Option<String> = None;

    if let Some(rl) = usage.and_then(|u| u.get("rate_limit")) {
        let allowed = rl.get("allowed").and_then(Value::as_bool).unwrap_or(true);
        let limit_reached = rl.get("limit_reached").and_then(Value::as_bool).unwrap_or(false);
        let status_label = if limit_reached || !allowed {
            "Limit reached".to_owned()
        } else {
            "Active (ChatGPT Web)".to_owned()
        };

        let parse_win = |w: &Value| -> Option<(u32, i64, Option<String>)> {
            let used = w
                .get("used_percent")
                .and_then(|v| v.as_f64().or_else(|| v.as_i64().map(|i| i as f64)))
                .map(|f| f.round().clamp(0.0, 100.0) as u32)?;
            let win_secs = w.get("limit_window_seconds").and_then(Value::as_i64).unwrap_or(0);
            let reset_iso = w
                .get("reset_at")
                .and_then(Value::as_i64)
                .and_then(epoch_secs_to_iso8601);
            Some((used, win_secs, reset_iso))
        };

        let primary = rl.get("primary_window").and_then(parse_win);
        let secondary = rl.get("secondary_window").and_then(parse_win);

        match (primary, secondary) {
            (Some((p_used, p_win, p_rst)), Some((s_used, s_win, s_rst))) => {
                if p_win <= s_win {
                    five_hourly_pct = Some(p_used);
                    five_hourly_resets_at = p_rst;
                    five_hourly_remaining = Some(status_label);
                    weekly_pct = Some(s_used);
                    weekly_resets_at = s_rst;
                } else {
                    five_hourly_pct = Some(s_used);
                    five_hourly_resets_at = s_rst;
                    five_hourly_remaining = Some(status_label);
                    weekly_pct = Some(p_used);
                    weekly_resets_at = p_rst;
                }
            }
            (Some((p_used, p_win, p_rst)), None) => {
                if p_win > 0 && p_win <= 86_400 {
                    five_hourly_pct = Some(p_used);
                    five_hourly_resets_at = p_rst;
                    five_hourly_remaining = Some(status_label);
                } else {
                    five_hourly_pct = Some(if limit_reached || !allowed { 100 } else { 0 });
                    five_hourly_remaining = Some(status_label);
                    weekly_pct = Some(p_used);
                    weekly_resets_at = p_rst;
                    if p_win >= 86_400 {
                        let days = p_win / 86_400;
                        weekly_remaining = Some(format!("{days}d window"));
                    }
                }
            }
            (None, Some((s_used, _, s_rst))) => {
                weekly_pct = Some(s_used);
                weekly_resets_at = s_rst;
                five_hourly_pct = Some(if limit_reached || !allowed { 100 } else { 0 });
                five_hourly_remaining = Some(status_label);
            }
            (None, None) => {
                five_hourly_pct = Some(if limit_reached || !allowed { 100 } else { 0 });
                five_hourly_remaining = Some(status_label);
            }
        }
    } else {
        five_hourly_pct = Some(0);
        five_hourly_remaining = Some("Active (ChatGPT Web)".to_owned());
    }

    RealtimeUsageQuota {
        subscription_tier: Some(tier.to_ascii_uppercase()),
        five_hourly_pct,
        five_hourly_remaining,
        five_hourly_resets_at,
        weekly_pct,
        weekly_remaining,
        weekly_resets_at,
        synced_at,
        error: None,
    }
}

#[derive(Debug, Clone)]
pub struct OpenAiWireRequest {
    pub model: String,
    pub prompt: String,
    pub thinking_effort: Option<String>,
    pub conversation_id: Option<String>,
    pub parent_message_id: Option<String>,
    pub temporary_chat: bool,
}

#[derive(Debug, Clone)]
pub struct MuseWireRequest {
    pub prompt: String,
    pub new_side_chat: bool,
}

#[derive(Debug, Clone)]
pub struct ClaudeWireRequest {
    pub model: String,
    pub prompt: String,
    pub effort: String,
    pub conversation_id: Option<String>,
    pub temporary_chat: bool,
}

fn parse_claude_quota(usage: Option<&Value>, tier: &str, authenticated: bool, synced_at: u64) -> RealtimeUsageQuota {
    let mut five_hourly_pct: Option<u32> = None;
    let mut five_hourly_remaining: Option<String> = None;
    let mut five_hourly_resets_at: Option<String> = None;
    let mut weekly_pct: Option<u32> = None;
    let mut weekly_remaining: Option<String> = None;
    let mut weekly_resets_at: Option<String> = None;

    if let Some(u) = usage {
        if let Some(w5) = u.pointer("/windows/5h").or_else(|| u.get("five_hour")) {
            let util = w5
                .get("utilization")
                .and_then(|v| v.as_f64().or_else(|| v.as_i64().map(|i| i as f64)));
            if let Some(f) = util {
                let pct = if f <= 1.0 { (f * 100.0).round() } else { f.round() }.clamp(0.0, 100.0) as u32;
                five_hourly_pct = Some(pct);
            }
            five_hourly_resets_at = w5
                .get("resets_at")
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .or_else(|| v.as_i64().and_then(epoch_secs_to_iso8601))
                });
            let st = w5.get("status").and_then(Value::as_str).unwrap_or("within_limit");
            five_hourly_remaining = Some(if st == "within_limit" {
                "Active (Claude Web)".to_owned()
            } else {
                format!("Claude ({st})")
            });
        }
        if let Some(w7) = u.pointer("/windows/7d").or_else(|| u.get("seven_day")) {
            let util = w7
                .get("utilization")
                .and_then(|v| v.as_f64().or_else(|| v.as_i64().map(|i| i as f64)));
            if let Some(f) = util {
                let pct = if f <= 1.0 { (f * 100.0).round() } else { f.round() }.clamp(0.0, 100.0) as u32;
                weekly_pct = Some(pct);
            }
            weekly_resets_at = w7
                .get("resets_at")
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .or_else(|| v.as_i64().and_then(epoch_secs_to_iso8601))
                });
            weekly_remaining = Some("7-day window".to_owned());
        }
    }

    if five_hourly_remaining.is_none() {
        five_hourly_remaining = Some(if authenticated {
            "Active (Claude Web)".to_owned()
        } else {
            "Not signed in".to_owned()
        });
    }
    if five_hourly_pct.is_none() && authenticated {
        five_hourly_pct = Some(0);
    }

    RealtimeUsageQuota {
        subscription_tier: Some(tier.to_ascii_uppercase()),
        five_hourly_pct,
        five_hourly_remaining,
        five_hourly_resets_at,
        weekly_pct,
        weekly_remaining,
        weekly_resets_at,
        synced_at,
        error: if authenticated {
            None
        } else {
            Some("Claude.ai session not authenticated".to_owned())
        },
    }
}

const CLAUDE_DIRECT_WIRE_JS: &str = r#"
(() => {
  if (window.__omniClaudeWire) return;
  function emit(obj) {
    try {
      if (typeof window.__omniProviderEmit === 'function') {
        window.__omniProviderEmit(JSON.stringify(obj));
      }
    } catch {}
  }
  const activeControllers = new Map();
  let orgCache = { uuid: null, name: null, tier: 'free', fetchedAt: 0 };
  let lastMessageLimit = null;

  function detectTier(org) {
    const raw = JSON.stringify({
      tier: org?.rate_limit_tier || '',
      billing: org?.billing_type || '',
      caps: org?.capabilities || [],
    }).toLowerCase();
    if (raw.includes('ultra')) return 'ultra';
    if (raw.includes('max')) return 'max';
    if (raw.includes('claude_pro') || raw.includes('"pro"') || raw.includes('pro_')) return 'pro';
    return 'free';
  }

  async function ensureOrg(force = false) {
    if (!force && orgCache.uuid && Date.now() - orgCache.fetchedAt < 300000) {
      return orgCache;
    }
    const r = await fetch('/api/organizations', { credentials: 'include' });
    if (!r.ok) throw new Error('organizations HTTP ' + r.status);
    const arr = await r.json();
    if (!Array.isArray(arr) || !arr.length || !arr[0].uuid) {
      throw new Error('Claude belum login (organization kosong)');
    }
    const org = arr[0];
    orgCache = {
      uuid: org.uuid,
      name: org.name || null,
      tier: detectTier(org),
      fetchedAt: Date.now(),
    };
    return orgCache;
  }

  window.__omniClaudeWire = {
    async sync() {
      try {
        const org = await ensureOrg(true);
        let usage = null;
        try {
          const ur = await fetch(`/api/organizations/${org.uuid}/usage`, { credentials: 'include' });
          if (ur.ok) {
            const rawUsage = await ur.json();
            if (rawUsage && (rawUsage.five_hour || rawUsage.seven_day || rawUsage.windows)) {
              usage = rawUsage;
            }
          }
        } catch {}
        if (!usage && lastMessageLimit) {
          usage = lastMessageLimit;
        }
        return {
          authenticated: true,
          orgUuid: org.uuid,
          name: org.name,
          tier: org.tier,
          usage,
        };
      } catch (e) {
        return { authenticated: false, error: String(e && e.message || e) };
      }
    },
    abortJob(jobId) {
      const c = activeControllers.get(jobId);
      if (c) {
        try { c.abort(); } catch {}
        activeControllers.delete(jobId);
      }
    },
    async dispatch(cfg) {
      const jobId = cfg.jobId;
      const ac = new AbortController();
      activeControllers.set(jobId, ac);
      try {
        const org = await ensureOrg(false);
        const isNew = !cfg.conversationId;
        const convId = cfg.conversationId || crypto.randomUUID();
        const humanUuid = crypto.randomUUID();
        const assistantUuid = crypto.randomUUID();
        const model = cfg.model || 'claude-sonnet-5-6';
        const effort = cfg.effort || 'medium';
        const tz = Intl.DateTimeFormat().resolvedOptions().timeZone || 'Asia/Jakarta';

        const body = {
          prompt: cfg.prompt || '',
          timezone: tz,
          locale: 'en-US',
          model,
          effort,
          thinking_mode: 'auto',
          turn_message_uuids: {
            human_message_uuid: humanUuid,
            assistant_message_uuid: assistantUuid,
          },
          attachments: [],
          files: [],
          sync_sources: [],
          completion_request_id: humanUuid,
          rendering_mode: 'messages',
          tools: [],
        };
        if (isNew) {
          body.create_conversation_params = {
            name: '',
            model,
            include_conversation_preferences: false,
            paprika_mode: null,
            compass_mode: null,
            tool_search_mode: 'off',
            is_temporary: Boolean(cfg.temporaryChat),
          };
        }

        const res = await fetch(`/api/organizations/${org.uuid}/chat_conversations/${convId}/completion`, {
          method: 'POST',
          credentials: 'include',
          headers: {
            'content-type': 'application/json',
            'accept': 'text/event-stream',
            'anthropic-client-platform': 'web_claude_ai',
            'anthropic-client-version': '1.0.0',
          },
          body: JSON.stringify(body),
          signal: ac.signal,
        });
        if (!res.ok || !res.body) {
          let errTxt = '';
          try { errTxt = (await res.text()).slice(0, 400); } catch {}
          emit({ job_id: jobId, t: 'err', status: res.status, message: errTxt || ('HTTP ' + res.status) });
          return;
        }
        emit({ job_id: jobId, t: 'meta', conversation_id: convId, assistant_uuid: assistantUuid });
        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buf = '';
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const lines = buf.split(/\r?\n/);
          buf = lines.pop() || '';
          for (const line of lines) {
            if (line.startsWith('data:')) {
              if (line.includes('"message_limit"')) {
                try {
                  const p = JSON.parse(line.slice(5).trim());
                  if (p && p.message_limit) lastMessageLimit = p.message_limit;
                } catch {}
              }
              emit({ job_id: jobId, t: 'line', data: line });
            }
          }
        }
        if (buf.startsWith('data:')) {
          emit({ job_id: jobId, t: 'line', data: buf });
        }
        emit({ job_id: jobId, t: 'done' });
      } catch (err) {
        if (err && err.name === 'AbortError') {
          emit({ job_id: jobId, t: 'done' });
        } else {
          emit({ job_id: jobId, t: 'err', status: 502, message: String(err && err.message || err) });
        }
      } finally {
        activeControllers.delete(jobId);
      }
    }
  };
})();
"#;

const OPENAI_DIRECT_WIRE_JS: &str = r#"
(() => {
  if (window.__omniOpenAiWire) return;
  function emit(obj) {
    try {
      if (typeof window.__omniProviderEmit === 'function') {
        window.__omniProviderEmit(JSON.stringify(obj));
      }
    } catch {}
  }
  const activeControllers = new Map();
  let sessionCache = { accessToken: null, accountId: null, email: null, expiresAt: 0 };
  let bridgeState = { ready: false, prepareModId: null, prepareFn: null };

  async function ensureSession(force = false) {
    if (!force && sessionCache.accessToken && Date.now() < sessionCache.expiresAt - 60000) {
      return sessionCache;
    }
    const r = await fetch('/api/auth/session', { credentials: 'include' });
    if (!r.ok) throw new Error('session HTTP ' + r.status);
    const s = await r.json();
    if (!s || !s.accessToken) throw new Error('ChatGPT belum login (accessToken kosong)');
    const expMs = s.expires ? Date.parse(s.expires) : (Date.now() + 3600000);
    sessionCache = {
      accessToken: s.accessToken,
      accountId: s.account?.id || null,
      email: s.user?.email || s.user?.name || null,
      expiresAt: Number.isFinite(expMs) ? expMs : (Date.now() + 3600000),
    };
    return sessionCache;
  }

  async function ensureSentinelBridge() {
    if (bridgeState.ready && typeof bridgeState.prepareFn === 'function') return bridgeState;
    const rawCandidates = [];
    try {
      const m = window.__reactRouterManifest;
      if (m?.entry?.module) rawCandidates.push(m.entry.module);
      if (Array.isArray(m?.entry?.imports)) rawCandidates.push(...m.entry.imports);
    } catch {}
    try {
      for (const el of document.querySelectorAll('link[href*=".js"], script[src*=".js"]')) {
        const u = el.getAttribute('href') || el.getAttribute('src');
        if (u) rawCandidates.push(u);
      }
    } catch {}
    try {
      for (const e of performance.getEntriesByType('resource')) {
        if (e && e.name) rawCandidates.push(e.name);
      }
    } catch {}
    const urls = [...new Set(
      rawCandidates
        .map((u) => { try { return new URL(u, location.origin).href; } catch { return ''; } })
        .filter((u) => u.includes('.js') && (u.includes('chatgpt.com') || u.includes('oaistatic.com')))
    )];
    let wreq = null;
    for (const u of urls) {
      try {
        const m = await import(u);
        if (typeof m.__webpack_require__ === 'function' && m.__webpack_require__.m) {
          wreq = m.__webpack_require__;
          break;
        }
      } catch {}
    }
    if (!wreq) throw new Error('Tidak menemukan runtime __webpack_require__ di chatgpt.com');
    let prepareModId = null;
    for (const [id, fn] of Object.entries(wreq.m)) {
      const s = String(fn);
      if (s.includes('/sentinel/chat-requirements/prepare') && s.includes('safePost') && s.length < 1200) {
        prepareModId = id;
        break;
      }
    }
    if (!prepareModId) throw new Error('Tidak menemukan module Sentinel prepare');
    const mod = wreq(prepareModId);
    const prepareFn = Object.values(mod).find((v) => typeof v === 'function');
    if (!prepareFn) throw new Error('Fungsi Sentinel prepare tidak ditemukan');
    bridgeState = { ready: true, prepareModId, prepareFn };
    return bridgeState;
  }

  async function mintFreshSentinel(signal) {
    const [sess, bridge] = await Promise.all([ensureSession(), ensureSentinelBridge()]);
    const prepared = await bridge.prepareFn(signal, sess.accountId || undefined);
    let finalToken = prepared?.chatRequirements?.token || null;
    if (!finalToken && prepared?.chatRequirements?.prepare_token) {
      const finResp = await fetch('https://chatgpt.com/backend-api/sentinel/chat-requirements/finalize', {
        method: 'POST',
        credentials: 'include',
        headers: {
          'Content-Type': 'application/json',
          'Authorization': 'Bearer ' + sess.accessToken,
          ...(sess.accountId ? { 'ChatGPT-Account-Id': sess.accountId } : {}),
        },
        body: JSON.stringify({
          prepare_token: prepared.chatRequirements.prepare_token,
          proofofwork: prepared.proofToken ?? undefined,
          turnstile: prepared.turnstileToken ?? undefined,
        }),
        signal,
      });
      if (!finResp.ok) throw new Error('Sentinel finalize HTTP ' + finResp.status);
      const finJson = await finResp.json();
      finalToken = finJson.token;
    }
    const headers = {};
    if (finalToken) headers['OpenAI-Sentinel-Chat-Requirements-Token'] = finalToken;
    if (prepared?.proofToken) headers['OpenAI-Sentinel-Proof-Token'] = prepared.proofToken;
    if (prepared?.turnstileToken) headers['OpenAI-Sentinel-Turnstile-Token'] = prepared.turnstileToken;
    return { accessToken: sess.accessToken, accountId: sess.accountId, headers };
  }

  window.__omniOpenAiWire = {
    async sync() {
      const sess = await ensureSession(true);
      const h = { Authorization: 'Bearer ' + sess.accessToken };
      const [modelsResp, usageResp] = await Promise.all([
        fetch('/backend-api/models', { credentials: 'include', headers: h }).then((r) => r.ok ? r.json() : null).catch(() => null),
        fetch('/backend-api/wham/usage', { credentials: 'include', headers: h }).then((r) => r.ok ? r.json() : null).catch(() => null),
      ]);
      const models = (modelsResp?.models || []).map((m) => ({
        slug: m.slug,
        title: m.title || m.slug,
        reasoning_type: m.reasoning_type || 'none',
        max_tokens: m.max_tokens || 32768,
        tags: m.tags || [],
        is_work_mode_model: Boolean(m.is_work_mode_model),
      }));
      return {
        authenticated: true,
        email: sess.email || usageResp?.email || null,
        planType: usageResp?.plan_type || 'free',
        usage: usageResp || null,
        models,
      };
    },
    abortJob(jobId) {
      const c = activeControllers.get(jobId);
      if (c) { try { c.abort(); } catch {} activeControllers.delete(jobId); }
    },
    async dispatch(cfg) {
      const { jobId, model = 'auto', prompt = '', thinkingEffort = null, conversationId = null, parentMessageId = null, temporaryChat = true } = cfg;
      const ctrl = new AbortController();
      activeControllers.set(jobId, ctrl);
      try {
        const mint = await mintFreshSentinel(ctrl.signal);
        const traceId = crypto.randomUUID();
        const msgId = crypto.randomUUID();
        const deviceId = (document.cookie.match(/oai-did=([^;]+)/) || [])[1] || crypto.randomUUID();
        const effParentId = parentMessageId || 'client-created-root';
        const historyOff = Boolean(temporaryChat && !conversationId);
        const commonHeaders = {
          'Content-Type': 'application/json',
          'Authorization': 'Bearer ' + mint.accessToken,
          'OAI-Language': 'en-US',
          'OAI-Device-Id': deviceId,
          'oai-did': deviceId,
          'x-oai-turn-trace-id': traceId,
          ...(mint.accountId ? { 'ChatGPT-Account-Id': mint.accountId } : {}),
        };
        const rPrep = await fetch('https://chatgpt.com/backend-api/f/conversation/prepare', {
          method: 'POST', credentials: 'include', headers: commonHeaders,
          body: JSON.stringify({
            action: 'next', history_and_training_disabled: historyOff, model,
            parent_message_id: effParentId, timezone: 'Asia/Jakarta', timezone_offset_min: -420,
            is_do_not_remember: false, supported_encodings: ['v1'],
            ...(conversationId ? { conversation_id: conversationId } : {}),
          }),
          signal: ctrl.signal,
        });
        const prepJson = rPrep.ok ? await rPrep.json().catch(() => ({})) : {};
        const rConv = await fetch('https://chatgpt.com/backend-api/f/conversation', {
          method: 'POST', credentials: 'include',
          headers: Object.assign({}, commonHeaders, mint.headers, {
            'Accept': 'text/event-stream',
            ...(prepJson.conduit_token ? { 'x-conduit-token': prepJson.conduit_token } : {}),
          }),
          body: JSON.stringify({
            action: 'next', history_and_training_disabled: historyOff, model,
            parent_message_id: effParentId, timezone: 'Asia/Jakarta', timezone_offset_min: -420,
            is_do_not_remember: false,
            ...(conversationId ? { conversation_id: conversationId } : {}),
            ...(thinkingEffort ? { thinking_effort: thinkingEffort } : {}),
            messages: [{
              id: msgId, author: { role: 'user' }, create_time: Date.now() / 1000,
              content: { content_type: 'text', parts: [prompt] }, metadata: {},
            }],
            supported_encodings: ['v1'],
          }),
          signal: ctrl.signal,
        });
        if (!rConv.ok) {
          const errTxt = await rConv.text().catch(() => '');
          let msg = errTxt.slice(0, 600);
          try { const j = JSON.parse(errTxt); if (j?.detail?.message) msg = j.detail.message; } catch {}
          emit({ job_id: jobId, t: 'err', status: rConv.status, message: msg });
          return;
        }
        const reader = rConv.body.getReader();
        const dec = new TextDecoder('utf-8');
        let buf = '';
        let finished = false;
        while (!finished) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          const lines = buf.split('\n');
          buf = lines.pop() || '';
          for (const line of lines) {
            emit({ job_id: jobId, t: 'line', data: line });
            const trimmed = line.trim();
            if (trimmed === 'data: [DONE]' || trimmed.includes('"message_stream_complete"')) {
              finished = true;
              break;
            }
          }
        }
        if (buf && !finished) emit({ job_id: jobId, t: 'line', data: buf });
        emit({ job_id: jobId, t: 'done', status: rConv.status });
      } catch (err) {
        emit({ job_id: jobId, t: 'err', status: 502, message: String(err?.message || err) });
      } finally {
        activeControllers.delete(jobId);
      }
    },
  };
})();
"#;

const MUSE_WARM_JS: &str = r#"
(() => {
  if (window.__omniMuseWire) return;
  window.__omniMuseWs = window.__omniMuseWs || {
    openCount: 0,
    connected: false,
    lastOpenAt: 0,
    lastRxAt: 0,
    lastCloseAt: 0,
    lastUrl: '',
  };
  const OrigWS = window.WebSocket;
  if (typeof OrigWS === 'function' && !OrigWS.__omniMuseWrapped) {
    const WrappedWS = function(url, protocols) {
      const ws = protocols !== undefined ? new OrigWS(url, protocols) : new OrigWS(url);
      const uStr = String(url || '');
      if (uStr.includes('metaaivm.com')) {
        window.__omniMuseWs.lastUrl = uStr.split('?')[0];
        ws.addEventListener('open', () => {
          window.__omniMuseWs.openCount += 1;
          window.__omniMuseWs.connected = true;
          window.__omniMuseWs.lastOpenAt = Date.now();
        });
        ws.addEventListener('message', () => {
          window.__omniMuseWs.connected = true;
          window.__omniMuseWs.lastRxAt = Date.now();
        });
        ws.addEventListener('close', () => {
          window.__omniMuseWs.openCount = Math.max(0, window.__omniMuseWs.openCount - 1);
          window.__omniMuseWs.connected = window.__omniMuseWs.openCount > 0;
          window.__omniMuseWs.lastCloseAt = Date.now();
        });
        ws.addEventListener('error', () => {
          window.__omniMuseWs.connected = window.__omniMuseWs.openCount > 0;
        });
      }
      return ws;
    };
    WrappedWS.prototype = OrigWS.prototype;
    Object.assign(WrappedWS, OrigWS);
    WrappedWS.__omniMuseWrapped = true;
    window.WebSocket = WrappedWS;
  }
  function emit(obj) {
    try {
      if (typeof window.__omniProviderEmit === 'function') {
        window.__omniProviderEmit(JSON.stringify(obj));
      }
    } catch {}
  }
  function getThreadEl() { return document.querySelector('[role="region"][aria-label="Chat thread"]'); }
  function getStatusText() {
    const el = document.querySelector('[data-testid="hatch-status-panel-sliding-surface"]');
    return (el?.innerText || '').trim();
  }
  function isAgentIdle() {
    if (document.querySelector('button[aria-label*="Stop" i], button[aria-label*="Cancel" i]')) {
      return false;
    }
    const thread = getThreadEl();
    if (thread) {
      const tail = (thread.innerText || '').slice(-160).toLowerCase();
      if (/\b(working|thinking|running|still sending)\b/.test(tail)) {
        return false;
      }
    }
    const lines = getStatusText().split(/\r?\n/).map((s) => s.trim().toLowerCase()).filter(Boolean);
    if (!lines.length) return true;
    const head = lines.slice(0, 2).join(' ');
    if (/\b(working|running|thinking|searching|executing|reconnecting|connecting)\b/.test(head)) {
      return false;
    }
    return head.includes('idle') || head.includes('connected');
  }
  function countCopyButtons() {
    return document.querySelectorAll('button[aria-label="Copy response"]').length;
  }
  function shouldSkipNode(el) {
    if (!el || el.nodeType !== 1) return false;
    const tag = el.tagName;
    if (tag === 'BUTTON' || tag === 'SVG' || tag === 'STYLE' || tag === 'SCRIPT' || tag === 'NOSCRIPT' || tag === 'TEMPLATE') {
      return true;
    }
    if (el.getAttribute('data-copy-exclude') === 'true') return true;
    const role = (el.getAttribute('role') || '').toLowerCase();
    if (role === 'button' || role === 'menu' || role === 'menuitem' || role === 'tooltip') return true;
    const tid = (el.getAttribute('data-testid') || '').toLowerCase();
    if (tid.includes('suggestion') || tid.includes('quick-reply') || tid.includes('follow-up') || tid.includes('action-rail')) {
      return true;
    }
    const cls = typeof el.className === 'string' ? el.className : '';
    if (/\bborder-dashed\b/.test(cls)) return true;
    return false;
  }

  function extractCodeBlockMarkdown(codeWrap) {
    const pre = codeWrap.tagName === 'PRE' ? codeWrap : codeWrap.querySelector('pre');
    if (!pre) return '';
    let lang = (codeWrap.getAttribute && codeWrap.getAttribute('data-lang')) || '';
    const codeEl = pre.querySelector('code');
    if (!lang && codeEl && codeEl.className) {
      const m = String(codeEl.className).match(/language-([a-z0-9_+-]+)/i);
      if (m) lang = m[1];
    }
    const lineEls = pre.querySelectorAll('.chl-line');
    let rawCode = '';
    if (lineEls.length > 0) {
      rawCode = [...lineEls].map((l) => (l.textContent || '').replace(/\r?\n$/, '')).join('\n');
    } else {
      rawCode = (codeEl ? codeEl.textContent : pre.textContent) || '';
    }
    rawCode = rawCode.replace(/^\n+|\n+$/g, '');
    return '\n\n```' + lang + '\n' + rawCode + '\n```\n\n';
  }

  function domToMarkdown(node, listDepth = 0) {
    if (!node) return '';
    if (node.nodeType === 3) {
      return (node.nodeValue || '').replace(/\u00A0/g, ' ');
    }
    if (node.nodeType !== 1) return '';
    if (shouldSkipNode(node)) return '';

    const tag = node.tagName;
    if (node.classList && node.classList.contains('ur-sm-code')) {
      return extractCodeBlockMarkdown(node);
    }
    // Muse wraps `.ur-sm-code` together with a language-label/copy header sibling inside one container.
    // Detect that direct container and emit ONLY the clean fenced code block (omitting the stray header label).
    if (tag === 'DIV' && node.children.length <= 3) {
      const directCode = [...node.children].find((ch) => ch.classList && ch.classList.contains('ur-sm-code'));
      if (directCode) {
        return extractCodeBlockMarkdown(directCode);
      }
    }
    if (tag === 'PRE') {
      return extractCodeBlockMarkdown(node);
    }
    if (tag === 'BR') return '\n';
    if (tag === 'HR') return '\n\n---\n\n';
    if (tag === 'CODE') {
      const txt = (node.textContent || '').trim();
      if (!txt) return '';
      const delim = txt.includes('`') ? '``' : '`';
      return delim + txt + delim;
    }
    if (tag === 'STRONG' || tag === 'B') {
      const inner = [...node.childNodes].map((c) => domToMarkdown(c, listDepth)).join('').trim();
      return inner ? '**' + inner + '**' : '';
    }
    if (tag === 'EM' || tag === 'I') {
      const inner = [...node.childNodes].map((c) => domToMarkdown(c, listDepth)).join('').trim();
      return inner ? '*' + inner + '*' : '';
    }
    if (tag === 'A') {
      const inner = [...node.childNodes].map((c) => domToMarkdown(c, listDepth)).join('').trim();
      const href = node.getAttribute('href') || '';
      if (!inner) return '';
      if (href && /^https?:\/\//i.test(href) && inner !== href) {
        return '[' + inner + '](' + href + ')';
      }
      return inner;
    }
    if (/^H[1-6]$/.test(tag)) {
      const lvl = Number(tag[1]);
      const inner = [...node.childNodes].map((c) => domToMarkdown(c, listDepth)).join('').trim();
      return inner ? '\n\n' + '#'.repeat(lvl) + ' ' + inner + '\n\n' : '';
    }
    if (tag === 'UL' || tag === 'OL') {
      const ordered = tag === 'OL';
      let idx = 1;
      const items = [];
      for (const ch of node.children) {
        if (ch.tagName !== 'LI' || shouldSkipNode(ch)) continue;
        const inner = [...ch.childNodes].map((c) => domToMarkdown(c, listDepth + 1)).join('').trim();
        if (!inner) continue;
        const indent = '  '.repeat(listDepth);
        const marker = ordered ? (idx++ + '. ') : '- ';
        const indented = inner.replace(/\n(?!$)/g, '\n' + indent + '  ');
        items.push(indent + marker + indented);
      }
      if (!items.length) return '';
      return (listDepth === 0 ? '\n\n' : '\n') + items.join('\n') + (listDepth === 0 ? '\n\n' : '');
    }
    if (tag === 'BLOCKQUOTE') {
      const inner = [...node.childNodes].map((c) => domToMarkdown(c, listDepth)).join('').trim();
      if (!inner) return '';
      return '\n\n' + inner.split('\n').map((l) => '> ' + l).join('\n') + '\n\n';
    }
    if (tag === 'TABLE') {
      const rows = [...node.querySelectorAll('tr')].map((tr) =>
        [...tr.querySelectorAll('th, td')].map((cell) =>
          [...cell.childNodes].map((c) => domToMarkdown(c, listDepth)).join('').replace(/\s+/g, ' ').trim()
        )
      ).filter((r) => r.length > 0);
      if (!rows.length) return '';
      const header = '| ' + rows[0].join(' | ') + ' |';
      const sep = '| ' + rows[0].map(() => '---').join(' | ') + ' |';
      const body = rows.slice(1).map((r) => '| ' + r.join(' | ') + ' |');
      return '\n\n' + [header, sep, ...body].join('\n') + '\n\n';
    }
    if (tag === 'P') {
      const inner = [...node.childNodes].map((c) => domToMarkdown(c, listDepth)).join('').trim();
      return inner ? '\n\n' + inner + '\n\n' : '';
    }
    const inner = [...node.childNodes].map((c) => domToMarkdown(c, listDepth)).join('');
    if (tag === 'DIV' || tag === 'SECTION' || tag === 'ARTICLE') {
      // Preserve block boundary if this div directly contains block-level text or sits among sibling message parts
      const t = inner.trim();
      if (!t) return '';
      return inner;
    }
    return inner;
  }

  function cleanMarkdown(raw) {
    if (!raw) return '';
    return raw
      .replace(/\r\n/g, '\n')
      .replace(/[ \t]+\n/g, '\n')
      .replace(/\n{3,}/g, '\n\n')
      .trim();
  }

  function getAssistantMessageEls() {
    const thread = getThreadEl();
    const scope = thread || document;
    const byRole = [...scope.querySelectorAll('[data-message-item="true"][data-message-role="assistant"]')];
    if (byRole.length > 0) return byRole;
    return [...scope.querySelectorAll('[data-message-item="true"][data-message-side="agent"]')];
  }

  function extractThreadText() {
    const thread = getThreadEl();
    if (!thread) return '';
    return cleanMarkdown(domToMarkdown(thread, 0));
  }
  function getComposer() {
    return document.querySelector('textarea[placeholder="Message"]')
      || document.querySelector('textarea')
      || document.querySelector('[contenteditable="true"]');
  }
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  let activeObserver = null;
  let activeTimer = null;

  function isLikelyMuseLoginScreen() {
    const host = (location.hostname || '').toLowerCase();
    const path = (location.pathname || '').toLowerCase();
    if (host !== 'muse.ai' && !host.endsWith('.muse.ai')) return true;
    if (path.includes('/login') || path.includes('/signin') || path.includes('/auth')) return true;
    if (getComposer() || getThreadEl()) return false;
    const btns = [...document.querySelectorAll('button, a')];
    return btns.some((b) => /^(sign in|log in|continue with meta|continue with google|continue with email)/i.test((b.innerText || '').trim()));
  }

  window.__omniMuseWire = {
    async sync(maxWaitMs = 18000) {
      const deadline = Date.now() + Math.max(1000, Number(maxWaitMs) || 18000);
      let loginScreenSince = 0;
      while (Date.now() < deadline) {
        const authed = Boolean(getComposer() || getThreadEl());
        if (authed) {
          return {
            authenticated: true,
            url: location.href,
            title: document.title,
          };
        }
        if (isLikelyMuseLoginScreen()) {
          if (!loginScreenSince) loginScreenSince = Date.now();
          if (Date.now() - loginScreenSince >= 3500) break;
        } else {
          loginScreenSince = 0;
        }
        await sleep(450);
      }
      return {
        authenticated: Boolean(getComposer() || getThreadEl()),
        url: location.href,
        title: document.title,
      };
    },
    wsHealth() {
      const ws = window.__omniMuseWs || {};
      const statusTxt = getStatusText();
      const lowerSt = statusTxt.toLowerCase();
      const uiConnected = lowerSt.includes('connected') || lowerSt.includes('idle') || lowerSt.includes('working');
      return {
        connected: Boolean(ws.connected) || (ws.openCount > 0),
        openCount: Number(ws.openCount || 0),
        lastRxAt: Number(ws.lastRxAt || 0),
        uiConnected,
        hasComposer: Boolean(getComposer()),
        hasThread: Boolean(getThreadEl()),
        url: location.href,
        statusText: statusTxt.slice(0, 120),
      };
    },
    cancelActive() {
      if (activeObserver) { try { activeObserver.disconnect(); } catch {} activeObserver = null; }
      if (activeTimer) { clearInterval(activeTimer); activeTimer = null; }
    },
    async openNewSideChat() {
      let newBtn = document.querySelector('[data-testid="hatch-chat-compose"]')
        || document.querySelector('button[aria-label="New side chat"]')
        || [...document.querySelectorAll('[data-testid="hatch-side-chats-panel-content"] button, button')]
          .find((b) => /^new side chat$/i.test((b.getAttribute('aria-label') || b.innerText || '').trim()));
      if (!newBtn) {
        const chatNav = document.querySelector('[data-testid="hatch-nav-chat"]');
        if (chatNav) { chatNav.click(); await sleep(500); }
        const trigger = document.querySelector('[data-testid="hatch-chat-switcher-trigger"]');
        if (trigger) { trigger.click(); await sleep(450); }
        newBtn = document.querySelector('[data-testid="hatch-chat-compose"]')
          || document.querySelector('button[aria-label="New side chat"]')
          || [...document.querySelectorAll('button')]
            .find((b) => /^new side chat$/i.test((b.getAttribute('aria-label') || b.innerText || '').trim()));
      }
      if (newBtn) { newBtn.click(); await sleep(650); }
    },
    async dispatch(cfg) {
      const { jobId, prompt = '', newSideChat = true, timeoutMs = 90000, approvedBridgeHost = '' } = cfg;
      this.cancelActive();
      const startedAt = Date.now();
      if (newSideChat) await this.openNewSideChat();
      const composer = getComposer();
      if (!composer) {
        emit({ job_id: jobId, t: 'err', status: 503, message: 'Composer muse.ai tidak ditemukan (belum login?)' });
        return;
      }
      const baselineText = extractThreadText();
      const baselineCopyCount = countCopyButtons();
      const baselineMsgIds = new Set(
        [...document.querySelectorAll('[data-message-item="true"]')]
          .map((el) => el.getAttribute('data-message-id') || '')
          .filter(Boolean)
      );
      const promptNeedle = prompt.trim();

      async function fillAndSend() {
        const c = getComposer();
        if (!c) return;
        c.click(); c.focus();
        if (c.tagName === 'TEXTAREA') {
          const setter = Object.getOwnPropertyDescriptor(window.HTMLTextAreaElement.prototype, 'value')?.set;
          if (setter) setter.call(c, prompt); else c.value = prompt;
          c.dispatchEvent(new Event('input', { bubbles: true }));
        } else {
          document.execCommand('selectAll', false, null);
          document.execCommand('insertText', false, prompt);
        }
        await sleep(220);
        const sendBtn = [...document.querySelectorAll('button')]
          .find((b) => /^send|send message/i.test((b.getAttribute('aria-label') || b.innerText || '').trim()) && !b.disabled);
        if (sendBtn) sendBtn.click();
        else c.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true, cancelable: true }));
      }
      await fillAndSend();
      await sleep(550);
      const checkComp = getComposer();
      if (checkComp && checkComp.tagName === 'TEXTAREA' && (checkComp.value || '').trim().length > 0) {
        await fillAndSend();
      }

      let lastEmitted = '';
      const emittedByBubble = new Map(); // msgId -> string already emitted for that bubble
      let emittedBubbleCount = 0;
      let sawStart = false;
      let lastChangeAt = Date.now();
      let lastApproveAttemptAt = 0;
      let approveBusy = false;

      async function maybeApproveBridgeHost() {
        if (!approvedBridgeHost || approveBusy) return;
        const now = Date.now();
        if (now - lastApproveAttemptAt < 2400) return;
        const stLower = getStatusText().toLowerCase();
        const bodyLower = (document.body?.innerText || '').toLowerCase();
        const needsApp = stLower.includes('needs approval')
          || stLower.includes('needs review')
          || bodyLower.includes('needs your approval');
        if (!needsApp) return;
        lastApproveAttemptAt = now;
        approveBusy = true;
        try {
          const revBtn = [...document.querySelectorAll('button, [role="button"]')]
            .find((b) => /^review$/i.test((b.innerText || '').trim()) && !b.disabled);
          if (revBtn) {
            revBtn.click();
            await sleep(600);
          }
          const nowLower = (document.body?.innerText || '').toLowerCase();
          if (!nowLower.includes(approvedBridgeHost.toLowerCase())) return;
          const moreBtn = document.querySelector('button[aria-label="More allow options"]');
          if (moreBtn && !moreBtn.disabled) {
            moreBtn.focus();
            moreBtn.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, cancelable: true, button: 0, pointerId: 1, pointerType: 'mouse', isPrimary: true }));
            await sleep(450);
            let alwaysEl = [...document.querySelectorAll('[data-radix-popper-content-wrapper] [role="menuitem"], [role="menuitem"], [data-radix-popper-content-wrapper] *, [role="option"]')]
              .find((el) => /always allow/i.test((el.innerText || '').trim()));
            if (!alwaysEl) {
              moreBtn.click();
              await sleep(450);
              alwaysEl = [...document.querySelectorAll('[data-radix-popper-content-wrapper] [role="menuitem"], [role="menuitem"], [data-radix-popper-content-wrapper] *, [role="option"]')]
                .find((el) => /always allow/i.test((el.innerText || '').trim()));
            }
            if (alwaysEl) {
              const target = alwaysEl.closest('[role="menuitem"]') || alwaysEl;
              target.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, cancelable: true, button: 0, pointerId: 1, pointerType: 'mouse', isPrimary: true }));
              target.dispatchEvent(new MouseEvent('mouseup', { bubbles: true, cancelable: true, button: 0 }));
              target.click();
              await sleep(700);
              return;
            }
          }
          const directAlwaysBtn = [...document.querySelectorAll('button')]
            .find((b) => /^always allow/i.test((b.innerText || '').trim()) && !b.disabled);
          if (directAlwaysBtn) {
            directAlwaysBtn.click();
            await sleep(800);
            return;
          }
          const allowBtn = [...document.querySelectorAll('button')]
            .find((b) => /^(allow|allow once|approve)$/i.test((b.innerText || '').trim()) && !b.disabled);
          if (allowBtn) {
            allowBtn.click();
            await sleep(600);
          }
        } finally {
          approveBusy = false;
        }
      }

      function stripTransientMuseStatus(raw) {
        if (!raw) return '';
        const transientRe = /^(?:still\s+sending\.{0,3}|sending\.{0,3}|delivery\s+not\s+confirmed\.{0,3}|sent|delivered|just\s+now|thinking\.{0,3}|working\.{0,3}|typing\.{0,3}|generating\.{0,3}|searching\.{0,3})$/i;
        const lines = raw.split(/\r?\n/);
        while (lines.length && (!lines[0].trim() || transientRe.test(lines[0].trim()))) {
          lines.shift();
        }
        while (lines.length && (!lines[lines.length - 1].trim() || transientRe.test(lines[lines.length - 1].trim()))) {
          lines.pop();
        }
        return lines.join('\n').trim();
      }

      function computeNewAssistantBubbles() {
        const els = getAssistantMessageEls();
        const fresh = [];
        for (let i = 0; i < els.length; i++) {
          const el = els[i];
          const id = el.getAttribute('data-message-id') || ('idx-' + i);
          if (baselineMsgIds.has(id)) continue;
          const md = stripTransientMuseStatus(cleanMarkdown(domToMarkdown(el, 0)));
          if (md) fresh.push({ id, md });
        }
        return fresh;
      }

      function computeReplyFallback() {
        const full = extractThreadText();
        if (!full || full === baselineText) return '';
        let tail = (baselineText && full.startsWith(baselineText)) ? full.slice(baselineText.length).trim() : full;
        const idx = tail.lastIndexOf(promptNeedle);
        let raw = '';
        if (idx >= 0) {
          raw = tail.slice(idx + promptNeedle.length).trim();
        } else {
          const shortN = promptNeedle.slice(0, 40);
          const sIdx = shortN ? tail.lastIndexOf(shortN) : -1;
          raw = sIdx >= 0 ? tail.slice(sIdx + shortN.length).trim() : '';
        }
        return stripTransientMuseStatus(raw);
      }

      const tick = () => {
        const now = Date.now();
        const elapsed = now - startedAt;
        if (approvedBridgeHost && !approveBusy) {
          void maybeApproveBridgeHost();
        }
        const idle = isAgentIdle();
        const copyDone = countCopyButtons() > baselineCopyCount;

        // Primary path: per-bubble assistant message extraction (preserves Markdown, separates multiple bubbles cleanly with \n\n, never merges or scrambles text).
        const freshBubbles = computeNewAssistantBubbles();
        if (freshBubbles.length > 0) {
          for (const b of freshBubbles) {
            const prev = emittedByBubble.get(b.id) || '';
            if (b.md === prev) continue;
            let delta = '';
            if (!prev) {
              delta = (emittedBubbleCount > 0 ? '\n\n' : '') + b.md;
              emittedByBubble.set(b.id, b.md);
              emittedBubbleCount += 1;
            } else if (b.md.startsWith(prev)) {
              delta = b.md.slice(prev.length);
              emittedByBubble.set(b.id, b.md);
            } else if (b.md.includes(prev)) {
              const idx = b.md.indexOf(prev);
              delta = b.md.slice(idx + prev.length);
              emittedByBubble.set(b.id, b.md);
            } else {
              // Handle minor inline markdown upgrade (e.g. plain text wrapped in `code` or **bold**)
              // Only emit genuinely new trailing lines/content so we never scramble mid-sentence.
              const prevLines = prev.split('\n');
              const curLines = b.md.split('\n');
              if (curLines.length > prevLines.length) {
                const extra = curLines.slice(prevLines.length).join('\n');
                if (extra.trim()) {
                  delta = '\n' + extra;
                }
                emittedByBubble.set(b.id, b.md);
              }
            }
            if (delta) {
              sawStart = true;
              lastChangeAt = now;
              emit({ job_id: jobId, t: 'delta', text: delta });
            }
          }
        } else if (emittedBubbleCount === 0) {
          // Fallback if Muse ever changes `data-message-item` attributes
          const reply = computeReplyFallback();
          if (reply && reply !== lastEmitted) {
            sawStart = true;
            let delta = '';
            if (reply.startsWith(lastEmitted)) {
              delta = reply.slice(lastEmitted.length);
              lastEmitted = reply;
            } else if (lastEmitted && reply.includes(lastEmitted)) {
              const idx = reply.indexOf(lastEmitted);
              delta = reply.slice(idx + lastEmitted.length);
              lastEmitted = reply;
            } else if (!lastEmitted) {
              delta = reply;
              lastEmitted = reply;
            }
            lastChangeAt = now;
            if (delta) emit({ job_id: jobId, t: 'delta', text: delta });
          }
        }
        const quietMs = now - lastChangeAt;
        const hardQuietMs = approvedBridgeHost ? 55000 : 18000;
        if (sawStart && ((copyDone && idle && quietMs >= 450) || (idle && quietMs >= 1300) || quietMs >= hardQuietMs)) {
          this.cancelActive();
          emit({ job_id: jobId, t: 'done', status: 200 });
          return;
        }
        if (!sawStart) {
          const rawTail = (extractThreadText() || '').slice(-220).toLowerCase();
          if (elapsed > 3500 && rawTail.includes('delivery not confirmed')) {
            this.cancelActive();
            emit({ job_id: jobId, t: 'err', code: 'ws_stale', status: 503, message: 'Muse WebSocket delivery not confirmed (will auto-reload)' });
            return;
          }
          const wsState = window.__omniMuseWs;
          if (elapsed > 10000 && wsState && wsState.lastUrl && !wsState.connected) {
            this.cancelActive();
            emit({ job_id: jobId, t: 'err', code: 'ws_stale', status: 503, message: 'Muse Noise WebSocket disconnected (will auto-reload)' });
            return;
          }
          if (elapsed > 16000 && rawTail.includes('still sending')) {
            this.cancelActive();
            emit({ job_id: jobId, t: 'err', code: 'ws_stale', status: 503, message: 'Muse pesan tertahan di Still sending (will auto-reload)' });
            return;
          }
        }
        if (elapsed > timeoutMs) {
          this.cancelActive();
          if (sawStart) emit({ job_id: jobId, t: 'done', status: 200 });
          else emit({ job_id: jobId, t: 'err', status: 504, message: 'Timeout menunggu jawaban muse.ai' });
        }
      };

      const thread = getThreadEl() || document.body;
      activeObserver = new MutationObserver(() => tick());
      activeObserver.observe(thread, { childList: true, subtree: true, characterData: true });
      activeTimer = setInterval(tick, 180);
    },
  };
})();
"#;

#[derive(Default)]
struct OpenAiSseState {
    last_text: String,
    last_thought: String,
    conversation_id: Option<String>,
    message_id: Option<String>,
    active_role: Option<String>,
    active_hidden: bool,
    current_channel: String,
    current_path: String,
    usage_limit: bool,
    stream_error: Option<String>,
}

impl OpenAiSseState {
    fn new() -> Self {
        Self {
            active_hidden: true,
            current_channel: "final".to_owned(),
            ..Default::default()
        }
    }

    fn consume_msg(&mut self, msg: &Value, out: &mut Vec<StreamEvent>) {
        let role = msg.pointer("/author/role").and_then(Value::as_str);
        let hidden = msg
            .pointer("/metadata/is_visually_hidden_from_conversation")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let ctype = msg
            .pointer("/content/content_type")
            .and_then(Value::as_str)
            .unwrap_or("");
        self.active_role = role.map(str::to_owned);
        self.active_hidden = hidden || ctype == "model_editable_context";
        if let Some(ch) = msg.get("channel").and_then(Value::as_str) {
            self.current_channel = ch.to_owned();
        }
        if role != Some("assistant") || self.active_hidden {
            return;
        }
        if let Some(id) = msg.get("id").and_then(Value::as_str) {
            self.message_id = Some(id.to_owned());
        }
        if let Some(first) = msg
            .pointer("/content/parts/0")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            if self.current_channel == "thoughts" || ctype == "thoughts" {
                let delta = first
                    .strip_prefix(&self.last_thought)
                    .unwrap_or(first)
                    .to_owned();
                self.last_thought = first.to_owned();
                if !delta.is_empty() {
                    out.push(StreamEvent::Thought(delta));
                }
            } else {
                let delta = first
                    .strip_prefix(&self.last_text)
                    .unwrap_or(first)
                    .to_owned();
                self.last_text = first.to_owned();
                if !delta.is_empty() {
                    out.push(StreamEvent::Delta(delta));
                }
            }
        }
    }

    fn feed_line(&mut self, raw: &str) -> Vec<StreamEvent> {
        let line = raw.trim();
        let Some(rest) = line.strip_prefix("data:") else {
            return Vec::new();
        };
        let payload = rest.trim();
        if payload.is_empty() || payload == "[DONE]" {
            return Vec::new();
        }
        let Ok(obj) = serde_json::from_str::<Value>(payload) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(cid) = obj.get("conversation_id").and_then(Value::as_str) {
            self.conversation_id = Some(cid.to_owned());
        }
        if let Some(cid) = obj.pointer("/v/conversation_id").and_then(Value::as_str) {
            self.conversation_id = Some(cid.to_owned());
        }
        if let Some(err) = obj.get("error").filter(|v| !v.is_null()) {
            let code = obj.get("error_code").and_then(Value::as_str).unwrap_or("");
            if code == "usage_limit" {
                self.usage_limit = true;
            }
            self.stream_error = Some(
                err.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| err.to_string()),
            );
            return out;
        }
        if let Some(msg) = obj.pointer("/v/message").or_else(|| obj.get("message"))
            && msg.is_object()
        {
            self.consume_msg(msg, &mut out);
            return out;
        }

        let mut ops: Vec<&Value> = Vec::new();
        if let Some(arr) = obj.get("v").and_then(Value::as_array) {
            for item in arr {
                if item.get("o").and_then(Value::as_str).is_some() {
                    ops.push(item);
                }
            }
        } else if obj.get("o").and_then(Value::as_str).is_some() && obj.get("v").is_some() {
            ops.push(&obj);
        } else if let Some(s) = obj.get("v").and_then(Value::as_str)
            && obj.get("o").is_none()
            && obj.get("p").is_none()
        {
            if self.active_role.as_deref() == Some("assistant") && !self.active_hidden {
                if self.current_path.contains("/thoughts") || self.current_channel == "thoughts" {
                    self.last_thought.push_str(s);
                    out.push(StreamEvent::Thought(s.to_owned()));
                } else {
                    self.last_text.push_str(s);
                    out.push(StreamEvent::Delta(s.to_owned()));
                }
            }
            return out;
        }

        for op in ops {
            let p = op.get("p").and_then(Value::as_str).unwrap_or("");
            if !p.is_empty() {
                self.current_path = p.to_owned();
            }
            if p.contains("/message/channel")
                && let Some(ch) = op.get("v").and_then(Value::as_str)
            {
                self.current_channel = ch.to_owned();
            }
            if p.contains("/message/id")
                && let Some(id) = op.get("v").and_then(Value::as_str)
            {
                self.message_id = Some(id.to_owned());
            }
            let kind = op.get("o").and_then(Value::as_str).unwrap_or("");
            if kind == "add"
                && p.is_empty()
                && let Some(msg) = op.pointer("/v/message")
            {
                self.consume_msg(msg, &mut out);
            } else if kind == "append"
                && let Some(s) = op.get("v").and_then(Value::as_str)
                && self.active_role.as_deref() == Some("assistant")
                && !self.active_hidden
            {
                if p.contains("/message/content/thoughts") || self.current_channel == "thoughts" {
                    self.last_thought.push_str(s);
                    out.push(StreamEvent::Thought(s.to_owned()));
                } else if p.contains("/message/content/parts") || p.is_empty() {
                    self.last_text.push_str(s);
                    out.push(StreamEvent::Delta(s.to_owned()));
                }
            }
        }
        out
    }
}

enum ProviderPageCmd {
    EvalJson {
        expression: String,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    DispatchJob {
        job_id: String,
        expression: String,
        tx: mpsc::Sender<Value>,
    },
    CancelJob {
        job_id: String,
    },
    AbortJob {
        expression: String,
    },
    CdpCall {
        method: String,
        params: Value,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Shutdown,
}

struct WarmProviderSession {
    child: Child,
    cmd_tx: mpsc::Sender<ProviderPageCmd>,
    alive: Arc<AtomicBool>,
    #[cfg(windows)]
    _win_job: Option<win32job::Job>,
}

impl WarmProviderSession {
    fn is_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
            && self.alive.load(Ordering::Relaxed)
            && !self.cmd_tx.is_closed()
    }

    async fn kill(&mut self) {
        let _ = self.cmd_tx.try_send(ProviderPageCmd::Shutdown);
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

pub struct WebProviderEngine {
    profiles_root: PathBuf,
    sessions: Arc<AsyncMutex<HashMap<String, WarmProviderSession>>>,
    muse_queue: Arc<AsyncMutex<()>>,
    claude_quotas: Arc<AsyncMutex<HashMap<String, RealtimeUsageQuota>>>,
    muse_approved_bridge_host: Arc<std::sync::RwLock<Option<String>>>,
}

impl WebProviderEngine {
    pub fn new(profiles_root: PathBuf) -> Self {
        Self {
            profiles_root,
            sessions: Arc::new(AsyncMutex::new(HashMap::new())),
            muse_queue: Arc::new(AsyncMutex::new(())),
            claude_quotas: Arc::new(AsyncMutex::new(HashMap::new())),
            muse_approved_bridge_host: Arc::new(std::sync::RwLock::new(None)),
        }
    }

    pub fn set_muse_approved_bridge_host(&self, host: Option<String>) {
        let clean = host
            .map(|h| h.trim().to_ascii_lowercase())
            .filter(|h| !h.is_empty());
        if let Ok(mut g) = self.muse_approved_bridge_host.write() {
            *g = clean;
        }
    }

    pub fn muse_approved_bridge_host(&self) -> Option<String> {
        self.muse_approved_bridge_host
            .read()
            .ok()
            .and_then(|g| g.clone())
    }

    /// Ensures the Muse warm tab has a live Noise WebSocket (`wss://hatch.metaaivm.com/v1/noise`)
    /// and a mounted composer. If the WS dropped (e.g. HTTP 502 / VM sleep) or `force_reload` is
    /// set, navigates back to `https://muse.ai/` and waits up to 18s for WS handshake `101`.
    async fn ensure_muse_ws_ready(
        cmd_tx: &mpsc::Sender<ProviderPageCmd>,
        force_reload: bool,
    ) -> Result<(), String> {
        let check_health = async || -> Result<Value, String> {
            let (tx, rx) = oneshot::channel();
            cmd_tx
                .send(ProviderPageCmd::EvalJson {
                    expression: "window.__omniMuseWire ? window.__omniMuseWire.wsHealth() : { connected: false, hasComposer: false }".to_owned(),
                    reply: tx,
                })
                .await
                .map_err(|_| "Muse warm tab terputus".to_owned())?;
            tokio::time::timeout(Duration::from_secs(10), rx)
                .await
                .map_err(|_| "Timeout cek WS health Muse".to_owned())?
                .map_err(|_| "Channel WS health Muse tertutup".to_owned())?
        };

        if !force_reload
            && let Ok(h) = check_health().await
            && h.get("connected").and_then(Value::as_bool) == Some(true)
            && h.get("hasComposer").and_then(Value::as_bool) == Some(true)
        {
            return Ok(());
        }

        // Reload https://muse.ai/ to re-establish a clean Noise WebSocket (retries once if VM was waking from 502)
        for nav_attempt in 0..2 {
            let (nav_tx, nav_rx) = oneshot::channel();
            let _ = cmd_tx
                .send(ProviderPageCmd::CdpCall {
                    method: "Page.navigate".to_owned(),
                    params: json!({ "url": "https://muse.ai/" }),
                    reply: nav_tx,
                })
                .await;
            let _ = tokio::time::timeout(Duration::from_secs(10), nav_rx).await;

            for _ in 0..22 {
                tokio::time::sleep(Duration::from_millis(650)).await;
                if let Ok(h) = check_health().await {
                    let conn = h.get("connected").and_then(Value::as_bool) == Some(true);
                    let comp = h.get("hasComposer").and_then(Value::as_bool) == Some(true);
                    if conn && comp {
                        return Ok(());
                    }
                }
            }
            if nav_attempt == 0 {
                tokio::time::sleep(Duration::from_millis(1200)).await;
            }
        }

        // Final check: allow if composer is mounted and UI isn't explicitly disconnected
        if let Ok(h) = check_health().await
            && h.get("hasComposer").and_then(Value::as_bool) == Some(true)
        {
            let st = h
                .get("statusText")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            if !st.contains("disconnected") && !st.contains("offline") {
                return Ok(());
            }
        }
        Err("Muse VM/WebSocket tidak merespons setelah reload otomatis (HTTP 502 / VM tidur)".to_owned())
    }

    fn profile_dir(&self, profile_id: &str) -> Result<PathBuf, String> {
        let safe = sanitize_profile_id(profile_id)?;
        Ok(self.profiles_root.join(safe))
    }

    pub async fn stop_profile(&self, profile_id: &str) {
        let mut g = self.sessions.lock().await;
        if let Some(mut s) = g.remove(profile_id) {
            s.kill().await;
        }
    }

    /// Launches a visible Chrome/Edge window for interactive login to OpenAI (`chatgpt.com`),
    /// Claude (`claude.ai`), or Muse (`muse.ai`), then headless-syncs account metadata.
    ///
    /// For Muse (`muse.ai`), attaches a loopback CDP port so OmniSwarm automatically detects
    /// when the user lands on the authenticated Muse workspace and closes the login window
    /// immediately without waiting for manual close (manual close still works at any time).
    pub async fn interactive_login_and_sync(
        &self,
        profile_id: &str,
        provider: WebProviderKind,
        timeout: Duration,
    ) -> Result<WebProviderSyncResult, String> {
        let profile_dir = self.profile_dir(profile_id)?;
        std::fs::create_dir_all(&profile_dir)
            .map_err(|e| format!("failed to create profile dir: {e}"))?;

        self.stop_profile(profile_id).await;
        release_stale_profile_processes(&profile_dir).await;
        let _ = wait_for_profile_unlock(&profile_dir, Duration::from_secs(3)).await;

        let bin = find_chromium_binary()
            .ok_or_else(|| "Chrome/Edge/Brave tidak ditemukan di sistem".to_owned())?;
        let clean_profile = clean_path_for_chromium(&profile_dir);
        let port_file = profile_dir.join("DevToolsActivePort");
        let _ = std::fs::remove_file(&port_file);

        let auto_detect_muse = provider == WebProviderKind::Muse;
        let mut cmd = Command::new(&bin);
        cmd.arg(format!("--user-data-dir={clean_profile}"))
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg("--disable-background-mode")
            .arg("--new-window");
        if auto_detect_muse {
            cmd.arg("--remote-debugging-port=0")
                .arg("--remote-debugging-address=127.0.0.1")
                .arg("--disable-blink-features=AutomationControlled");
        }
        cmd.arg(provider.login_url())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("gagal meluncurkan {}: {e}", bin.display()))?;

        let deadline = Instant::now() + timeout;
        let launched_at = Instant::now();
        let mut last_probe_at = Instant::now();
        let mut consecutive_authed: u8 = 0;
        let mut cached_cdp: Option<(u16, String)> = None;

        loop {
            if let Ok(Some(_)) = child.try_wait() {
                // On Windows, Chrome/Edge may delegate to a child process and exit the launcher
                // immediately. Keep waiting while the profile lock is still held.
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

            if auto_detect_muse
                && launched_at.elapsed() >= Duration::from_secs(2)
                && last_probe_at.elapsed() >= Duration::from_millis(1000)
            {
                last_probe_at = Instant::now();
                if cached_cdp.is_none()
                    && let Ok(raw) = std::fs::read_to_string(&port_file)
                    && let Ok(parsed) = parse_devtools_active_port(&raw)
                {
                    cached_cdp = Some(parsed);
                }
                if let Some((port, ref browser_ws_path)) = cached_cdp {
                    if probe_muse_login_authenticated(port).await {
                        consecutive_authed = consecutive_authed.saturating_add(1);
                        if consecutive_authed >= 2 {
                            // Give Chromium a moment to flush cookies & IndexedDB before closing.
                            tokio::time::sleep(Duration::from_millis(1200)).await;
                            close_cdp_browser(port, browser_ws_path).await;
                            let _ = tokio::time::timeout(Duration::from_secs(4), child.wait()).await;
                            let _ = child.kill().await;
                            let _ = child.wait().await;
                            break;
                        }
                    } else {
                        consecutive_authed = 0;
                    }
                }
            }

            if Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = child.wait().await;
                release_stale_profile_processes(&profile_dir).await;
                return Err("waktu tunggu login browser habis".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        tokio::time::sleep(Duration::from_millis(800)).await;
        if !wait_for_profile_unlock(&profile_dir, Duration::from_secs(5)).await {
            release_stale_profile_processes(&profile_dir).await;
            let _ = wait_for_profile_unlock(&profile_dir, Duration::from_secs(3)).await;
        }
        self.sync_profile(profile_id, provider).await
    }

    pub async fn sync_profile(
        &self,
        profile_id: &str,
        provider: WebProviderKind,
    ) -> Result<WebProviderSyncResult, String> {
        let cmd_tx = self.ensure_warm(profile_id, provider).await?;
        let expr = match provider {
            WebProviderKind::OpenAi => {
                format!("(async () => {{ if (!window.__omniOpenAiWire) {{ {OPENAI_DIRECT_WIRE_JS} }} return await window.__omniOpenAiWire.sync(); }})()")
            }
            WebProviderKind::Muse => {
                format!("(async () => {{ if (!window.__omniMuseWire) {{ {MUSE_WARM_JS} }} return await window.__omniMuseWire.sync(18000); }})()")
            }
            WebProviderKind::Claude => {
                format!("(async () => {{ if (!window.__omniClaudeWire) {{ {CLAUDE_DIRECT_WIRE_JS} }} return await window.__omniClaudeWire.sync(); }})()")
            }
            WebProviderKind::Gemini => return Err("use NativeBrowserEngine for gemini".to_owned()),
        };
        let (tx, rx) = oneshot::channel();
        cmd_tx
            .send(ProviderPageCmd::EvalJson {
                expression: expr,
                reply: tx,
            })
            .await
            .map_err(|_| "provider page channel closed".to_owned())?;
        let val = tokio::time::timeout(Duration::from_secs(30), rx)
            .await
            .map_err(|_| "sync timeout".to_owned())?
            .map_err(|_| "sync reply dropped".to_owned())??;

        match provider {
            WebProviderKind::OpenAi => {
                let auth = val.get("authenticated").and_then(Value::as_bool).unwrap_or(false);
                let tier = val
                    .get("planType")
                    .and_then(Value::as_str)
                    .unwrap_or("free")
                    .to_owned();
                let is_free = tier.eq_ignore_ascii_case("free");
                let email = val.get("email").and_then(Value::as_str).map(str::to_owned);
                let mut models = Vec::new();
                let mut locked_models = Vec::new();
                if let Some(arr) = val.get("models").and_then(Value::as_array) {
                    for m in arr {
                        let slug = m.get("slug").and_then(Value::as_str).unwrap_or("").trim();
                        if slug.is_empty()
                            || slug.starts_with("chatgpt_alpha_")
                            || slug.eq_ignore_ascii_case("auto")
                            || slug.eq_ignore_ascii_case("research")
                            || slug.ends_with("-mini-mini")
                        {
                            continue;
                        }
                        let title = m.get("title").and_then(Value::as_str).unwrap_or(slug);
                        let is_reasoning = m.get("reasoning_type").and_then(Value::as_str) == Some("reasoning")
                            || slug.contains("-t-");
                        let is_work_mode = m.get("is_work_mode_model").and_then(Value::as_bool).unwrap_or(false)
                            || slug.ends_with("-wm");
                        let is_locked = is_free && is_work_mode;
                        let entry = AccountModel {
                            id: slug.to_owned(),
                            display_name: format!("ChatGPT {title} ({slug})"),
                            description: format!("OpenAI ChatGPT Web2API ({slug})"),
                            mode_label: if is_reasoning { "Thinking".to_owned() } else { "Instant".to_owned() },
                            mode_id: 0,
                            mode_category: "OPENAI".to_owned(),
                            default_think: if is_reasoning { 2 } else { 0 },
                            bard_mode_id: None,
                            mode_variant_id: None,
                            supports_thinking_level: is_reasoning,
                            thinking_options: Vec::new(),
                            locked: is_locked,
                            upsell: is_locked,
                            primary_web: true,
                        };
                        if is_locked {
                            locked_models.push(entry);
                        } else {
                            models.push(entry);
                        }
                    }
                }
                if models.is_empty() {
                    models.push(AccountModel {
                        id: "gpt-6-mini".to_owned(),
                        display_name: "ChatGPT GPT-6 Mini".to_owned(),
                        description: "OpenAI ChatGPT Web2API".to_owned(),
                        mode_label: "Instant".to_owned(),
                        mode_id: 0,
                        mode_category: "OPENAI".to_owned(),
                        default_think: 0,
                        bard_mode_id: None,
                        mode_variant_id: None,
                        supports_thinking_level: false,
                        thinking_options: Vec::new(),
                        locked: false,
                        upsell: false,
                        primary_web: true,
                    });
                }
                let synced_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let quota = parse_openai_wham_quota(val.get("usage"), &tier, synced_at);
                let catalog = AccountCatalog {
                    authenticated: auth,
                    tier: tier.clone(),
                    source: "openai_native_cdp".to_owned(),
                    available_models: models,
                    locked_models,
                    query_signature: String::new(),
                    gemini_bl: None,
                    schema_warnings: Vec::new(),
                    synced_at,
                };
                Ok(WebProviderSyncResult {
                    profile_id: profile_id.to_owned(),
                    provider,
                    authenticated: auth,
                    tier,
                    label_hint: email,
                    catalog,
                    quota: Some(quota),
                })
            }
            WebProviderKind::Muse => {
                let auth = val.get("authenticated").and_then(Value::as_bool).unwrap_or(false);
                let synced_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let quota = RealtimeUsageQuota {
                    subscription_tier: Some("MUSE".to_owned()),
                    five_hourly_pct: Some(0),
                    five_hourly_remaining: Some(if auth {
                        "Active (Muse.ai Session)".to_owned()
                    } else {
                        "Not signed in".to_owned()
                    }),
                    five_hourly_resets_at: None,
                    weekly_pct: None,
                    weekly_remaining: None,
                    weekly_resets_at: None,
                    synced_at,
                    error: if auth {
                        None
                    } else {
                        Some("Muse.ai session not authenticated".to_owned())
                    },
                };
                let catalog = AccountCatalog {
                    authenticated: auth,
                    tier: "muse".to_owned(),
                    source: "muse_native_cdp".to_owned(),
                    available_models: vec![AccountModel {
                        id: "muse-1.3-spark".to_owned(),
                        display_name: "Muse 1.3 Spark (Meta Hatch)".to_owned(),
                        description: "Meta Muse.ai Native CDP Web2API".to_owned(),
                        mode_label: "Muse".to_owned(),
                        mode_id: 0,
                        mode_category: "MUSE".to_owned(),
                        default_think: 0,
                        bard_mode_id: None,
                        mode_variant_id: None,
                        supports_thinking_level: false,
                        thinking_options: Vec::new(),
                        locked: false,
                        upsell: false,
                        primary_web: true,
                    }],
                    locked_models: Vec::new(),
                    query_signature: String::new(),
                    gemini_bl: None,
                    schema_warnings: Vec::new(),
                    synced_at,
                };
                Ok(WebProviderSyncResult {
                    profile_id: profile_id.to_owned(),
                    provider,
                    authenticated: auth,
                    tier: "muse".to_owned(),
                    label_hint: Some("Muse.ai (Atlas)".to_owned()),
                    catalog,
                    quota: Some(quota),
                })
            }
            WebProviderKind::Claude => {
                let auth = val.get("authenticated").and_then(Value::as_bool).unwrap_or(false);
                let tier = val
                    .get("tier")
                    .and_then(Value::as_str)
                    .unwrap_or("free")
                    .to_owned();
                let is_free = tier.eq_ignore_ascii_case("free");
                let org_name = val
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let synced_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let mut quota = parse_claude_quota(val.get("usage"), &tier, auth, synced_at);
                if quota.five_hourly_resets_at.is_none()
                    && let Some(cached) = self.claude_quotas.lock().await.get(profile_id).cloned()
                {
                    quota = cached;
                }

                let model_defs: &[(&str, &str, &str, bool, bool)] = &[
                    // (id, display_name, mode_label, supports_effort, requires_paid)
                    ("claude-sonnet-5-6", "Claude Sonnet 5.6", "Adaptive", true, false),
                    ("claude-haiku-5-5", "Claude Haiku 5.5", "Fast", false, false),
                    ("claude-sonnet-5-5", "Claude Sonnet 5.5", "Balanced", true, false),
                    ("claude-sonnet-5", "Claude Sonnet 5", "Balanced", true, false),
                    ("claude-opus-5-6", "Claude Opus 5.6", "Pro", true, true),
                    ("claude-opus-5-5", "Claude Opus 5.5", "Pro", true, true),
                    ("claude-opus-5", "Claude Opus 5", "Pro", true, true),
                    ("claude-opus-4-8", "Claude Opus 4.8", "Pro", true, true),
                    ("claude-opus-4-7", "Claude Opus 4.7", "Pro", true, true),
                    ("claude-opus-4-6", "Claude Opus 4.6", "Pro", true, true),
                    ("claude-opus-3", "Claude Opus 3", "Pro", false, true),
                    ("claude-fable-5-2", "Claude Fable 5.2", "Max/Ultra", true, true),
                    ("claude-fable-5-1", "Claude Fable 5.1", "Max/Ultra", true, true),
                    ("claude-fable-5", "Claude Fable 5", "Max/Ultra", true, true),
                ];

                let mut available_models = Vec::new();
                let mut locked_models = Vec::new();
                for &(id, display_name, mode_label, supports_effort, requires_paid) in model_defs {
                    let locked = is_free && requires_paid;
                    let entry = AccountModel {
                        id: id.to_owned(),
                        display_name: display_name.to_owned(),
                        description: format!("Anthropic Claude Web2API ({id})"),
                        mode_label: mode_label.to_owned(),
                        mode_id: 0,
                        mode_category: "CLAUDE".to_owned(),
                        default_think: if supports_effort { 2 } else { 0 },
                        bard_mode_id: None,
                        mode_variant_id: None,
                        supports_thinking_level: supports_effort,
                        thinking_options: Vec::new(),
                        locked,
                        upsell: locked,
                        primary_web: true,
                    };
                    if locked {
                        locked_models.push(entry);
                    } else {
                        available_models.push(entry);
                    }
                }

                let catalog = AccountCatalog {
                    authenticated: auth,
                    tier: tier.clone(),
                    source: "claude_native_cdp".to_owned(),
                    available_models,
                    locked_models,
                    query_signature: String::new(),
                    gemini_bl: None,
                    schema_warnings: Vec::new(),
                    synced_at,
                };
                Ok(WebProviderSyncResult {
                    profile_id: profile_id.to_owned(),
                    provider,
                    authenticated: auth,
                    tier,
                    label_hint: org_name,
                    catalog,
                    quota: Some(quota),
                })
            }
            WebProviderKind::Gemini => Err("unsupported".to_owned()),
        }
    }

    pub async fn stream_openai(
        &self,
        profile_id: &str,
        req: OpenAiWireRequest,
    ) -> Result<mpsc::Receiver<Result<StreamEvent, String>>, String> {
        let cmd_tx = self.ensure_warm(profile_id, WebProviderKind::OpenAi).await?;
        let (out_tx, out_rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut candidate = req.model.clone();
            let fallbacks = ["gpt-6-mini", "gpt-5-6-mini"];
            let mut tried = vec![candidate.clone()];

            loop {
                let job_id = Uuid::new_v4().to_string();
                let cfg = json!({
                    "jobId": job_id,
                    "model": candidate,
                    "prompt": req.prompt,
                    "thinkingEffort": req.thinking_effort,
                    "conversationId": req.conversation_id,
                    "parentMessageId": req.parent_message_id,
                    "temporaryChat": req.temporary_chat,
                });
                let expr = format!("window.__omniOpenAiWire.dispatch({cfg})");
                let (ev_tx, mut ev_rx) = mpsc::channel(128);
                if cmd_tx
                    .send(ProviderPageCmd::DispatchJob {
                        job_id: job_id.clone(),
                        expression: expr,
                        tx: ev_tx,
                    })
                    .await
                    .is_err()
                {
                    let _ = out_tx.send(Err("OpenAI warm tab terputus".to_owned())).await;
                    return;
                }

                let mut parser = OpenAiSseState::new();
                let mut emitted_any = false;
                let mut finished_ok = false;

                while let Some(ev) = ev_rx.recv().await {
                    let t = ev.get("t").and_then(Value::as_str).unwrap_or("");
                    match t {
                        "line" => {
                            if let Some(line) = ev.get("data").and_then(Value::as_str) {
                                for item in parser.feed_line(line) {
                                    emitted_any = true;
                                    if out_tx.send(Ok(item)).await.is_err() {
                                        let _ = cmd_tx.try_send(ProviderPageCmd::AbortJob {
                                            expression: format!("window.__omniOpenAiWire.abortJob({:?})", job_id),
                                        });
                                        return;
                                    }
                                }
                            }
                        }
                        "done" => {
                            finished_ok = true;
                            break;
                        }
                        "err" => {
                            let status = ev.get("status").and_then(Value::as_u64).unwrap_or(502);
                            let msg = ev.get("message").and_then(Value::as_str).unwrap_or("OpenAI error");
                            let _ = out_tx.send(Err(format!("OpenAI HTTP {status}: {msg}"))).await;
                            return;
                        }
                        _ => {}
                    }
                }

                if parser.usage_limit && !emitted_any {
                    if let Some(next) = fallbacks.iter().find(|m| !tried.iter().any(|x| x == **m)) {
                        candidate = (*next).to_owned();
                        tried.push(candidate.clone());
                        continue;
                    }
                    let _ = out_tx
                        .send(Err(parser.stream_error.unwrap_or_else(|| "OpenAI usage_limit".to_owned())))
                        .await;
                    return;
                }

                if finished_ok {
                    if let Some(cid) = parser.conversation_id {
                        let _ = out_tx
                            .send(Ok(StreamEvent::Cursor(ConversationCursor {
                                conversation_id: cid,
                                response_id: parser.message_id.unwrap_or_default(),
                                choice_id: String::new(),
                            })))
                            .await;
                    }
                    let _ = out_tx.send(Ok(StreamEvent::Done)).await;
                } else if !emitted_any {
                    let _ = out_tx.send(Err("OpenAI stream terhenti sebelum selesai".to_owned())).await;
                }
                return;
            }
        });
        Ok(out_rx)
    }

    /// One-click CDP Auto-Pair for Muse (`muse.ai` / Meta Hatch) Custom MCP Connector:
    /// 1) Sends the pairing prompt into a fresh side chat
    /// 2) Waits for the connector card (`Connect`), clicks `Connect` -> `Continue`
    /// 3) Injects the Bearer token via native CDP `Input.insertText` into Secure Vault -> clicks `Add`
    /// 4) Approves ONLY egress prompts matching `allowed_host` in the Approvals panel
    pub async fn auto_pair_muse_mcp<F, H>(
        &self,
        profile_id: &str,
        pairing_prompt: &str,
        bearer_token: &str,
        allowed_host: &str,
        mut on_progress: F,
        is_handshake_seen: H,
    ) -> Result<Value, String>
    where
        F: FnMut(&str) + Send,
        H: Fn() -> bool + Send,
    {
        on_progress("1/5 Checking Muse WebSocket connection…");
        let cmd_tx = self.ensure_warm(profile_id, WebProviderKind::Muse).await?;
        Self::ensure_muse_ws_ready(&cmd_tx, false).await?;

        let eval_json = async |expression: String| -> Result<Value, String> {
            let (tx, rx) = oneshot::channel();
            cmd_tx
                .send(ProviderPageCmd::EvalJson {
                    expression,
                    reply: tx,
                })
                .await
                .map_err(|_| "Muse warm tab terputus".to_owned())?;
            tokio::time::timeout(Duration::from_secs(60), rx)
                .await
                .map_err(|_| "Timeout evaluasi CDP di tab Muse".to_owned())?
                .map_err(|_| "Channel evaluasi CDP tertutup".to_owned())?
        };

        // Step 1: Acquire muse_queue ONLY briefly while opening side chat & submitting pairing prompt,
        // then immediately release it so regular chats are never frozen during polling!
        on_progress("1/5 Sending pairing prompt in fresh Muse side chat…");
        let prompt_js = serde_json::to_string(pairing_prompt).map_err(|e| e.to_string())?;
        let step1 = {
            let _queue_guard = self.muse_queue.lock().await;
            eval_json(format!(
                r#"(async () => {{
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  if (!window.__omniMuseWire) return {{ ok: false, stage: 'bootstrap', error: 'Muse wire belum siap' }};
  await window.__omniMuseWire.openNewSideChat();
  const findComp = () => document.querySelector('textarea[placeholder="Message"]')
    || document.querySelector('textarea')
    || document.querySelector('[contenteditable="true"]');
  let c = null;
  for (let i = 0; i < 20; i++) {{
    c = findComp();
    if (c) break;
    await sleep(400);
  }}
  if (!c) return {{ ok: false, stage: 'composer', error: 'Composer muse.ai tidak ditemukan (belum login?)' }};
  const prompt = {prompt_js};
  c.click(); c.focus();
  if (c.tagName === 'TEXTAREA') {{
    const setter = Object.getOwnPropertyDescriptor(window.HTMLTextAreaElement.prototype, 'value')?.set;
    if (setter) setter.call(c, prompt); else c.value = prompt;
    c.dispatchEvent(new Event('input', {{ bubbles: true }}));
  }} else {{
    document.execCommand('selectAll', false, null);
    document.execCommand('insertText', false, prompt);
  }}
  await sleep(250);
  const sendBtn = [...document.querySelectorAll('button')]
    .find((b) => /^send|send message/i.test((b.getAttribute('aria-label') || b.innerText || '').trim()) && !b.disabled);
  if (sendBtn) sendBtn.click();
  else c.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true, cancelable: true }}));
  return {{ ok: true, stage: 'prompt_sent' }};
}})()"#
            ))
            .await?
        };
        if step1.get("ok").and_then(Value::as_bool) != Some(true) {
            return Ok(step1);
        }

        // Step 2: Poll for Connect card (no queue lock held!)
        // Also detect re-pair fast-path: if `agy-omni-bridge` already exists in Secure Vault,
        // Muse updates the URL directly and jumps straight to Approvals or MCP handshake without a new Connect card!
        on_progress("2/5 Waiting for Muse Connect card (or direct Approvals on re-pair)…");
        let mut vault_opened = false;
        let mut jumped_to_approvals = false;
        let mut card_status = Value::Null;
        let host_js = serde_json::to_string(allowed_host).map_err(|e| e.to_string())?;
        for attempt in 0..30 {
            if is_handshake_seen() {
                jumped_to_approvals = true;
                break;
            }
            if attempt > 0 && attempt % 5 == 0 {
                on_progress(&format!("2/5 Waiting for Muse Connect card ({attempt}/30)…"));
            }
            tokio::time::sleep(Duration::from_millis(1200)).await;
            let res = eval_json(format!(
                r#"(async () => {{
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const host = ({host_js} || '').toLowerCase();
  const secs = [...document.querySelectorAll('section')].filter((el) => {{
    const t = (el.innerText || '');
    return /agy[- ]omni|custom connector|connector/i.test(t) && /connect/i.test(t);
  }});
  const card = secs[secs.length - 1];
  if (!card) {{
    // Re-pair fast-path: ONLY jump to Approvals if an approval card OUTSIDE the chat thread explicitly mentions our new host
    const thread = document.querySelector('[role="region"][aria-label="Chat thread"]');
    const approvalBtns = [...document.querySelectorAll('button[aria-label="More allow options"], button')].filter((b) => {{
      if (b.disabled) return false;
      if (b.getAttribute('aria-label') === 'More allow options') return true;
      return /^(allow|allow once|approve)$/i.test((b.innerText || '').trim());
    }});
    for (const ab of approvalBtns) {{
      let box = ab;
      for (let d = 0; d < 6 && box?.parentElement && box.parentElement !== document.body; d++) {{
        if (thread && box.parentElement.contains(thread)) break;
        box = box.parentElement;
      }}
      const txt = (box?.innerText || '').toLowerCase();
      if (host && txt.includes(host)) {{
        return {{ ready: false, jumpedToApprovals: true, stage: 'already_at_approvals' }};
      }}
    }}
    return {{ ready: false, stage: 'waiting_card' }};
  }}
  if (card.querySelector('[data-slot="skeleton"]')) return {{ ready: false, stage: 'card_skeleton' }};
  const connectBtn = [...card.querySelectorAll('button, [role="button"], span')]
    .find((b) => /^connect$/i.test((b.innerText || '').trim()));
  if (!connectBtn) return {{ ready: false, stage: 'waiting_connect_btn' }};
  connectBtn.scrollIntoView({{ block: 'center' }});
  await sleep(150);
  connectBtn.click();
  await sleep(1400);
  let d = document.querySelector('[role="dialog"], [aria-modal="true"]');
  const cont = d && [...d.querySelectorAll('button')].find((b) => /^continue$/i.test((b.innerText || '').trim()));
  if (cont) {{
    cont.click();
    await sleep(1400);
  }}
  d = document.querySelector('[role="dialog"], [aria-modal="true"]');
  const inp = d?.querySelector('input[type="password"], input[type="text"], input:not([type="hidden"]):not([type="checkbox"])');
  if (inp) {{
    inp.click();
    inp.focus();
    return {{ ready: true, stage: 'vault_ready' }};
  }}
  return {{ ready: false, stage: 'vault_input_missing', dialogText: (d?.innerText || '').slice(0, 200) }};
}})()"#
            ))
            .await?;
            card_status = res.clone();
            if res.get("jumpedToApprovals").and_then(Value::as_bool) == Some(true) {
                jumped_to_approvals = true;
                eprintln!("[muse-auto-pair] re-pair fast-path: jumped directly to Approvals!");
                break;
            }
            if res.get("ready").and_then(Value::as_bool) == Some(true) {
                vault_opened = true;
                break;
            }
        }

        if !vault_opened && !jumped_to_approvals {
            // Check if Muse already updated the connector silently (no new vault needed)
            let tail_txt = eval_json("(document.querySelector('[role=\"region\"][aria-label=\"Chat thread\"]')?.innerText || '').slice(-600)".to_owned())
                .await
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default();
            eprintln!("[muse-auto-pair] step2 timeout thread_tail={tail_txt:?}");
            if !tail_txt.to_ascii_lowercase().contains(&allowed_host.to_ascii_lowercase())
                && !tail_txt.to_ascii_lowercase().contains("agy-omni-bridge")
            {
                return Ok(json!({
                    "ok": false,
                    "stage": "waiting_vault_card",
                    "error": "Kartu Connect Secure Vault Muse belum muncul dalam batas waktu. Silakan lanjutkan manual dari chat Muse.",
                    "detail": card_status,
                }));
            }
        }

        let add_res = if vault_opened {
            // Step 3: Insert Bearer token via native CDP Input.insertText so React state registers it
            on_progress("3/5 Entering Bearer token into Muse Secure Vault…");
            let (ins_tx, ins_rx) = oneshot::channel();
            cmd_tx
                .send(ProviderPageCmd::CdpCall {
                    method: "Input.insertText".to_owned(),
                    params: json!({ "text": bearer_token }),
                    reply: ins_tx,
                })
                .await
                .map_err(|_| "Muse warm tab terputus saat mengisi token".to_owned())?;
            let _ = tokio::time::timeout(Duration::from_secs(10), ins_rx)
                .await
                .map_err(|_| "Timeout Input.insertText".to_owned())?;
            tokio::time::sleep(Duration::from_millis(450)).await;

            // Step 4: Click `Add` button in Secure Vault modal
            on_progress("3/5 Submitting Secure Vault (Add)…");
            eval_json(
                r#"(async () => {
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const d = document.querySelector('[role="dialog"], [aria-modal="true"]');
  if (!d) return { ok: false, stage: 'vault_dialog_closed' };
  const btn = [...d.querySelectorAll('button')]
    .find((b) => /^(add|save|submit|connect|simpan)$/i.test((b.innerText || '').trim()) && !b.disabled);
  if (!btn) return { ok: false, stage: 'vault_add_btn_missing' };
  btn.click();
  for (let i = 0; i < 12; i++) {
    await sleep(700);
    if (!document.querySelector('[role="dialog"], [aria-modal="true"]')) {
      return { ok: true, stage: 'vault_saved' };
    }
  }
  return { ok: true, stage: 'vault_submitted_still_open' };
})()"#
                    .to_owned(),
            )
            .await?
        } else {
            on_progress("3/5 Existing Secure Vault reused — proceeding to host approval…");
            json!({ "ok": true, "stage": "vault_reused" })
        };
        eprintln!("[muse-auto-pair] step4 add_res={add_res}");

        // Helper: send a real browser-trusted CDP mouse click (isTrusted = true) at (x, y).
        // Meta Hatch's Radix UI Approvals dropdown & Always Allow button ignore synthetic JS events.
        let cdp_click = async |x: f64, y: f64| {
            for (ev_type, click_count) in [
                ("mouseMoved", 0),
                ("mousePressed", 1),
                ("mouseReleased", 1),
            ] {
                let (tx, rx) = oneshot::channel();
                let params = if ev_type == "mouseMoved" {
                    json!({ "type": ev_type, "x": x, "y": y })
                } else {
                    json!({ "type": ev_type, "x": x, "y": y, "button": "left", "clickCount": click_count })
                };
                let _ = cmd_tx
                    .send(ProviderPageCmd::CdpCall {
                        method: "Input.dispatchMouseEvent".to_owned(),
                        params,
                        reply: tx,
                    })
                    .await;
                let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
        };

        // Step 5: Poll Approvals / Review banner and approve ONLY entries mentioning allowed_host
        // using real CDP trusted mouse clicks (`isTrusted: true`).
        on_progress(&format!("4/5 Waiting to approve host {allowed_host} in Approvals…"));
        let mut approved_count = 0u32;
        for _ in 0..16 {
            if is_handshake_seen() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1200)).await;
            if is_handshake_seen() {
                break;
            }
            let locate_res = eval_json(format!(
                r#"(async () => {{
  const host = ({host_js} || '').toLowerCase();
  const thread = document.querySelector('[role="region"][aria-label="Chat thread"]');
  const rectOf = (el) => {{
    if (!el) return null;
    el.scrollIntoView({{ block: 'center' }});
    const r = el.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) return null;
    return {{ x: r.left + r.width / 2, y: r.top + r.height / 2, label: (el.innerText || el.getAttribute('aria-label') || '').trim() }};
  }};
  const containerMatchesHost = (el) => {{
    if (!host) return true;
    let box = el;
    for (let d = 0; d < 7 && box?.parentElement && box.parentElement !== document.body; d++) {{
      if (thread && box.parentElement.contains(thread)) break;
      box = box.parentElement;
      const t = (box.innerText || '').toLowerCase();
      if (t.includes('allow muse to share') || t.includes('always allow')) {{
        return t.includes(host);
      }}
    }}
    return (box?.innerText || '').toLowerCase().includes(host);
  }};
  const bodyTxt = (document.body?.innerText || '').toLowerCase();
  const alwaysBtns = [...document.querySelectorAll('button')]
    .filter((b) => /^always allow/i.test((b.innerText || '').trim()) && !b.disabled);
  const matchingAlways = alwaysBtns.find((b) => containerMatchesHost(b));
  if (matchingAlways) {{
    return {{ action: 'always', pt: rectOf(matchingAlways) }};
  }}
  const moreBtns = [...document.querySelectorAll('button[aria-label="More allow options"]')].filter((b) => !b.disabled);
  const matchingMore = moreBtns.find((b) => containerMatchesHost(b));
  if (matchingMore) {{
    return {{ action: 'more', pt: rectOf(matchingMore) }};
  }}
  const revBtn = [...document.querySelectorAll('button, [role="button"]')]
    .find((b) => /^review$/i.test((b.innerText || '').trim()) && !b.disabled);
  if (revBtn && (bodyTxt.includes('needs your approval') || bodyTxt.includes('needs review') || bodyTxt.includes('needs approval'))) {{
    return {{ action: 'review', pt: rectOf(revBtn) }};
  }}
  const allowBtns = [...document.querySelectorAll('button')]
    .filter((b) => /^(allow|allow once|approve)$/i.test((b.innerText || '').trim()) && !b.disabled);
  const matchingAllow = allowBtns.find((b) => containerMatchesHost(b));
  if (matchingAllow) {{
    return {{ action: 'allow', pt: rectOf(matchingAllow) }};
  }}
  return {{ action: 'waiting' }};
}})()"#
            ))
            .await?;

            let act = locate_res.get("action").and_then(Value::as_str).unwrap_or("none");
            let pt = locate_res.get("pt");
            let coords = pt.and_then(|p| Some((p.get("x")?.as_f64()?, p.get("y")?.as_f64()?)));
            match (act, coords) {
                ("always", Some((x, y))) => {
                    cdp_click(x, y).await;
                    approved_count += 1;
                    let lbl = pt.and_then(|p| p.get("label")).and_then(Value::as_str).unwrap_or("Always allow this site");
                    eprintln!("[muse-auto-pair] trusted CDP click DIRECT ALWAYS #{approved_count} ({lbl}) at ({x:.0},{y:.0})");
                    on_progress(&format!("4/5 Approved {allowed_host} ({lbl} #{approved_count})…"));
                    tokio::time::sleep(Duration::from_millis(1400)).await;
                    break;
                }
                ("review", Some((x, y))) => {
                    cdp_click(x, y).await;
                    tokio::time::sleep(Duration::from_millis(850)).await;
                }
                ("more", Some((x, y))) => {
                    cdp_click(x, y).await;
                    tokio::time::sleep(Duration::from_millis(550)).await;
                    let menu_res = eval_json(
                        r#"(() => {
  const rectOf = (el) => {
    if (!el) return null;
    const r = el.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) return null;
    return { x: r.left + r.width / 2, y: r.top + r.height / 2, label: (el.innerText || '').trim() };
  };
  const items = [...document.querySelectorAll('[data-radix-popper-content-wrapper] [role="menuitem"], [role="menuitem"], [data-radix-popper-content-wrapper] *, [role="option"]')];
  const alwaysEl = items.find((el) => /always allow/i.test((el.innerText || '').trim()));
  if (alwaysEl) {
    const target = alwaysEl.closest('[role="menuitem"]') || alwaysEl;
    return { found: true, pt: rectOf(target) };
  }
  const allowBtn = [...document.querySelectorAll('button')]
    .find((b) => /^(allow|allow once|approve)$/i.test((b.innerText || '').trim()) && !b.disabled);
  return { found: false, fallback: rectOf(allowBtn) };
})()"#
                            .to_owned(),
                    )
                    .await?;
                    if let Some((ax, ay)) = menu_res
                        .get("pt")
                        .and_then(|p| Some((p.get("x")?.as_f64()?, p.get("y")?.as_f64()?)))
                    {
                        cdp_click(ax, ay).await;
                        approved_count += 1;
                        let lbl = menu_res.pointer("/pt/label").and_then(Value::as_str).unwrap_or("Always allow");
                        eprintln!("[muse-auto-pair] trusted CDP click #{approved_count} ({lbl}) at ({ax:.0},{ay:.0})");
                        on_progress(&format!("4/5 Approved {allowed_host} ({lbl} #{approved_count})…"));
                        tokio::time::sleep(Duration::from_millis(1200)).await;
                        // Verify approval banner cleared; break once no more `More allow options` remain
                        let still = eval_json("Boolean(document.querySelector('button[aria-label=\"More allow options\"]'))".to_owned())
                            .await
                            .ok()
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        if !still || approved_count >= 3 {
                            break;
                        }
                    } else if let Some((fx, fy)) = menu_res
                        .get("fallback")
                        .and_then(|p| Some((p.get("x")?.as_f64()?, p.get("y")?.as_f64()?)))
                    {
                        cdp_click(fx, fy).await;
                        approved_count += 1;
                        eprintln!("[muse-auto-pair] trusted CDP click fallback Allow #{approved_count} at ({fx:.0},{fy:.0})");
                        on_progress(&format!("4/5 Approved {allowed_host} (Allow #{approved_count})…"));
                        tokio::time::sleep(Duration::from_millis(1000)).await;
                    }
                }
                ("allow", Some((x, y))) => {
                    cdp_click(x, y).await;
                    approved_count += 1;
                    eprintln!("[muse-auto-pair] trusted CDP click Allow #{approved_count} at ({x:.0},{y:.0})");
                    on_progress(&format!("4/5 Approved {allowed_host} (Allow #{approved_count})…"));
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                    if approved_count >= 4 {
                        break;
                    }
                }
                _ => {}
            }
        }

        // Step 5: Verify handshake — click retry quick-reply if rendered, or send short follow-up
        // asking Muse to run list-tools, while continuing to approve any late egress prompt via trusted CDP click.
        on_progress("5/5 Verifying Muse MCP handshake…");
        let mut retried_list_tools = false;
        let mut sent_followup = false;
        for step_i in 0..16 {
            if is_handshake_seen() {
                on_progress("5/5 Muse MCP handshake verified!");
                break;
            }
            tokio::time::sleep(Duration::from_millis(1400)).await;
            if is_handshake_seen() {
                on_progress("5/5 Muse MCP handshake verified!");
                break;
            }
            let scan_res = eval_json(format!(
                r#"(async () => {{
  const host = ({host_js} || '').toLowerCase();
  const thread = document.querySelector('[role="region"][aria-label="Chat thread"]');
  const rectOf = (el) => {{
    if (!el) return null;
    el.scrollIntoView({{ block: 'center' }});
    const r = el.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) return null;
    return {{ x: r.left + r.width / 2, y: r.top + r.height / 2, label: (el.innerText || el.getAttribute('aria-label') || '').trim() }};
  }};
  const containerMatchesHost = (el) => {{
    if (!host) return true;
    let box = el;
    for (let d = 0; d < 7 && box?.parentElement && box.parentElement !== document.body; d++) {{
      if (thread && box.parentElement.contains(thread)) break;
      box = box.parentElement;
    }}
    return (box?.innerText || '').toLowerCase().includes(host);
  }};
  const alwaysBtn = [...document.querySelectorAll('button')]
    .find((b) => /^always allow/i.test((b.innerText || '').trim()) && !b.disabled && containerMatchesHost(b));
  if (alwaysBtn) return {{ action: 'always', pt: rectOf(alwaysBtn) }};
  const moreBtn = [...document.querySelectorAll('button[aria-label="More allow options"]')]
    .find((b) => !b.disabled && containerMatchesHost(b));
  if (moreBtn) return {{ action: 'more', pt: rectOf(moreBtn) }};
  const bodyTxt = (document.body?.innerText || '').toLowerCase();
  const revBtn = [...document.querySelectorAll('button, [role="button"]')]
    .find((b) => /^review$/i.test((b.innerText || '').trim()) && !b.disabled);
  if (revBtn && (bodyTxt.includes('needs your approval') || bodyTxt.includes('needs review') || bodyTxt.includes('needs approval'))) {{
    return {{ action: 'review', pt: rectOf(revBtn) }};
  }}
  const allowBtn = [...document.querySelectorAll('button')]
    .find((b) => /^(allow|allow once|approve)$/i.test((b.innerText || '').trim()) && !b.disabled && containerMatchesHost(b));
  if (allowBtn) return {{ action: 'allow', pt: rectOf(allowBtn) }};
  const btn = [...document.querySelectorAll('button')].find((b) =>
    /(coba\s+list-tools\s+lagi|retry\s+list-tools|try\s+list-tools\s+again|check\s+connection\s+again|coba\s+lagi)/i.test((b.innerText || '').trim())
    && !b.disabled
  );
  if (btn) return {{ action: 'retry', pt: rectOf(btn) }};
  return {{ action: 'idle' }};
}})()"#
            ))
            .await?;

            let act = scan_res.get("action").and_then(Value::as_str).unwrap_or("idle");
            let coords = scan_res
                .get("pt")
                .and_then(|p| Some((p.get("x")?.as_f64()?, p.get("y")?.as_f64()?)));
            match (act, coords) {
                ("always", Some((x, y))) => {
                    cdp_click(x, y).await;
                    approved_count += 1;
                    eprintln!("[muse-auto-pair] step5 trusted CDP click DIRECT ALWAYS #{approved_count} at ({x:.0},{y:.0})");
                    on_progress(&format!("5/5 Approved {allowed_host} (Always allow #{approved_count}) — waiting for handshake…"));
                    tokio::time::sleep(Duration::from_millis(1200)).await;
                }
                ("review", Some((x, y))) => {
                    cdp_click(x, y).await;
                    tokio::time::sleep(Duration::from_millis(700)).await;
                }
                ("more", Some((x, y))) => {
                    cdp_click(x, y).await;
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let menu_res = eval_json(
                        r#"(() => {
  const items = [...document.querySelectorAll('[data-radix-popper-content-wrapper] [role="menuitem"], [role="menuitem"], [data-radix-popper-content-wrapper] *, [role="option"]')];
  const alwaysEl = items.find((el) => /always allow/i.test((el.innerText || '').trim()));
  if (!alwaysEl) return null;
  const target = alwaysEl.closest('[role="menuitem"]') || alwaysEl;
  const r = target.getBoundingClientRect();
  return r.width > 0 && r.height > 0 ? { x: r.left + r.width / 2, y: r.top + r.height / 2 } : null;
})()"#
                            .to_owned(),
                    )
                    .await?;
                    if let Some((ax, ay)) = menu_res
                        .get("x")
                        .and_then(Value::as_f64)
                        .zip(menu_res.get("y").and_then(Value::as_f64))
                    {
                        cdp_click(ax, ay).await;
                        approved_count += 1;
                        on_progress(&format!("5/5 Approved {allowed_host} (Always allow #{approved_count}) — waiting for handshake…"));
                    }
                }
                ("allow", Some((x, y))) => {
                    cdp_click(x, y).await;
                    approved_count += 1;
                    on_progress(&format!("5/5 Approved {allowed_host} (Allow #{approved_count}) — waiting for handshake…"));
                }
                ("retry", Some((x, y))) => {
                    cdp_click(x, y).await;
                    retried_list_tools = true;
                    on_progress("5/5 Clicked retry list-tools — waiting for Muse MCP handshake…");
                }
                _ => {
                    if step_i == 3 && !sent_followup && !retried_list_tools {
                        sent_followup = true;
                        let _ = eval_json(
                            r#"(async () => {
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const c = document.querySelector('textarea[placeholder="Message"]')
    || document.querySelector('textarea')
    || document.querySelector('[contenteditable="true"]');
  if (!c) return { sent: false };
  const msg = 'Domain sudah disetujui (Always Allow). Silakan jalankan list-tools ke agy-omni-bridge sekarang untuk verifikasi.';
  c.click(); c.focus();
  if (c.tagName === 'TEXTAREA') {
    const setter = Object.getOwnPropertyDescriptor(window.HTMLTextAreaElement.prototype, 'value')?.set;
    if (setter) setter.call(c, msg); else c.value = msg;
    c.dispatchEvent(new Event('input', { bubbles: true }));
  } else {
    document.execCommand('selectAll', false, null);
    document.execCommand('insertText', false, msg);
  }
  await sleep(220);
  const sendBtn = [...document.querySelectorAll('button')]
    .find((b) => /^send|send message/i.test((b.getAttribute('aria-label') || b.innerText || '').trim()) && !b.disabled);
  if (sendBtn) sendBtn.click();
  else c.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true, cancelable: true }));
  return { sent: true };
})()"#
                                .to_owned(),
                        )
                        .await;
                        on_progress("5/5 Triggered list-tools verification in Muse — waiting for handshake…");
                    }
                }
            }
        }

        let handshake_verified = is_handshake_seen();
        if handshake_verified {
            on_progress("5/5 Muse MCP Bridge paired & connected!");
        } else if !retried_list_tools {
            on_progress("5/5 Auto-Pair complete — waiting for Muse MCP handshake…");
        }
        Ok(json!({
            "ok": true,
            "stage": "completed",
            "vault": add_res,
            "approved_count": approved_count,
            "retried_list_tools": retried_list_tools,
            "handshake_verified": handshake_verified,
            "allowed_host": allowed_host,
        }))
    }

    pub async fn stream_muse(
        &self,
        profile_id: &str,
        req: MuseWireRequest,
    ) -> Result<mpsc::Receiver<Result<StreamEvent, String>>, String> {
        let cmd_tx = self.ensure_warm(profile_id, WebProviderKind::Muse).await?;
        let queue_lock = Arc::clone(&self.muse_queue);
        let approved_host = self.muse_approved_bridge_host().unwrap_or_default();
        let (out_tx, out_rx) = mpsc::channel(64);
        tokio::spawn(async move {
            if out_tx.is_closed() {
                return;
            }
            let _guard = match tokio::time::timeout(Duration::from_secs(75), queue_lock.lock()).await {
                Ok(g) => g,
                Err(_) => {
                    let _ = out_tx
                        .send(Err("Antrean Muse penuh terlalu lama (>75s), silakan coba lagi".to_owned()))
                        .await;
                    return;
                }
            };
            if out_tx.is_closed() {
                return;
            }
            if let Err(e) = Self::ensure_muse_ws_ready(&cmd_tx, false).await {
                let _ = out_tx.send(Err(e)).await;
                return;
            }

            let bridge_active = !approved_host.is_empty();
            let first_idle_secs = if bridge_active { 85 } else { 45 };
            let next_idle_secs = if bridge_active { 60 } else { 35 };
            let turn_max_secs = if bridge_active { 180 } else { 115 };
            let js_timeout_ms = if bridge_active { 165_000 } else { 90_000 };

            let mut emitted_any = false;
            for attempt in 0..2 {
                if out_tx.is_closed() {
                    return;
                }
                if attempt > 0 {
                    if let Err(e) = Self::ensure_muse_ws_ready(&cmd_tx, true).await {
                        let _ = out_tx.send(Err(e)).await;
                        return;
                    }
                }
                let job_id = Uuid::new_v4().to_string();
                let cfg = json!({
                    "jobId": job_id,
                    "prompt": req.prompt,
                    "newSideChat": req.new_side_chat || attempt > 0,
                    "timeoutMs": js_timeout_ms,
                    "approvedBridgeHost": approved_host,
                });
                let expr = format!("window.__omniMuseWire.dispatch({cfg})");
                let (ev_tx, mut ev_rx) = mpsc::channel(128);
                if cmd_tx
                    .send(ProviderPageCmd::DispatchJob {
                        job_id: job_id.clone(),
                        expression: expr,
                        tx: ev_tx,
                    })
                    .await
                    .is_err()
                {
                    let _ = out_tx.send(Err("Muse warm tab terputus".to_owned())).await;
                    return;
                }

                let turn_deadline = tokio::time::Instant::now() + Duration::from_secs(turn_max_secs);
                let mut idle_deadline = tokio::time::Instant::now() + Duration::from_secs(first_idle_secs);
                let retry_ws_stale: bool;

                loop {
                    tokio::select! {
                        _ = out_tx.closed() => {
                            let _ = cmd_tx.try_send(ProviderPageCmd::AbortJob {
                                expression: "window.__omniMuseWire && window.__omniMuseWire.cancelActive()".to_owned(),
                            });
                            let _ = cmd_tx.try_send(ProviderPageCmd::CancelJob { job_id: job_id.clone() });
                            return;
                        }
                        _ = tokio::time::sleep_until(idle_deadline) => {
                            let _ = cmd_tx.try_send(ProviderPageCmd::AbortJob {
                                expression: "window.__omniMuseWire && window.__omniMuseWire.cancelActive()".to_owned(),
                            });
                            let _ = cmd_tx.try_send(ProviderPageCmd::CancelJob { job_id: job_id.clone() });
                            if emitted_any {
                                let _ = out_tx.send(Ok(StreamEvent::Done)).await;
                                return;
                            }
                            if attempt == 0 {
                                retry_ws_stale = true;
                                break;
                            }
                            let _ = out_tx
                                .send(Err("Timeout menunggu respons Muse (Noise WebSocket tidak merespons)".to_owned()))
                                .await;
                            return;
                        }
                        _ = tokio::time::sleep_until(turn_deadline) => {
                            let _ = cmd_tx.try_send(ProviderPageCmd::AbortJob {
                                expression: "window.__omniMuseWire && window.__omniMuseWire.cancelActive()".to_owned(),
                            });
                            let _ = cmd_tx.try_send(ProviderPageCmd::CancelJob { job_id: job_id.clone() });
                            if emitted_any {
                                let _ = out_tx.send(Ok(StreamEvent::Done)).await;
                            } else {
                                let _ = out_tx
                                    .send(Err("Timeout batas waktu giliran Muse tercapai".to_owned()))
                                    .await;
                            }
                            return;
                        }
                        maybe_ev = ev_rx.recv() => {
                            let Some(ev) = maybe_ev else {
                                let _ = cmd_tx.try_send(ProviderPageCmd::CancelJob { job_id: job_id.clone() });
                                if emitted_any {
                                    let _ = out_tx.send(Ok(StreamEvent::Done)).await;
                                    return;
                                }
                                if attempt == 0 {
                                    retry_ws_stale = true;
                                    break;
                                }
                                let _ = out_tx
                                    .send(Err("Muse stream terputus sebelum selesai".to_owned()))
                                    .await;
                                return;
                            };
                            let t = ev.get("t").and_then(Value::as_str).unwrap_or("");
                            match t {
                                "delta" => {
                                    if let Some(txt) = ev.get("text").and_then(Value::as_str)
                                        && !txt.is_empty()
                                    {
                                        emitted_any = true;
                                        idle_deadline = tokio::time::Instant::now() + Duration::from_secs(next_idle_secs);
                                        if out_tx.send(Ok(StreamEvent::Delta(txt.to_owned()))).await.is_err()
                                        {
                                            let _ = cmd_tx.try_send(ProviderPageCmd::AbortJob {
                                                expression: "window.__omniMuseWire && window.__omniMuseWire.cancelActive()".to_owned(),
                                            });
                                            let _ = cmd_tx.try_send(ProviderPageCmd::CancelJob { job_id: job_id.clone() });
                                            return;
                                        }
                                    }
                                }
                                "done" => {
                                    let _ = cmd_tx.try_send(ProviderPageCmd::CancelJob { job_id: job_id.clone() });
                                    let _ = out_tx.send(Ok(StreamEvent::Done)).await;
                                    return;
                                }
                                "err" => {
                                    let _ = cmd_tx.try_send(ProviderPageCmd::CancelJob { job_id: job_id.clone() });
                                    let code = ev.get("code").and_then(Value::as_str).unwrap_or("");
                                    if matches!(code, "ws_stale" | "page_reloaded") && !emitted_any && attempt == 0 {
                                        retry_ws_stale = true;
                                        break;
                                    }
                                    let msg = ev.get("message").and_then(Value::as_str).unwrap_or("Muse error");
                                    let _ = out_tx.send(Err(msg.to_owned())).await;
                                    return;
                                }
                                _ => {}
                            }
                        }
                    }
                }
                if !retry_ws_stale {
                    return;
                }
            }
        });
        Ok(out_rx)
    }

    pub async fn stream_claude(
        &self,
        profile_id: &str,
        req: ClaudeWireRequest,
    ) -> Result<mpsc::Receiver<Result<StreamEvent, String>>, String> {
        let cmd_tx = self.ensure_warm(profile_id, WebProviderKind::Claude).await?;
        let claude_quotas = Arc::clone(&self.claude_quotas);
        let profile_key = profile_id.to_owned();
        let (out_tx, out_rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let job_id = Uuid::new_v4().to_string();
            let cfg = json!({
                "jobId": job_id,
                "model": req.model,
                "prompt": req.prompt,
                "effort": req.effort,
                "conversationId": req.conversation_id,
                "temporaryChat": req.temporary_chat,
            });
            let expr = format!(
                "(() => {{ if (!window.__omniClaudeWire) {{ {CLAUDE_DIRECT_WIRE_JS} }} window.__omniClaudeWire.dispatch({cfg}); }})()"
            );
            let (ev_tx, mut ev_rx) = mpsc::channel(128);
            if cmd_tx
                .send(ProviderPageCmd::DispatchJob {
                    job_id: job_id.clone(),
                    expression: expr,
                    tx: ev_tx,
                })
                .await
                .is_err()
            {
                let _ = out_tx.send(Err("Claude warm tab terputus".to_owned())).await;
                return;
            }

            let mut conv_id: Option<String> = req.conversation_id.clone();
            let mut assistant_uuid: Option<String> = None;
            let mut emitted_any = false;
            let mut finished_ok = false;

            while let Some(ev) = ev_rx.recv().await {
                let t = ev.get("t").and_then(Value::as_str).unwrap_or("");
                match t {
                    "meta" => {
                        if let Some(c) = ev.get("conversation_id").and_then(Value::as_str) {
                            conv_id = Some(c.to_owned());
                        }
                        if let Some(a) = ev.get("assistant_uuid").and_then(Value::as_str) {
                            assistant_uuid = Some(a.to_owned());
                        }
                    }
                    "line" => {
                        let Some(line) = ev.get("data").and_then(Value::as_str) else {
                            continue;
                        };
                        let raw = line.trim().strip_prefix("data:").unwrap_or("").trim();
                        if raw.is_empty() || raw == "[DONE]" {
                            continue;
                        }
                        let Ok(obj) = serde_json::from_str::<Value>(raw) else {
                            continue;
                        };
                        let ev_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
                        match ev_type {
                            "content_block_delta" => {
                                let delta_type = obj.pointer("/delta/type").and_then(Value::as_str).unwrap_or("");
                                if delta_type == "text_delta"
                                    && let Some(txt) = obj.pointer("/delta/text").and_then(Value::as_str)
                                    && !txt.is_empty()
                                {
                                    emitted_any = true;
                                    if out_tx.send(Ok(StreamEvent::Delta(txt.to_owned()))).await.is_err() {
                                        let _ = cmd_tx.try_send(ProviderPageCmd::AbortJob {
                                            expression: format!("window.__omniClaudeWire?.abortJob({:?})", job_id),
                                        });
                                        return;
                                    }
                                } else if delta_type == "thinking_delta"
                                    && let Some(th) = obj.pointer("/delta/thinking").and_then(Value::as_str)
                                    && !th.is_empty()
                                {
                                    emitted_any = true;
                                    if out_tx.send(Ok(StreamEvent::Thought(th.to_owned()))).await.is_err() {
                                        let _ = cmd_tx.try_send(ProviderPageCmd::AbortJob {
                                            expression: format!("window.__omniClaudeWire?.abortJob({:?})", job_id),
                                        });
                                        return;
                                    }
                                }
                            }
                            "message_limit" => {
                                if let Some(ml) = obj.get("message_limit") {
                                    let now_s = std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_secs();
                                    let q = parse_claude_quota(Some(ml), "claude", true, now_s);
                                    claude_quotas.lock().await.insert(profile_key.clone(), q);
                                }
                            }
                            "error" => {
                                let msg = obj
                                    .pointer("/error/message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("Claude stream error");
                                let _ = out_tx.send(Err(format!("Claude error: {msg}"))).await;
                                return;
                            }
                            _ => {}
                        }
                    }
                    "done" => {
                        finished_ok = true;
                        break;
                    }
                    "err" => {
                        let status = ev.get("status").and_then(Value::as_u64).unwrap_or(502);
                        let msg = ev.get("message").and_then(Value::as_str).unwrap_or("Claude error");
                        let _ = out_tx.send(Err(format!("Claude HTTP {status}: {msg}"))).await;
                        return;
                    }
                    _ => {}
                }
            }

            if finished_ok {
                if let Some(cid) = conv_id {
                    let _ = out_tx
                        .send(Ok(StreamEvent::Cursor(ConversationCursor {
                            conversation_id: cid,
                            response_id: assistant_uuid.unwrap_or_default(),
                            choice_id: String::new(),
                        })))
                        .await;
                }
                let _ = out_tx.send(Ok(StreamEvent::Done)).await;
            } else if !emitted_any {
                let _ = out_tx
                    .send(Err("Claude stream terhenti sebelum selesai".to_owned()))
                    .await;
            }
        });
        Ok(out_rx)
    }

    async fn ensure_warm(
        &self,
        profile_id: &str,
        provider: WebProviderKind,
    ) -> Result<mpsc::Sender<ProviderPageCmd>, String> {
        let mut g = self.sessions.lock().await;
        if let Some(sess) = g.get_mut(profile_id)
            && sess.is_alive()
        {
            return Ok(sess.cmd_tx.clone());
        }
        if let Some(mut old) = g.remove(profile_id) {
            old.kill().await;
        }

        let profile_dir = self.profile_dir(profile_id)?;
        std::fs::create_dir_all(&profile_dir).map_err(|e| e.to_string())?;
        let (child, port, win_job) = spawn_provider_headless(&profile_dir).await?;
        let (page_ws, clean_ua) = resolve_page_ws(port).await?;
        let (cmd_tx, alive) = spawn_provider_ws_worker(page_ws, clean_ua, provider).await?;
        g.insert(
            profile_id.to_owned(),
            WarmProviderSession {
                child,
                cmd_tx: cmd_tx.clone(),
                alive,
                #[cfg(windows)]
                _win_job: win_job,
            },
        );
        #[cfg(not(windows))]
        let _ = win_job;
        Ok(cmd_tx)
    }
}

#[cfg(windows)]
type WinJob = Option<win32job::Job>;
#[cfg(not(windows))]
type WinJob = ();

async fn spawn_provider_headless(profile_dir: &Path) -> Result<(Child, u16, WinJob), String> {
    let bin = find_chromium_binary()
        .ok_or_else(|| "no Chrome/Edge/Brave binary found".to_owned())?;
    let clean_profile = clean_path_for_chromium(profile_dir);
    let port_file = profile_dir.join("DevToolsActivePort");
    let mut last_err = "timed out waiting for DevToolsActivePort".to_owned();

    for attempt in 0..2 {
        if attempt > 0 || is_profile_locked(profile_dir) {
            release_stale_profile_processes(profile_dir).await;
            let _ = wait_for_profile_unlock(profile_dir, Duration::from_secs(3)).await;
        }
        let _ = std::fs::remove_file(&port_file);

        let use_headless = std::env::var("GEMINI_OMNI_CHROME_HEADLESS")
            .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
            .unwrap_or(true);

        let mut cmd = Command::new(&bin);
        if use_headless {
            cmd.arg("--headless=new");
        }
        #[cfg(target_os = "linux")]
        {
            cmd.arg("--password-store=basic");
        }
        cmd.arg("--disable-gpu")
            .arg("--disable-blink-features=AutomationControlled")
            .arg("--window-size=1280,860")
            .arg("--disable-background-timer-throttling")
            .arg("--disable-renderer-backgrounding")
            .arg("--disable-backgrounding-occluded-windows")
            .arg("--disable-sync")
            .arg("--disable-default-apps")
            .arg("--disable-translate")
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
            cmd.creation_flags(0x0800_0000);
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn headless browser: {e}"))?;

        #[cfg(windows)]
        let win_job: WinJob = {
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
        let win_job: WinJob = ();

        let deadline = Instant::now() + Duration::from_secs(25);
        let failed_reason = loop {
            if let Ok(Some(st)) = child.try_wait() {
                break format!("headless browser exited early ({st})");
            }
            if let Ok(raw) = std::fs::read_to_string(&port_file)
                && let Ok((port, _)) = parse_devtools_active_port(&raw)
            {
                return Ok((child, port, win_job));
            }
            if Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = child.wait().await;
                break "timed out waiting for DevToolsActivePort".to_owned();
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
        };
        last_err = failed_reason;
    }
    Err(last_err)
}

async fn resolve_page_ws(port: u16) -> Result<(String, String), String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| e.to_string())?;
    let mut clean_ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36".to_owned();
    if let Ok(resp) = client.get(format!("http://127.0.0.1:{port}/json/version")).send().await
        && let Ok(v) = resp.json::<Value>().await
        && let Some(ua) = v.get("User-Agent").and_then(Value::as_str)
    {
        clean_ua = ua.replace("HeadlessChrome/", "Chrome/");
    }
    for _ in 0..20 {
        if let Ok(resp) = client.get(format!("http://127.0.0.1:{port}/json/list")).send().await
            && let Ok(Value::Array(pages)) = resp.json::<Value>().await
        {
            for p in pages {
                if p.get("type").and_then(Value::as_str) == Some("page")
                    && let Some(ws) = p.get("webSocketDebuggerUrl").and_then(Value::as_str)
                {
                    return Ok((ws.to_owned(), clean_ua));
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Err("no page target in CDP /json/list".to_owned())
}

async fn spawn_provider_ws_worker(
    page_ws: String,
    clean_ua: String,
    provider: WebProviderKind,
) -> Result<(mpsc::Sender<ProviderPageCmd>, Arc<AtomicBool>), String> {
    let (ws_stream, _) = connect_async(&page_ws)
        .await
        .map_err(|e| format!("CDP ws connect failed: {e}"))?;
    let (mut ws_sink, mut ws_rx) = ws_stream.split();
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<ProviderPageCmd>(64);
    let alive = Arc::new(AtomicBool::new(true));
    let alive_flag = Arc::clone(&alive);

    let next_id = AtomicU64::new(1);
    let mut send_cdp = async |method: &str, params: Value| -> Result<u64, String> {
        let id = next_id.fetch_add(1, Ordering::Relaxed);
        let msg = json!({ "id": id, "method": method, "params": params }).to_string();
        ws_sink.send(Message::Text(msg.into())).await.map_err(|e| e.to_string())?;
        Ok(id)
    };

    let _ = send_cdp("Page.enable", json!({})).await?;
    let _ = send_cdp("Runtime.enable", json!({})).await?;
    let _ = send_cdp("Emulation.setUserAgentOverride", json!({ "userAgent": clean_ua })).await?;
    let _ = send_cdp("Runtime.addBinding", json!({ "name": PROVIDER_BINDING })).await?;
    let bootstrap_js = match provider {
        WebProviderKind::OpenAi => OPENAI_DIRECT_WIRE_JS,
        WebProviderKind::Muse => MUSE_WARM_JS,
        WebProviderKind::Claude => CLAUDE_DIRECT_WIRE_JS,
        WebProviderKind::Gemini => "",
    };
    if !bootstrap_js.is_empty() {
        let _ = send_cdp(
            "Page.addScriptToEvaluateOnNewDocument",
            json!({ "source": bootstrap_js }),
        )
        .await;
    }
    let _ = send_cdp("Page.navigate", json!({ "url": provider.warm_url() })).await?;

    // Wait briefly for page DOM & scripts to settle, then ensure runtime bootstrap is installed.
    // Muse uses an active hydration polling loop inside `sync(18000)`, so it only needs a short settle.
    let settle_ms = if provider == WebProviderKind::Muse { 1500 } else { 4000 };
    tokio::time::sleep(Duration::from_millis(settle_ms)).await;
    let _ = send_cdp(
        "Runtime.evaluate",
        json!({ "expression": bootstrap_js, "awaitPromise": false, "returnByValue": false }),
    )
    .await?;

    let id_counter = AtomicU64::new(100);
    tokio::spawn(async move {
        let mut pending_evals: HashMap<u64, oneshot::Sender<Result<Value, String>>> = HashMap::new();
        let mut job_streams: HashMap<String, mpsc::Sender<Value>> = HashMap::new();

        loop {
            tokio::select! {
                maybe_cmd = cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else { break; };
                    match cmd {
                        ProviderPageCmd::EvalJson { expression, reply } => {
                            let id = id_counter.fetch_add(1, Ordering::Relaxed);
                            pending_evals.insert(id, reply);
                            let msg = json!({
                                "id": id,
                                "method": "Runtime.evaluate",
                                "params": { "expression": expression, "awaitPromise": true, "returnByValue": true }
                            }).to_string();
                            if let Err(e) = ws_sink.send(Message::Text(msg.into())).await {
                                eprintln!("[web_providers] ws_sink send err (EvalJson): {e}");
                                break;
                            }
                        }
                        ProviderPageCmd::DispatchJob { job_id, expression, tx } => {
                            job_streams.insert(job_id, tx);
                            let id = id_counter.fetch_add(1, Ordering::Relaxed);
                            let msg = json!({
                                "id": id,
                                "method": "Runtime.evaluate",
                                "params": { "expression": expression, "awaitPromise": false, "returnByValue": false }
                            }).to_string();
                            if let Err(e) = ws_sink.send(Message::Text(msg.into())).await {
                                eprintln!("[web_providers] ws_sink send err (EvalJson): {e}");
                                break;
                            }
                        }
                        ProviderPageCmd::CancelJob { job_id } => {
                            job_streams.remove(&job_id);
                        }
                        ProviderPageCmd::AbortJob { expression } => {
                            let id = id_counter.fetch_add(1, Ordering::Relaxed);
                            let msg = json!({
                                "id": id,
                                "method": "Runtime.evaluate",
                                "params": { "expression": expression, "awaitPromise": false, "returnByValue": false }
                            }).to_string();
                            let _ = ws_sink.send(Message::Text(msg.into())).await;
                        }
                        ProviderPageCmd::CdpCall { method, params, reply } => {
                            let id = id_counter.fetch_add(1, Ordering::Relaxed);
                            pending_evals.insert(id, reply);
                            let msg = json!({
                                "id": id,
                                "method": method,
                                "params": params,
                            }).to_string();
                            if let Err(e) = ws_sink.send(Message::Text(msg.into())).await {
                                eprintln!("[web_providers] ws_sink send err (EvalJson): {e}");
                                break;
                            }
                        }
                        ProviderPageCmd::Shutdown => break,
                    }
                }
                maybe_ws = ws_rx.next() => {
                    let frame = match maybe_ws {
                        Some(Ok(f)) => f,
                        Some(Err(e)) => {
                            eprintln!("[web_providers] CDP ws_rx error: {e}");
                            break;
                        }
                        None => {
                            eprintln!("[web_providers] CDP ws_rx EOF (closed by browser)");
                            break;
                        }
                    };
                    if let Message::Close(cf) = &frame {
                        eprintln!("[web_providers] CDP ws_rx Close frame: {cf:?}");
                        break;
                    }
                    if let Message::Text(txt) = frame
                        && let Ok(val) = serde_json::from_str::<Value>(&txt)
                    {
                        if let Some(id) = val.get("id").and_then(Value::as_u64)
                            && let Some(reply) = pending_evals.remove(&id)
                        {
                            if let Some(err) = val.get("error") {
                                let _ = reply.send(Err(err.to_string()));
                            } else if let Some(exc) = val.pointer("/result/exceptionDetails") {
                                let _ = reply.send(Err(exc.to_string()));
                            } else {
                                let v = val.pointer("/result/result/value").cloned().unwrap_or(Value::Null);
                                let _ = reply.send(Ok(v));
                            }
                        } else if val.get("method").and_then(Value::as_str) == Some("Runtime.bindingCalled")
                            && val.pointer("/params/name").and_then(Value::as_str) == Some(PROVIDER_BINDING)
                            && let Some(payload) = val.pointer("/params/payload").and_then(Value::as_str)
                            && let Ok(ev) = serde_json::from_str::<Value>(payload)
                            && let Some(jid) = ev.get("job_id").and_then(Value::as_str)
                        {
                            let done_or_err = matches!(ev.get("t").and_then(Value::as_str), Some("done" | "err"));
                            if let Some(tx) = job_streams.get(jid) {
                                let _ = tx.try_send(ev.clone());
                            }
                            if done_or_err {
                                job_streams.remove(jid);
                            }
                        } else if val.get("method").and_then(Value::as_str) == Some("Page.frameNavigated")
                            && val.pointer("/params/frame/parentId").is_none()
                        {
                            // Full top-level navigation/reload invalidates any in-flight DOM observers;
                            // drain job_streams immediately so callers never deadlock on ev_rx.recv().
                            for (jid, tx) in job_streams.drain() {
                                let _ = tx.try_send(json!({
                                    "job_id": jid,
                                    "t": "err",
                                    "code": "page_reloaded",
                                    "status": 503,
                                    "message": "Muse page reloaded"
                                }));
                            }
                        }
                    }
                }
            }
        }
        alive_flag.store(false, Ordering::Relaxed);
    });

    Ok((cmd_tx, alive))
}

fn is_muse_app_url(raw_url: &str) -> bool {
    let Ok(parsed) = url::Url::parse(raw_url) else {
        return false;
    };
    let Some(host) = parsed.host_str().map(str::to_ascii_lowercase) else {
        return false;
    };
    if host != "muse.ai" && !host.ends_with(".muse.ai") {
        return false;
    }
    let path = parsed.path().to_ascii_lowercase();
    !path.contains("/login") && !path.contains("/signin") && !path.contains("/auth")
}

async fn probe_muse_login_authenticated(port: u16) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
    else {
        return false;
    };
    let Ok(resp) = client.get(format!("http://127.0.0.1:{port}/json/list")).send().await else {
        return false;
    };
    let Ok(Value::Array(pages)) = resp.json::<Value>().await else {
        return false;
    };
    let Some(page_ws) = pages.iter().find_map(|p| {
        if p.get("type").and_then(Value::as_str) != Some("page") {
            return None;
        }
        let page_url = p.get("url").and_then(Value::as_str).unwrap_or("");
        if !is_muse_app_url(page_url) {
            return None;
        }
        p.get("webSocketDebuggerUrl").and_then(Value::as_str).map(str::to_owned)
    }) else {
        return false;
    };

    let Ok(Ok((mut ws, _))) = tokio::time::timeout(Duration::from_secs(2), connect_async(&page_ws)).await else {
        return false;
    };
    let expr = r#"(() => {
        const host = (location.hostname || '').toLowerCase();
        const path = (location.pathname || '').toLowerCase();
        if ((host !== 'muse.ai' && !host.endsWith('.muse.ai')) || path.includes('/login') || path.includes('/signin') || path.includes('/auth')) return false;
        return Boolean(
            document.querySelector('textarea[placeholder="Message"]')
            || document.querySelector('[role="region"][aria-label="Chat thread"]')
        );
    })()"#;
    let req = json!({
        "id": 1,
        "method": "Runtime.evaluate",
        "params": { "expression": expr, "returnByValue": true }
    })
    .to_string();
    if ws.send(Message::Text(req.into())).await.is_err() {
        return false;
    }
    let res = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(frame)) = ws.next().await {
            if let Message::Text(txt) = frame
                && let Ok(val) = serde_json::from_str::<Value>(&txt)
                && val.get("id").and_then(Value::as_u64) == Some(1)
            {
                return val.pointer("/result/result/value").and_then(Value::as_bool).unwrap_or(false);
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    let _ = ws.close(None).await;
    res
}

async fn close_cdp_browser(port: u16, browser_ws_path: &str) {
    let browser_ws = format!("ws://127.0.0.1:{port}{browser_ws_path}");
    if let Ok(Ok((mut ws, _))) = tokio::time::timeout(Duration::from_secs(2), connect_async(&browser_ws)).await {
        let req = json!({ "id": 1, "method": "Browser.close", "params": {} }).to_string();
        let _ = ws.send(Message::Text(req.into())).await;
        let _ = tokio::time::timeout(Duration::from_millis(600), ws.next()).await;
        let _ = ws.close(None).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_muse_app_url_filters_auth_redirects() {
        assert!(is_muse_app_url("https://muse.ai/"));
        assert!(is_muse_app_url("https://muse.ai/chat/abc"));
        assert!(is_muse_app_url("https://app.muse.ai/"));
        assert!(!is_muse_app_url("https://muse.ai/login"));
        assert!(!is_muse_app_url("https://muse.ai/auth/callback"));
        assert!(!is_muse_app_url("https://auth.meta.com/login"));
        assert!(!is_muse_app_url("https://accounts.google.com/o/oauth2/auth"));
        assert!(!is_muse_app_url("about:blank"));
    }

    #[test]
    fn test_muse_warm_js_uses_async_hydration_sync() {
        assert!(MUSE_WARM_JS.contains("async sync(maxWaitMs = 18000)"));
        assert!(MUSE_WARM_JS.contains("isLikelyMuseLoginScreen"));
    }
}
