use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use omni_core::config::OmniConfig;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::security::{ApprovalStore, Fail2BanStore, SecretScrubber};
use omni_core::{OmniDb, ToolRegistry};
use omni_egress::EgressPolicy;
use omni_gemini::{
    AccountCatalog, AccountPool, CdpRenewalManager, ConversationCursor, ExtensionRelayHub,
    GeminiWebClient, ModelCatalogStore, NativeBrowserEngine, ProviderBackend, ProviderRouter,
    RoutingStrategy, WebChannelPolicy,
};
use omni_proc::ProcessSupervisor;
use omni_tools::{ApprovalWaiters, ToolExecutor};
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, broadcast};

use crate::accounts::{
    deduplicate_accounts_in_db, hydrate_pool_usage_from_db, load_accounts_from_db,
    migrate_legacy_cookies_if_empty, persist_account_sync_result, persist_usage_event,
    update_account_cookies_in_db,
};
use crate::auth::{LoginLimiter, load_or_create_admin_token, load_or_create_token, random_hex_token, unix_now};
use crate::muse_bridge::MuseBridgeState;
use crate::tunnel::TunnelManager;

#[derive(Debug, Clone)]
pub struct SessionCursorEntry {
    pub cursor: ConversationCursor,
    pub account_id: Option<String>,
    pub sent_msg_count: usize,
    pub tool_nonce: Option<String>,
    pub model: Option<String>,
    pub prefix_hash: Option<u64>,
    pub tools_hash: Option<u64>,
}

pub struct AppState {
    pub base_dir: PathBuf,
    pub config: Arc<RwLock<OmniConfig>>,
    pub db: Arc<Mutex<OmniDb>>,
    pub registry: Arc<ToolRegistry>,
    pub executor: Arc<ToolExecutor>,
    pub supervisor: Arc<ProcessSupervisor>,
    pub scrubber: Arc<RwLock<Arc<SecretScrubber>>>,
    pub account_pool: Arc<AccountPool>,
    pub model_catalog: Arc<ModelCatalogStore>,
    pub web_client: Arc<GeminiWebClient>,
    pub router: Arc<RwLock<Arc<ProviderRouter>>>,
    pub approval_waiters: ApprovalWaiters,
    pub sse_tx: broadcast::Sender<Value>,
    pub mcp_token: RwLock<String>,
    pub admin_token: RwLock<String>,
    pub login_limiter: LoginLimiter,
    pub fail2ban: Arc<Fail2BanStore>,
    pub cdp_renewer: Arc<CdpRenewalManager>,
    pub extension_relay: Arc<ExtensionRelayHub>,
    pub native_engine: Arc<NativeBrowserEngine>,
    pub web_provider_engine: Arc<omni_gemini::WebProviderEngine>,
    pub session_cursors: RwLock<HashMap<String, SessionCursorEntry>>,
    pub tunnel: Arc<TunnelManager>,
    pub muse_bridge: Arc<MuseBridgeState>,
}

impl AppState {
    pub fn build(base_dir: PathBuf, config: OmniConfig) -> Result<Arc<Self>, String> {
        std::fs::create_dir_all(&base_dir).map_err(|e| e.to_string())?;
        let db = Arc::new(Mutex::new(
            OmniDb::open(&base_dir.join("omni.db")).map_err(|e| e.to_string())?,
        ));

        let mcp_tok = load_or_create_token(&base_dir.join("secret-token.txt"));
        let admin_tok = load_or_create_admin_token(&base_dir.join("admin-token.txt"));

        let scrubber = Arc::new(RwLock::new(Arc::new(SecretScrubber::new(&[
            mcp_tok.clone(),
            admin_tok.clone(),
        ]))));
        let registry = Arc::new(ToolRegistry::new());
        let supervisor = Arc::new(ProcessSupervisor::new(base_dir.join("logs")));
        let approval_waiters: ApprovalWaiters = Arc::new(AsyncMutex::new(HashMap::new()));
        let egress_policy = Arc::new(EgressPolicy::default());

        let (sse_tx, _) = broadcast::channel(128);
        let cfg_lock = Arc::new(RwLock::new(config.clone()));

        let mut executor = ToolExecutor::new(
            base_dir.clone(),
            Arc::clone(&cfg_lock),
            Arc::clone(&db),
            Arc::clone(&registry),
            Arc::clone(&supervisor),
            Arc::clone(&scrubber),
            egress_policy,
            Arc::clone(&approval_waiters),
        );
        let sse_clone = sse_tx.clone();
        executor.on_approval_created = Some(Arc::new(move |id, tool, args| {
            let _ = sse_clone.send(json!({
                "type": "approval_required",
                "id": id,
                "tool_name": tool,
                "args": args,
            }));
        }));

        let initial_catalog = load_persisted_catalog(&db);
        let model_catalog = Arc::new(ModelCatalogStore::new(initial_catalog));
        let (initial_accounts, per_account_catalogs) = {
            let g = db.lock().map_err(|_| "db lock".to_owned())?;
            let _ = migrate_legacy_cookies_if_empty(&g, &base_dir, &config);
            let _ = deduplicate_accounts_in_db(&g);
            load_accounts_from_db(&g).unwrap_or_default()
        };
        model_catalog.replace_all_accounts(per_account_catalogs);
        let pool = Arc::new(AccountPool::new(initial_accounts));
        if let Ok(g) = db.lock() {
            hydrate_pool_usage_from_db(&g, &pool);
        }
        let web_client = Arc::new(
            GeminiWebClient::with_catalog(
                Arc::clone(&pool),
                Arc::clone(&model_catalog),
                config.gateway.default_model.clone(),
                config.gateway.gemini_bl.clone(),
                config.gateway.xsrf_token.clone(),
                config.gateway.request_timeout_sec,
            )
            .map_err(|e| e.to_string())?,
        );
        web_client.set_routing(
            RoutingStrategy::from_str_lossy(&config.gateway.routing_strategy),
            config.gateway.pinned_account_id.clone(),
        );
        web_client.set_webchannel_policy(WebChannelPolicy {
            oxygen_first_chat: config.gateway.oxygen_first_chat,
            disable_consumer_memory: config.gateway.disable_consumer_memory,
            interface_locale: if config.gateway.interface_locale.trim().is_empty() {
                "en".to_owned()
            } else {
                config.gateway.interface_locale.trim().to_owned()
            },
            coding_gem_id: config
                .gateway
                .coding_gem_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            disable_builtin_tools: config.gateway.disable_builtin_tools,
        });
        let db_hook = Arc::clone(&db);
        let sse_hook = sse_tx.clone();
        web_client.set_usage_hook(Arc::new(move |ev| {
            let events = if let Ok(g) = db_hook.lock() {
                persist_usage_event(&g, &ev)
            } else {
                Vec::new()
            };
            for msg in events {
                let _ = sse_hook.send(msg);
            }
        }));

        let cdp_renewer = Arc::new(CdpRenewalManager::new(base_dir.join("cdp-profiles")));
        web_client.set_cdp_renewer(Arc::clone(&cdp_renewer));
        let extension_relay = Arc::new(ExtensionRelayHub::new());
        web_client.set_extension_relay(Arc::clone(&extension_relay));
        let native_engine = Arc::new(NativeBrowserEngine::new(base_dir.join("cdp-profiles")));
        web_client.set_native_engine(Arc::clone(&native_engine));
        let web_provider_engine = Arc::new(omni_gemini::WebProviderEngine::new(
            base_dir.join("cdp-profiles"),
        ));
        web_client.set_web_provider_engine(Arc::clone(&web_provider_engine));
        let db_cookie_hook = Arc::clone(&db);
        let sse_cookie_hook = sse_tx.clone();
        web_client.set_cookie_persist_hook(Arc::new(move |account_id, cookie_str| {
            if let Ok(g) = db_cookie_hook.lock() {
                let _ = update_account_cookies_in_db(&g, account_id, cookie_str);
            }
            let _ = sse_cookie_hook.send(json!({
                "type": "account_cdp_renewed",
                "account_id": account_id,
            }));
        }));

        let router = Arc::new(
            ProviderRouter::new(vec![ProviderBackend::GeminiWeb(Arc::clone(&web_client))])
                .map_err(|e| e.to_string())?,
        );

        let tunnel = Arc::new(TunnelManager::new(&config.tunnel, config.server.port));
        let muse_bridge = Arc::new(MuseBridgeState::new(&base_dir));
        let fail2ban = Arc::new(Fail2BanStore::new());

        Ok(Arc::new(Self {
            base_dir,
            config: cfg_lock,
            db,
            registry,
            executor: Arc::new(executor),
            supervisor,
            scrubber,
            account_pool: pool,
            model_catalog,
            web_client,
            router: Arc::new(RwLock::new(router)),
            approval_waiters,
            sse_tx,
            mcp_token: RwLock::new(mcp_tok),
            admin_token: RwLock::new(admin_tok),
            login_limiter: LoginLimiter::default(),
            fail2ban,
            cdp_renewer,
            extension_relay,
            native_engine,
            web_provider_engine,
            session_cursors: RwLock::new(HashMap::new()),
            tunnel,
            muse_bridge,
        }))
    }

    pub fn get_session_entry(&self, session_id: &str) -> Option<SessionCursorEntry> {
        self.session_cursors
            .read()
            .ok()
            .and_then(|g| g.get(session_id).cloned())
    }

    pub fn set_session_entry(&self, session_id: &str, entry: SessionCursorEntry) {
        if let Ok(mut g) = self.session_cursors.write() {
            if g.len() >= 512 && !g.contains_key(session_id) {
                g.clear();
            }
            g.insert(session_id.to_owned(), entry);
        }
    }

    pub fn remove_session_entry(&self, session_id: &str) {
        if let Ok(mut g) = self.session_cursors.write() {
            g.remove(session_id);
        }
    }

    pub fn get_session_cursor(&self, session_id: &str) -> Option<(ConversationCursor, Option<String>)> {
        self.get_session_entry(session_id)
            .map(|e| (e.cursor, e.account_id))
    }

    pub fn set_session_cursor(
        &self,
        session_id: &str,
        cursor: ConversationCursor,
        account_id: Option<String>,
    ) {
        let prev = self.get_session_entry(session_id);
        self.set_session_entry(
            session_id,
            SessionCursorEntry {
                cursor,
                account_id,
                sent_msg_count: prev.as_ref().map(|p| p.sent_msg_count).unwrap_or(0),
                tool_nonce: prev.as_ref().and_then(|p| p.tool_nonce.clone()),
                model: prev.as_ref().and_then(|p| p.model.clone()),
                prefix_hash: prev.as_ref().and_then(|p| p.prefix_hash),
                tools_hash: prev.and_then(|p| p.tools_hash),
            },
        );
    }

    pub fn persist_catalog(&self, cat: &AccountCatalog) {
        if let Ok(g) = self.db.lock() {
            if let Ok(json_str) = serde_json::to_string(cat) {
                let _ = g.conn().execute(
                    "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
                    rusqlite::params!["model_catalog_json", json_str],
                );
            }
            let _ = g.conn().execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)",
                rusqlite::params!["bootstrap_query_sig", &cat.query_signature],
            );
        }
    }

    pub fn apply_catalog(&self, cat: AccountCatalog) {
        self.model_catalog.update(cat.clone());
        self.persist_catalog(&cat);
        let _ = self.sse_tx.send(json!({
            "type": "models_synced",
            "tier": cat.tier,
            "count": cat.available_models.len(),
            "source": cat.source,
        }));
    }

    pub async fn sync_models_now(&self) -> AccountCatalog {
        let sessions = self.account_pool.list_sessions();
        let enabled_ids: Vec<String> = sessions
            .into_iter()
            .filter(|a| a.enabled)
            .map(|a| a.id)
            .collect();
        if enabled_ids.is_empty() {
            let cat = self.web_client.sync_account_catalog().await;
            self.apply_catalog(cat.clone());
            return cat;
        }
        for aid in enabled_ids {
            let _ = self.sync_account_by_id(&aid).await;
        }
        let agg = self.model_catalog.snapshot();
        self.apply_catalog(agg.clone());
        agg
    }

    pub async fn sync_account_by_id(
        &self,
        account_id: &str,
    ) -> Result<(AccountCatalog, Option<String>), String> {
        let acc_snapshot = self.account_pool.get_by_id(account_id);
        let prev_status = acc_snapshot
            .as_ref()
            .map(|a| a.status.clone())
            .unwrap_or_default();
        let acc_provider = acc_snapshot
            .as_ref()
            .map(|a| a.provider.clone())
            .unwrap_or_else(|| "gemini".to_owned());

        if acc_provider == "openai" || acc_provider == "muse" || acc_provider == "claude" {
            let kind = omni_gemini::WebProviderKind::from_str_lossy(&acc_provider);
            let sync_res = self
                .web_provider_engine
                .sync_profile(account_id, kind)
                .await?;
            let cat = sync_res.catalog;
            if let Some(q) = sync_res.quota {
                self.account_pool.set_realtime_quota(account_id, q);
            }
            if let Ok(g) = self.db.lock() {
                persist_account_sync_result(&g, account_id, &cat, None);
            }
            if cat.authenticated {
                self.model_catalog.update_for_account(account_id, cat.clone());
            } else {
                self.model_catalog.remove_account(account_id);
            }
            let agg = self.model_catalog.snapshot();
            self.persist_catalog(&agg);
            let _ = self.sse_tx.send(json!({
                "type": "models_synced",
                "account_id": account_id,
                "provider": acc_provider,
                "tier": cat.tier,
                "count": cat.available_models.len(),
                "source": cat.source,
            }));
            return Ok((cat, None));
        }

        let (cat, warn) = self
            .web_client
            .sync_account_catalog_for(account_id)
            .await
            .map_err(|e| e.to_string())?;
        if let Ok(g) = self.db.lock() {
            persist_account_sync_result(&g, account_id, &cat, warn.as_deref());
        }
        let preserve_existing = !cat.authenticated
            && cat.tier == "anonymous"
            && self
                .model_catalog
                .all_account_catalogs()
                .get(account_id)
                .is_some_and(|c| c.authenticated);
        if !cat.authenticated && !preserve_existing {
            self.model_catalog.remove_account(account_id);
        }
        let agg = self.model_catalog.snapshot();
        self.persist_catalog(&agg);
        let new_status = if !cat.authenticated && !preserve_existing {
            "auth_error"
        } else {
            "active"
        };
        if prev_status != new_status {
            let _ = self.sse_tx.send(json!({
                "type": "account_health_changed",
                "account_id": account_id,
                "status": new_status,
                "tier": cat.tier,
                "reason": warn,
                "ts": unix_now() as i64,
            }));
        }
        let _ = self.sse_tx.send(json!({
            "type": "models_synced",
            "account_id": account_id,
            "tier": cat.tier,
            "count": cat.available_models.len(),
            "source": cat.source,
        }));
        Ok((cat, warn))
    }

    pub async fn verify_all_accounts(&self) -> Vec<Value> {
        let sessions = self.account_pool.list_sessions();
        let mut results = Vec::with_capacity(sessions.len());
        for acc in sessions {
            if !acc.enabled {
                results.push(json!({
                    "account_id": acc.id,
                    "label": acc.label,
                    "status": "disabled",
                    "skipped": true,
                }));
                continue;
            }
            match self.sync_account_by_id(&acc.id).await {
                Ok((cat, warn)) => {
                    results.push(json!({
                        "account_id": acc.id,
                        "label": acc.label,
                        "tier": cat.tier,
                        "authenticated": cat.authenticated,
                        "status": if cat.authenticated { "active" } else { "auth_error" },
                        "available_models_count": cat.available_models.len(),
                        "warning": warn,
                    }));
                }
                Err(e) => {
                    results.push(json!({
                        "account_id": acc.id,
                        "label": acc.label,
                        "authenticated": false,
                        "status": "auth_error",
                        "error": e,
                    }));
                }
            }
        }
        results
    }

    pub fn apply_routing_config(&self, strategy: &str, pinned_account_id: Option<String>) {
        self.web_client
            .set_routing(RoutingStrategy::from_str_lossy(strategy), pinned_account_id);
    }

    pub fn reload_accounts_from_db(&self) {
        if let Ok(g) = self.db.lock()
            && let Ok((sessions, catalogs)) = load_accounts_from_db(&g)
        {
            self.account_pool.replace_all(sessions);
            self.model_catalog.replace_all_accounts(catalogs);
            hydrate_pool_usage_from_db(&g, &self.account_pool);
        }
    }

    pub fn run_maintenance_compact(&self) -> (usize, usize) {
        let (pruned_usage, compacted_rows, _) = self.run_maintenance_compact_detailed();
        (pruned_usage, compacted_rows)
    }

    pub fn run_maintenance_compact_detailed(&self) -> (usize, usize, usize) {
        let cfg = self.config_snapshot();
        let days = cfg.gateway.usage_retention_days.clamp(1, 365);
        let jti_ttl_secs = cfg.admin.session_minutes.max(1440) as i64 * 60;
        let now = unix_now() as i64;
        let cutoff = now - (days as i64 * 86_400);
        let ctx_cutoff = now - 86_400;
        let jobs_cutoff = now - 7 * 86_400;
        let jti_cutoff = now - jti_ttl_secs;
        if let Ok(mut cache) = self.executor.read_cache.lock() {
            cache.clear_and_shrink();
        }
        let (pruned_usage, compacted_rows) = if let Ok(g) = self.db.lock() {
            let deleted = g.prune_old_usage_events(cutoff).unwrap_or(0);
            let compacted = g
                .maintenance_compact_with_retention(ctx_cutoff, 2_000, jobs_cutoff, 100, jti_cutoff)
                .unwrap_or(0);
            (deleted, compacted)
        } else {
            (0, 0)
        };
        let pruned_logs = self.supervisor.prune_old_logs(3 * 86_400);
        let _ = self.sse_tx.send(json!({
            "type": "maintenance_compacted",
            "pruned_usage": pruned_usage,
            "compacted_rows": compacted_rows,
            "pruned_logs": pruned_logs,
            "ts": now,
        }));
        (pruned_usage, compacted_rows, pruned_logs)
    }

    pub fn run_full_vacuum(&self) -> Result<(i64, i64), String> {
        let g = self.db.lock().map_err(|_| "db lock".to_owned())?;
        g.vacuum_to_incremental().map_err(|e| e.to_string())
    }

    pub fn prune_usage_retention(&self) -> usize {
        self.run_maintenance_compact().0
    }

    pub async fn decide_approval(
        &self,
        id: &str,
        approve: bool,
        actor: &str,
    ) -> Result<bool, String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let updated = {
            let g = self.db.lock().map_err(|_| "db lock".to_owned())?;
            ApprovalStore::decide(&g, id, approve, actor, now).map_err(|e| e.to_string())?
        };
        if let Some(tx) = self.approval_waiters.lock().await.remove(id) {
            let _ = tx.send(approve);
        }
        let _ = self.sse_tx.send(json!({
            "type": "approval_decided",
            "id": id,
            "approve": approve,
            "actor": actor,
        }));
        Ok(updated)
    }

    pub fn config_snapshot(&self) -> OmniConfig {
        self.config.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn config_write(&self) -> std::sync::RwLockWriteGuard<'_, OmniConfig> {
        self.config.write().unwrap_or_else(|e| e.into_inner())
    }

    pub fn admin_token_value(&self) -> String {
        self.admin_token
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn mcp_token_value(&self) -> String {
        self.mcp_token
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn router_snapshot(&self) -> Arc<ProviderRouter> {
        self.router
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn scrubber_snapshot(&self) -> Arc<SecretScrubber> {
        self.scrubber
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn rotate_tokens_emergency(&self) -> Result<(), String> {
        let new_mcp = random_hex_token(24);
        let new_adm = random_hex_token(24);
        let old_mcp = self
            .mcp_token
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        let mcp_path = self.base_dir.join("secret-token.txt");
        let adm_path = self.base_dir.join("admin-token.txt");
        atomic_write_text(&mcp_path, &new_mcp, false, true, NewlineMode::Lf, 4096)
            .map_err(|e| format!("failed to persist secret-token.txt: {e}"))?;
        if let Err(e) = atomic_write_text(&adm_path, &new_adm, false, true, NewlineMode::Lf, 4096)
        {
            let _ = atomic_write_text(&mcp_path, &old_mcp, false, true, NewlineMode::Lf, 4096);
            return Err(format!("failed to persist admin-token.txt: {e}"));
        }

        *self.mcp_token.write().unwrap_or_else(|e| e.into_inner()) = new_mcp.clone();
        *self.admin_token.write().unwrap_or_else(|e| e.into_inner()) = new_adm.clone();
        *self.scrubber.write().unwrap_or_else(|e| e.into_inner()) =
            Arc::new(SecretScrubber::new(&[new_mcp.clone(), new_adm]));

        self.tunnel.refresh_urls_for_token(&new_mcp, &self.base_dir);
        for job in self.supervisor.list_jobs() {
            self.supervisor.stop_job(&job.id);
        }
        Ok(())
    }
}

fn load_persisted_catalog(db: &Arc<Mutex<OmniDb>>) -> AccountCatalog {
    let Ok(g) = db.lock() else {
        return AccountCatalog::minimal_fallback();
    };
    let raw: Option<String> = g
        .conn()
        .query_row(
            "SELECT value FROM meta WHERE key = 'model_catalog_json'",
            [],
            |r| r.get(0),
        )
        .ok();
    if let Some(s) = raw
        && let Ok(mut cat) = serde_json::from_str::<AccountCatalog>(&s)
    {
        if cat.source != "fallback" {
            cat.source = "cached".to_owned();
        }
        return cat;
    }
    let mut fb = AccountCatalog::minimal_fallback();
    if let Ok(sig) = g.conn().query_row::<String, _, _>(
        "SELECT value FROM meta WHERE key = 'bootstrap_query_sig'",
        [],
        |r| r.get(0),
    ) && !sig.trim().is_empty()
    {
        fb.query_signature = sig;
    }
    fb
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rotate_tokens_emergency_refreshes_scrubber_and_rolls_back_on_write_error() {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_state_rotate_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let state = AppState::build(dir.clone(), OmniConfig::default()).unwrap();
        let old_mcp = state.mcp_token.read().unwrap().clone();
        let old_adm = state.admin_token.read().unwrap().clone();

        state.rotate_tokens_emergency().expect("rotate succeeds");
        let new_mcp = state.mcp_token.read().unwrap().clone();
        let new_adm = state.admin_token.read().unwrap().clone();
        assert_ne!(new_mcp, old_mcp);
        assert_ne!(new_adm, old_adm);
        assert_eq!(
            std::fs::read_to_string(dir.join("secret-token.txt"))
                .unwrap()
                .trim(),
            new_mcp
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("admin-token.txt"))
                .unwrap()
                .trim(),
            new_adm
        );
        assert!(state.scrubber_snapshot().detect_secret_reason(&new_mcp).is_some());
        assert!(
            state
                .executor
                .scrubber_snapshot()
                .detect_secret_reason(&new_adm)
                .is_some()
        );

        // Replace admin-token.txt with a directory so atomic_write_text fails and rolls back
        std::fs::remove_file(dir.join("admin-token.txt")).unwrap();
        std::fs::create_dir_all(dir.join("admin-token.txt")).unwrap();
        assert!(state.rotate_tokens_emergency().is_err());
        assert_eq!(state.mcp_token.read().unwrap().as_str(), new_mcp);
        assert_eq!(state.admin_token.read().unwrap().as_str(), new_adm);
        assert_eq!(
            std::fs::read_to_string(dir.join("secret-token.txt"))
                .unwrap()
                .trim(),
            new_mcp
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_poison_safe_lock_helpers_do_not_panic() {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "omni_state_poison_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let state = AppState::build(dir.clone(), OmniConfig::default()).unwrap();
        let st_clone = Arc::clone(&state);
        let _ = std::thread::spawn(move || {
            let _g = st_clone.config.write().unwrap();
            panic!("intentional lock poison");
        })
        .join();

        assert_eq!(state.config_snapshot().gateway.port, 8081);
        assert!(!state.admin_token_value().is_empty());
        assert!(!state.mcp_token_value().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
