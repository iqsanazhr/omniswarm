use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::Path;

use regex::Regex;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const CONFIG_SCHEMA_VERSION: u32 = 3;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("admin.host must stay 127.0.0.1, got '{0}'")]
    InvalidAdminHost(String),
    #[error("port collision on port {0} across enabled services")]
    PortCollision(u16),
    #[error("tunnel.https_port must be 443, 8443, or 10000, got {0}")]
    InvalidHttpsPort(u16),
    #[error("tunnel.expose must be 'private' or 'public', got '{0}'")]
    InvalidTunnelExpose(String),
    #[error("tunnel.mode must be 'tailscale', 'cloudflare', 'ngrok', or 'none', got '{0}'")]
    InvalidTunnelMode(String),
    #[error("server.mcp_exposure_mode must be 'compact', 'curated', or 'full', got '{0}'")]
    InvalidMcpExposureMode(String),
    #[error(
        "gateway.routing_strategy must be 'priority_failover', 'round_robin', or 'pinned', got '{0}'"
    )]
    InvalidRoutingStrategy(String),
    #[error("invalid command_denylist_regex '{pattern}': {source}")]
    InvalidDenylistRegex {
        pattern: String,
        source: regex::Error,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyAction {
    Allow,
    Ask,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeMode {
    Full,
    Project,
    App,
    Combined,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CustomProviderConfig {
    pub id: String,
    pub name: String,
    pub base_url: String,
    pub api_key: String,
    pub wire_api: String,
    pub enabled: bool,
    pub models: Vec<String>,
    pub scanned_models: Vec<String>,
}

impl Default for CustomProviderConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            base_url: String::new(),
            api_key: String::new(),
            wire_api: "auto".to_owned(),
            enabled: true,
            models: Vec::new(),
            scanned_models: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GatewayConfig {
    pub host: String,
    pub port: u16,
    pub default_model: String,
    pub gemini_bl: String,
    pub retry_attempts: u32,
    pub retry_delay_sec: u64,
    pub request_timeout_sec: u64,
    pub temporary_chats: bool,
    pub stateful_sessions: bool,
    pub fingerprint_jitter_ms: u64,
    pub api_keys: Vec<String>,
    pub auth_user: Option<String>,
    pub xsrf_token: Option<String>,
    pub cookie_file: Option<String>,
    pub routing_strategy: String,
    pub pinned_account_id: Option<String>,
    pub health_check_interval_min: u64,
    pub usage_retention_days: u64,
    pub default_max_concurrency: usize,
    pub allow_unauthenticated_localhost: bool,
    pub custom_providers: Vec<CustomProviderConfig>,
    /// Prefer OXYGEN WebChannel (`FEATURE_MODE_REMY`, non-task) first for Chat Mode
    /// to eliminate the 18s GGRAPH stall penalty while keeping full Medium/High thinking.
    pub oxygen_first_chat: bool,
    /// Disable consumer chat memory (`RETRIEVAL_MODE_DISABLED`) & SIAN personal context on gateway turns.
    pub disable_consumer_memory: bool,
    /// Interface locale sent in WebChannel & 525001261-bin headers ("en" recommended for coding agents).
    pub interface_locale: String,
    /// Optional Gemini Web Gem (`botId`) to provide server-side system instruction authority.
    pub coding_gem_id: Option<String>,
    /// Optional flag to send `disableTools: true` on gateway turns when client supplies its own tools.
    pub disable_builtin_tools: bool,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: 8081,
            default_model: "gemini-3.6-flash".to_owned(),
            gemini_bl: "boq_gemini-web-uiserver_20261209.08_p0".to_owned(),
            retry_attempts: 3,
            retry_delay_sec: 2,
            request_timeout_sec: 180,
            temporary_chats: false,
            stateful_sessions: true,
            fingerprint_jitter_ms: 0,
            api_keys: Vec::new(),
            auth_user: None,
            xsrf_token: None,
            cookie_file: None,
            routing_strategy: "priority_failover".to_owned(),
            pinned_account_id: None,
            health_check_interval_min: 45,
            usage_retention_days: 30,
            default_max_concurrency: 2,
            allow_unauthenticated_localhost: false,
            custom_providers: Vec::new(),
            oxygen_first_chat: true,
            disable_consumer_memory: true,
            interface_locale: "en".to_owned(),
            coding_gem_id: None,
            disable_builtin_tools: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub stateless_http: bool,
    pub sync_command_soft_timeout: u64,
    pub max_concurrent_jobs: usize,
    pub max_output_chars: usize,
    pub max_write_bytes: usize,
    pub read_cache_max_bytes: usize,
    pub worker_threads: usize,
    pub mcp_exposure_mode: String,
    pub mcp_always_allow_hints: bool,
    pub mcp_allow_legacy_query_master_token: bool,
    pub mcp_allowed_origins: Vec<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            host: "127.0.0.1".to_owned(),
            port: 8767,
            stateless_http: true,
            sync_command_soft_timeout: 12,
            max_concurrent_jobs: 8,
            max_output_chars: 50_000,
            max_write_bytes: 10_485_760,
            read_cache_max_bytes: 4_194_304,
            worker_threads: 2,
            mcp_exposure_mode: "compact".to_owned(),
            mcp_always_allow_hints: false,
            mcp_allow_legacy_query_master_token: false,
            mcp_allowed_origins: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AdminConfig {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub session_minutes: u64,
    pub totp: bool,
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            host: "127.0.0.1".to_owned(),
            port: 8768,
            session_minutes: 120,
            totp: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TunnelConfig {
    pub mode: String,
    pub target_port: u16,
    pub expose: String,
    pub https_port: u16,
    pub force_overwrite: bool,
    pub tunnel_idle_timeout_minutes: u64,
}

impl Default for TunnelConfig {
    fn default() -> Self {
        Self {
            mode: "tailscale".to_owned(),
            target_port: 8767,
            expose: "private".to_owned(),
            https_port: 443,
            force_overwrite: false,
            tunnel_idle_timeout_minutes: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimitConfig {
    pub per_minute: usize,
    pub per_hour: usize,
    pub per_day: usize,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            per_minute: 60,
            per_hour: 300,
            per_day: 2000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AccessScopeConfig {
    pub mode: ScopeMode,
    pub allowed_projects: Vec<String>,
    pub allowed_apps: Vec<String>,
    pub restrict_global_gui: bool,
}

impl Default for AccessScopeConfig {
    fn default() -> Self {
        Self {
            mode: ScopeMode::Project,
            allowed_projects: Vec::new(),
            allowed_apps: Vec::new(),
            restrict_global_gui: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    pub default_policy: PolicyAction,
    pub tool_policy: BTreeMap<String, PolicyAction>,
    pub path_allowlist: Vec<String>,
    pub path_denylist: Vec<String>,
    pub command_denylist_regex: Vec<String>,
    pub rate_limit: RateLimitConfig,
    pub require_approval: bool,
    pub approval_timeout_seconds: u64,
    pub undo_enabled: bool,
    pub undo_max_snapshots: usize,
    pub access_scope: AccessScopeConfig,
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            default_policy: PolicyAction::Deny,
            tool_policy: BTreeMap::new(),
            path_allowlist: Vec::new(),
            path_denylist: vec![
                "C:\\Windows".to_owned(),
                "C:\\Program Files".to_owned(),
                "/etc".to_owned(),
                "/usr".to_owned(),
            ],
            command_denylist_regex: vec![
                r"(?i)\brm\s+-rf\s+[/\\]".to_owned(),
                r"(?i)\bformat\s+[a-z]:".to_owned(),
                r"(?i)\bmkfs\b".to_owned(),
                r"(?i)\bshutdown\b".to_owned(),
            ],
            rate_limit: RateLimitConfig::default(),
            require_approval: true,
            approval_timeout_seconds: 8,
            undo_enabled: true,
            undo_max_snapshots: 20,
            access_scope: AccessScopeConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SkillsConfig {
    pub enabled: bool,
    pub max_skill_bytes: usize,
    pub default_trust_tier: String,
    pub extra_roots: Vec<String>,
    pub pinned: Vec<String>,
    pub enabled_plugin_rules: Vec<String>,
}

impl Default for SkillsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_skill_bytes: 24_576,
            default_trust_tier: "sandboxed".to_owned(),
            extra_roots: Vec::new(),
            pinned: Vec::new(),
            enabled_plugin_rules: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct FeaturesConfig {
    pub dynamic_tool_search: bool,
    pub output_compaction_threshold_bytes: usize,
    pub obsidian_vault_dir: String,
    pub template_placeholders: BTreeMap<String, String>,
    pub telegram_enabled: bool,
    pub tray_enabled: bool,
    pub cdp_browser_enabled: bool,
}

impl Default for FeaturesConfig {
    fn default() -> Self {
        Self {
            dynamic_tool_search: true,
            output_compaction_threshold_bytes: 8192,
            obsidian_vault_dir: String::new(),
            template_placeholders: BTreeMap::new(),
            telegram_enabled: false,
            tray_enabled: false,
            cdp_browser_enabled: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OmniConfig {
    pub version: u32,
    pub gateway: GatewayConfig,
    pub server: ServerConfig,
    pub admin: AdminConfig,
    pub tunnel: TunnelConfig,
    pub security: SecurityConfig,
    pub skills: SkillsConfig,
    pub features: FeaturesConfig,
}

impl Default for OmniConfig {
    fn default() -> Self {
        Self {
            version: CONFIG_SCHEMA_VERSION,
            gateway: GatewayConfig::default(),
            server: ServerConfig::default(),
            admin: AdminConfig::default(),
            tunnel: TunnelConfig::default(),
            security: SecurityConfig::default(),
            skills: SkillsConfig::default(),
            features: FeaturesConfig::default(),
        }
    }
}

impl OmniConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.admin.host != "127.0.0.1" {
            return Err(ConfigError::InvalidAdminHost(self.admin.host.clone()));
        }

        let mut ports = HashSet::new();
        ports.insert(self.gateway.port);
        if !ports.insert(self.server.port) {
            return Err(ConfigError::PortCollision(self.server.port));
        }
        if self.admin.enabled && !ports.insert(self.admin.port) {
            return Err(ConfigError::PortCollision(self.admin.port));
        }

        if !matches!(self.tunnel.https_port, 443 | 8443 | 10000) {
            return Err(ConfigError::InvalidHttpsPort(self.tunnel.https_port));
        }
        if !matches!(self.tunnel.expose.as_str(), "private" | "public") {
            return Err(ConfigError::InvalidTunnelExpose(self.tunnel.expose.clone()));
        }
        if !matches!(
            self.tunnel.mode.as_str(),
            "tailscale" | "cloudflare" | "ngrok" | "none"
        ) {
            return Err(ConfigError::InvalidTunnelMode(self.tunnel.mode.clone()));
        }
        if !matches!(
            self.server.mcp_exposure_mode.as_str(),
            "compact" | "curated" | "full"
        ) {
            return Err(ConfigError::InvalidMcpExposureMode(
                self.server.mcp_exposure_mode.clone(),
            ));
        }
        if !matches!(
            self.gateway.routing_strategy.as_str(),
            "priority_failover" | "round_robin" | "pinned"
        ) {
            return Err(ConfigError::InvalidRoutingStrategy(
                self.gateway.routing_strategy.clone(),
            ));
        }

        for pat in &self.security.command_denylist_regex {
            let trimmed = pat.trim();
            if trimmed.is_empty() {
                continue;
            }
            Regex::new(trimmed).map_err(|source| ConfigError::InvalidDenylistRegex {
                pattern: trimmed.to_owned(),
                source,
            })?;
        }

        Ok(())
    }

    pub fn load_or_safe_recovery(path: &Path) -> (Self, Option<String>) {
        if !path.exists() {
            return (Self::default(), None);
        }
        let raw = match fs::read_to_string(path) {
            Ok(s) => s,
            Err(e) => {
                return (
                    Self::default(),
                    Some(format!("config read failed ({e}); using safe defaults")),
                );
            }
        };
        let raw_clean = raw.trim_start_matches('\u{feff}');
        let user_val: serde_json::Value = match serde_json::from_str(raw_clean) {
            Ok(v) => v,
            Err(e) => {
                return (
                    Self::default(),
                    Some(format!("corrupt config JSON ({e}); safe recovery applied")),
                );
            }
        };

        let mut merged = serde_json::to_value(Self::default()).expect("default config serializes");
        deep_merge(&mut merged, &user_val);

        match serde_json::from_value::<Self>(merged) {
            Ok(cfg) => match cfg.validate() {
                Ok(()) => (cfg, None),
                Err(e) => (
                    Self::default(),
                    Some(format!("invalid config ({e}); safe recovery applied")),
                ),
            },
            Err(e) => (
                Self::default(),
                Some(format!("config decode failed ({e}); safe recovery applied")),
            ),
        }
    }
}

fn deep_merge(base: &mut serde_json::Value, overlay: &serde_json::Value) {
    match (base, overlay) {
        (serde_json::Value::Object(base_map), serde_json::Value::Object(over_map)) => {
            for (k, v) in over_map {
                match base_map.get_mut(k) {
                    Some(existing) => deep_merge(existing, v),
                    None => {
                        base_map.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        (base_slot, over_val) => {
            *base_slot = over_val.clone();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config_is_fail_closed_and_valid() {
        let cfg = OmniConfig::default();
        assert_eq!(cfg.version, 3);
        assert_eq!(cfg.security.default_policy, PolicyAction::Deny);
        assert_eq!(cfg.security.access_scope.mode, ScopeMode::Project);
        assert!(cfg.security.access_scope.allowed_projects.is_empty());
        assert_eq!(cfg.tunnel.expose, "private");
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn test_config_rejects_port_collision_and_non_loopback_admin() {
        let mut cfg = OmniConfig::default();
        cfg.admin.host = "0.0.0.0".to_owned();
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::InvalidAdminHost(_))
        ));

        let mut cfg2 = OmniConfig::default();
        cfg2.admin.port = cfg2.server.port;
        assert!(matches!(
            cfg2.validate(),
            Err(ConfigError::PortCollision(8767))
        ));

        let mut cfg3 = OmniConfig::default();
        cfg3.tunnel.https_port = 8080;
        assert!(matches!(
            cfg3.validate(),
            Err(ConfigError::InvalidHttpsPort(8080))
        ));
    }

    #[test]
    fn test_corrupt_json_triggers_safe_recovery_and_partial_deep_merge() {
        let mut tmp = std::env::temp_dir();
        tmp.push(format!("omni_cfg_test_{}.json", std::process::id()));

        fs::write(&tmp, "{not valid json").expect("write corrupt");
        let (cfg, warn) = OmniConfig::load_or_safe_recovery(&tmp);
        assert!(warn.is_some());
        assert_eq!(cfg.security.default_policy, PolicyAction::Deny);

        fs::write(&tmp, r#"{"gateway":{"port":9090}}"#).expect("write partial");
        let (cfg2, warn2) = OmniConfig::load_or_safe_recovery(&tmp);
        assert!(warn2.is_none());
        assert_eq!(cfg2.gateway.port, 9090);
        assert_eq!(cfg2.server.port, 8767);
        assert_eq!(cfg2.security.default_policy, PolicyAction::Deny);

        let _ = fs::remove_file(&tmp);
    }

    #[test]
    fn test_config_validates_routing_strategy() {
        let mut cfg = OmniConfig::default();
        assert_eq!(cfg.gateway.routing_strategy, "priority_failover");
        assert!(cfg.validate().is_ok());

        cfg.gateway.routing_strategy = "round_robin".to_owned();
        assert!(cfg.validate().is_ok());

        cfg.gateway.routing_strategy = "pinned".to_owned();
        assert!(cfg.validate().is_ok());

        cfg.gateway.routing_strategy = "invalid_mode".to_owned();
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::InvalidRoutingStrategy(_))
        ));
    }

    #[test]
    fn test_load_or_safe_recovery_strips_utf8_bom() {
        let dir = std::env::temp_dir().join(format!(
            "omni_cfg_bom_{}",
            uuid::Uuid::new_v4().simple()
        ));
        let _ = fs::create_dir_all(&dir);
        let cfg_path = dir.join("config.json");
        let bom_json = "\u{feff}{\"security\":{\"access_scope\":{\"mode\":\"full\"}},\"tunnel\":{\"tunnel_idle_timeout_minutes\":15},\"server\":{\"mcp_allow_legacy_query_master_token\":true}}";
        fs::write(&cfg_path, bom_json.as_bytes()).expect("write bom config");

        let (cfg, warn) = OmniConfig::load_or_safe_recovery(&cfg_path);
        assert!(warn.is_none(), "expected no warning, got {warn:?}");
        assert_eq!(cfg.security.access_scope.mode, ScopeMode::Full);
        assert_eq!(cfg.tunnel.tunnel_idle_timeout_minutes, 15);
        assert!(cfg.server.mcp_allow_legacy_query_master_token);

        let _ = fs::remove_dir_all(&dir);
    }
}
