use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_BOOTSTRAP_QUERY_SIG: &str = "2/RSomLNUWum19Z2sn6Uzb1xQLCQYBfa4uN4c4q51Aj+w=";
pub const DEFAULT_USAGE_QUERY_SIG: &str = "2/5lDNmBrHIZkSoin7wYb4bP/STTnKMgWgTsrorauoKeg=";
pub const CATALOG_TTL_SECS: u64 = 1800;
pub const USAGE_QUOTA_TTL_SECS: u64 = 45;

#[derive(Debug, Error)]
pub enum GeminiError {
    #[error("Gemini upstream rejected request: BardErrorInfo [{0}]")]
    BardError(String),
    #[error("HTTP error {status}: {body}")]
    Http { status: u16, body: String },
    #[error("transport error: {0}")]
    Transport(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
}

#[derive(Debug, Clone, Default)]
pub struct PageTokens {
    pub xsrf_token: Option<String>,
    pub gemini_bl: Option<String>,
    pub push_id: Option<String>,
    pub pctx: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RealtimeUsageQuota {
    pub subscription_tier: Option<String>,
    pub five_hourly_pct: Option<u32>,
    pub five_hourly_remaining: Option<String>,
    pub five_hourly_resets_at: Option<String>,
    pub weekly_pct: Option<u32>,
    pub weekly_remaining: Option<String>,
    pub weekly_resets_at: Option<String>,
    pub synced_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl RealtimeUsageQuota {
    pub fn is_stale(&self, now_secs: u64) -> bool {
        self.synced_at == 0 || now_secs.saturating_sub(self.synced_at) >= USAGE_QUOTA_TTL_SECS
    }

    pub fn max_pct(&self) -> Option<u32> {
        match (self.five_hourly_pct, self.weekly_pct) {
            (Some(h), Some(w)) => Some(h.max(w)),
            (Some(h), None) => Some(h),
            (None, Some(w)) => Some(w),
            (None, None) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingOption {
    pub id: String,
    pub value: i64,
    pub label: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_variant_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountModel {
    pub id: String,
    pub display_name: String,
    pub mode_label: String,
    pub description: String,
    pub mode_id: i64,
    pub mode_category: String,
    pub default_think: i64,
    pub supports_thinking_level: bool,
    #[serde(default)]
    pub thinking_options: Vec<ThinkingOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bard_mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_variant_id: Option<String>,
    #[serde(default)]
    pub locked: bool,
    #[serde(default)]
    pub upsell: bool,
    #[serde(default = "default_true")]
    pub primary_web: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmationCard {
    pub header_text: String,
    pub body_text: String,
    pub details_text: String,
    pub allow_label: String,
    pub allow_query: String,
    pub deny_label: String,
    pub deny_query: String,
    pub conversation_id: String,
    pub request_id: String,
    pub response_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountCatalog {
    pub tier: String,
    pub authenticated: bool,
    pub source: String,
    pub synced_at: u64,
    pub query_signature: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gemini_bl: Option<String>,
    #[serde(default)]
    pub available_models: Vec<AccountModel>,
    #[serde(default)]
    pub locked_models: Vec<AccountModel>,
    #[serde(default)]
    pub schema_warnings: Vec<String>,
}

impl AccountCatalog {
    pub fn minimal_fallback() -> Self {
        Self {
            tier: "fallback".to_owned(),
            authenticated: false,
            source: "fallback".to_owned(),
            synced_at: 0,
            query_signature: DEFAULT_BOOTSTRAP_QUERY_SIG.to_owned(),
            gemini_bl: None,
            available_models: vec![minimal_auto_model()],
            locked_models: Vec::new(),
            schema_warnings: Vec::new(),
        }
    }

    pub fn is_stale(&self, now_secs: u64) -> bool {
        self.synced_at == 0 || now_secs.saturating_sub(self.synced_at) >= CATALOG_TTL_SECS
    }

    pub fn best_default_model(&self, preferred: &str) -> String {
        let pref_norm = preferred.trim().to_ascii_lowercase();
        if !pref_norm.is_empty()
            && let Some(m) = self
                .available_models
                .iter()
                .find(|m| !m.locked && m.id.eq_ignore_ascii_case(&pref_norm))
        {
            return m.id.clone();
        }
        for candidate in ["gemini-4-neon", "gemini-4-hydrogen", "gemini-auto"] {
            if let Some(m) = self
                .available_models
                .iter()
                .find(|m| !m.locked && m.id == candidate)
            {
                return m.id.clone();
            }
        }
        self.available_models
            .iter()
            .find(|m| !m.locked)
            .map(|m| m.id.clone())
            .unwrap_or_else(|| "gemini-auto".to_owned())
    }
}

pub fn minimal_auto_model() -> AccountModel {
    AccountModel {
        id: "gemini-auto".to_owned(),
        display_name: "Auto".to_owned(),
        mode_label: "Adapts to your needs".to_owned(),
        description: "Adapts to your needs".to_owned(),
        mode_id: 4,
        mode_category: "MODE_CATEGORY_AUTO".to_owned(),
        default_think: 1,
        supports_thinking_level: false,
        thinking_options: Vec::new(),
        bard_mode_id: None,
        mode_variant_id: None,
        locked: false,
        upsell: false,
        primary_web: true,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedImage {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}
