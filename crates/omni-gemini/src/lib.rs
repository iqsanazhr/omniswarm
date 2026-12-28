pub mod catalog;
pub mod cdp_renew;
pub mod cdp_transport;
pub mod cookies;
pub mod extension_relay;
pub mod graphql_chat;
pub mod header_525001261;
pub mod models;
pub mod multimodal;
pub mod protocol;
pub mod provider;
pub mod remy_protocol;
pub mod tools_codec;
pub mod types;
pub mod web_providers;

pub use catalog::{
    AccountCatalog, AccountModel, CATALOG_TTL_SECS, DEFAULT_BOOTSTRAP_QUERY_SIG,
    DEFAULT_USAGE_QUERY_SIG, ModelCatalogStore, RealtimeUsageQuota, ThinkingOption,
    USAGE_QUOTA_TTL_SECS, discover_bootstrap_query_signature, discover_usage_query_signature,
    fetch_account_catalog, fetch_account_usage_quota, parse_usage_quota_payload,
    parse_viewer_status,
};
pub use cdp_renew::{
    CdpCookie, CdpRenewalManager, DEFAULT_CDP_FAILURE_COOLDOWN_SECS,
    DEFAULT_CDP_HEADLESS_TIMEOUT_SECS, RenewedCookies, extract_google_cookie_string,
    find_chromium_binary, parse_devtools_active_port, sanitize_profile_id,
};
pub use cdp_transport::{
    DEFAULT_NATIVE_PROFILE_ID, NativeBrowserEngine, NativeCatalogSyncResult, NativeEngineStats,
    NativeJobGuard, NativeStreamRequest, NativeWebChannelRequest, WebChannelStreamParser,
};
pub use cookies::{
    AccountLease, AccountPool, AccountSession, PageTokens, RoutingStrategy, compute_cookie_hash,
    compute_initials, extract_cookie_value, extract_sapisid, extract_sapisid_variants,
    make_google_auth_header, make_google_auth_header_webchannel, make_sapisidhash,
    merge_set_cookie_headers, rotate_google_cookies, sanitize_gemini_cookie_str,
};
pub use extension_relay::{
    ExtensionRelayHub, RelayChunkEvent, RelayClientGuard, RelayJobGuard, RelayJobRequest,
};
pub use graphql_chat::{
    DEFAULT_CHAT_SUB_SIG, GraphqlChatOutput, GraphqlChatParsed, ResolvedTelemetry,
    discover_chat_sub_signature, execute_graphql_chat, execute_graphql_chat_detailed,
    fetch_graphql_xsrf_token, is_canned_gemini_error, is_tool_refusal_response,
    parse_graphql_chat_frames, parse_graphql_chat_frames_detailed,
};
pub use header_525001261::BardAppMetadata;
pub use models::{
    MODELS, ModelDef, ModelError, ResolvedModel, is_image_model, mode_id_to_category_name,
    resolve_model, resolve_model_with_catalog, split_model_and_effort_suffix,
    think_mode_to_level_name,
};
pub use multimodal::{
    DownloadedImage, WebChannelAttachment, detect_file_mime, detect_image_mime,
    download_generated_image, lookup_webchannel_attachment, parse_page_tokens_from_html,
    record_uploaded_attachment_metadata, resolve_image_input, upload_file_scotty,
    upload_image_scotty,
};
pub use protocol::{
    ConversationCursor, GeminiError, WrbStreamParser, clean_text, compute_incremental_delta,
    extract_response_text, safe_stream_prefix_len, unwrap_google_search_custom_urls,
};
pub use types::{ConfirmationCard, GeneratedImage};
pub use web_providers::{
    ClaudeWireRequest, MuseWireRequest, OpenAiWireRequest, WebProviderEngine, WebProviderKind,
    WebProviderSyncResult,
};
pub use remy_protocol::{
    REMY_DEFAULT_PERSISTED_QUERY_ID, REMY_FEATURE_MODE, REMY_INTERACTION_MODE,
    REMY_STREAM_ENDPOINT, REMY_SUBSCRIPTION_OP, REMY_WEBCHANNEL_CVER, REMY_WEBCHANNEL_VER,
    RemyAttestation, build_remy_session_start_payload, build_remy_subscription_start_payload,
};
pub use provider::{
    CookiePersistHook, GeminiOfficialConfig, GeminiWebClient, GeneratedResponse,
    GenerationRequest, OpenAiCompatConfig, ProviderBackend, ProviderRouter, StreamEvent,
    UsageEventHook, UsageEventRecord, WebChannelPolicy,
};
pub use tools_codec::{
    AnthropicPromptPayload, ImageInput, NonceStreamingToolParser, StreamingToolFilter, ToolCall,
    ToolChoice, ToolDef, anthropic_messages_to_prompt, build_drift_recovery_prompt,
    detect_tool_drift, estimate_tokens_local, format_compact_tool_signatures, generate_tool_nonce,
    google_contents_to_prompt, has_scrubbed_invalid_url, map_reasoning_effort_to_suffix,
    messages_to_prompt,
    messages_to_prompt_with_nonce, parse_google_function_calls, parse_nonce_tool_calls,
    parse_tool_calls, response_format_instruction, strip_builtin_code_exec_tail,
    strip_echoed_transcript_blocks, unwrap_json_response,
};

pub fn ready() -> bool {
    true
}
