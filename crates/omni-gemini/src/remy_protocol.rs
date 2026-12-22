//! Protocol specification and payload builders for Gemini Web's **Task** tab
//! (`FEATURE_MODE_REMY` over Google WebChannel `executeGraphqlStream`, `VER=8`, `CVER=22`).
//!
//! Captured sequence (no secrets stored here):
//! 1. `POST /v1/executeGraphqlStream?VER=8&CVER=22&X-HTTP-Session-Id=gsessionid` (`count=0`)
//!    with WebChannel headers (`x-goog-ext-525001261-bin`, `x-goog-ext-525005358-bin`,
//!    `x-goog-ext-73010989-bin: CAA=`) to establish `gsessionid` and `SID`.
//! 2. `GET /v1/executeGraphqlStream?gsessionid=...&SID=...&AID=0&CI=0&TYPE=xmlhttp`
//!    long-poll receive backchannel.
//! 3. `POST` (`count=1`, `ofs=0`, `req0___data__`): `sessionStart` payload with
//!    `isAgentChat: true`, `userSelectedFeatureMode: "FEATURE_MODE_REMY"`, and live
//!    per-session `botguardResponse` / `botguardSalt`.
//! 4. `POST` (`count=1`, `ofs=1`, `req0___data__`): `start` subscription payload with
//!    `persistedQueryId`, `operationName: "graphqlSubscriptionChatTransportSubscription"`,
//!    and `variablesJson` carrying the prompt plus live `botguardResponse` / `botguardSalt`.

use serde_json::{Value, json};
use uuid::Uuid;

use crate::models::ResolvedModel;
use crate::protocol::ConversationCursor;

pub const REMY_STREAM_ENDPOINT: &str =
    "https://geminiweb-pa.clients6.google.com/v1/executeGraphqlStream";
pub const REMY_WEBCHANNEL_VER: &str = "8";
pub const REMY_WEBCHANNEL_CVER: &str = "22";
pub const REMY_FEATURE_MODE: &str = "FEATURE_MODE_REMY";
pub const REMY_INTERACTION_MODE: &str = "BARD_INTERACTION_MODE_CLASSIC";
pub const REMY_SUBSCRIPTION_OP: &str = "graphqlSubscriptionChatTransportSubscription";
pub const REMY_DEFAULT_PERSISTED_QUERY_ID: &str =
    "2/WlDwdNFhy/DgMRKj1eT1RjHBBNKQqOyl7NHSLhXlbuU=";

/// Live browser-generated attestation values required by `executeGraphqlStream`.
/// These must be supplied by a live `gemini.google.com` tab (e.g. via Chrome Extension Relay)
/// and are never stored on disk.
#[derive(Debug, Clone, Default)]
pub struct RemyAttestation {
    pub botguard_response: String,
    pub botguard_salt: String,
}

fn client_capabilities() -> Value {
    json!([
        "AST",
        "SIMPLIFIED_CONVERSATION_TURN_CONTRACT",
        "MULTI_MODE_PICKER",
        "IN_CHAT_PROMO_INLINE",
        "IN_CHAT_PROMO_OVERLAY",
        "IN_CHAT_PROMO_MODAL",
        "REMY_CONFIRMATION_BOOKING_CARD"
    ])
}

fn make_turn_id() -> String {
    let doc = Uuid::new_v4();
    let attempt = Uuid::new_v4();
    format!("client:chat:[\"document-{doc}\",\"attempt\",\"{attempt}\",\"1\"]")
}

fn build_request_object(
    prompt: &str,
    model: &ResolvedModel,
    locale: &str,
    cursor: Option<&ConversationCursor>,
    turn_id: &str,
    attestation: &RemyAttestation,
) -> Value {
    let mut req = json!({
        "interfaceLocale": { "languageCode": locale },
        "enableTokenStreaming": true,
        "disableQuiz": false,
        "clientCapabilities": client_capabilities(),
        "requestedModeCategory": model.mode_category_name,
        "requestedThinkingLevel": model.thinking_level_name,
        "smartModelSelectionEnabled": true,
        "memoryOptions": { "retrievalMode": "RETRIEVAL_MODE_ENABLED" },
        "isPersonalContextDisabled": false,
        "clientTheme": "CLIENT_THEME_LIGHT",
        "uiProperties": { "darkModeEnabled": false },
        "query": { "text": prompt, "isZeroStatePrompt": false },
        "isAgentChat": true,
        "userSelectedFeatureMode": REMY_FEATURE_MODE,
        "clientTurnId": turn_id,
        "deviceContext": {
            "supportedClientCapabilities": ["CAPABILITY_REMY_PASSWORD_SHARING"]
        }
    });
    if let Some(ref mid) = model.bard_mode_id
        && !mid.trim().is_empty()
    {
        req["requestedModeId"] = json!(mid.trim());
    }
    if let Some(c) = cursor
        && !c.conversation_id.trim().is_empty()
    {
        req["conversationContinuationIdentifiers"] = json!({
            "conversationId": c.conversation_id.trim()
        });
    }
    if !attestation.botguard_response.is_empty() {
        req["botguardResponse"] = json!(attestation.botguard_response);
    }
    if !attestation.botguard_salt.is_empty() {
        req["botguardSalt"] = json!(attestation.botguard_salt);
    }
    req
}

/// Builds `req0___data__` for the WebChannel `sessionStart` frame (`ofs=0`).
pub fn build_remy_session_start_payload(
    model: &ResolvedModel,
    locale: &str,
    cursor: Option<&ConversationCursor>,
    attestation: &RemyAttestation,
) -> Value {
    let turn_id = make_turn_id();
    let req_template = build_request_object("", model, locale, cursor, &turn_id, attestation);
    let mut client_meta = json!({
        "locale": locale,
        "requestSource": 1,
        "turnId": turn_id
    });
    if let Some(ref mid) = model.bard_mode_id
        && !mid.trim().is_empty()
    {
        client_meta["modeId"] = json!(mid.trim());
    }
    json!({
        "sessionRequest": {
            "initialRequest": {
                "clientSessionTimeUsec": "0",
                "clientMetadata": client_meta,
                "sessionStart": {
                    "bard": {
                        "requestTemplate": req_template,
                        "interactionMode": REMY_INTERACTION_MODE
                    }
                }
            }
        }
    })
}

/// Builds `req0___data__` for the WebChannel `start` subscription frame (`ofs=1`).
pub fn build_remy_subscription_start_payload(
    prompt: &str,
    model: &ResolvedModel,
    locale: &str,
    cursor: Option<&ConversationCursor>,
    attestation: &RemyAttestation,
    subscription_id: &str,
    persisted_query_id: Option<&str>,
) -> Value {
    let turn_id = make_turn_id();
    let req = build_request_object(prompt, model, locale, cursor, &turn_id, attestation);
    let variables = json!({
        "input": {
            "request": req,
            "isAgentDirectMessage": false,
            "includeClientMutatingOps": false,
            "includeTurnDebugInfo": false,
            "includeDebugResponseProtos": false
        }
    });
    let variables_json = serde_json::to_string(&variables).unwrap_or_else(|_| "{}".to_owned());
    let pqid = persisted_query_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(REMY_DEFAULT_PERSISTED_QUERY_ID);
    json!({
        "start": {
            "subscriptionId": subscription_id,
            "persistedQueryId": pqid,
            "operationName": REMY_SUBSCRIPTION_OP,
            "variablesJson": variables_json
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::resolve_model;

    #[test]
    fn test_remy_payload_builders() {
        let model = resolve_model("gemini-4-neon-task", "gemini-4-neon").unwrap();
        assert!(model.task_mode);
        let att = RemyAttestation {
            botguard_response: "bg_resp".to_owned(),
            botguard_salt: "bg_salt".to_owned(),
        };

        let s = build_remy_session_start_payload(&model, "id", None, &att);
        let tmpl = s
            .pointer("/sessionRequest/initialRequest/sessionStart/bard/requestTemplate")
            .unwrap();
        assert_eq!(tmpl["isAgentChat"], true);
        assert_eq!(tmpl["userSelectedFeatureMode"], REMY_FEATURE_MODE);
        assert_eq!(tmpl["botguardSalt"], "bg_salt");

        let sub = build_remy_subscription_start_payload("halo", &model, "id", None, &att, "1", None);
        assert_eq!(sub["start"]["operationName"], REMY_SUBSCRIPTION_OP);
        assert_eq!(
            sub["start"]["persistedQueryId"],
            REMY_DEFAULT_PERSISTED_QUERY_ID
        );
        let vars: Value =
            serde_json::from_str(sub["start"]["variablesJson"].as_str().unwrap()).unwrap();
        assert_eq!(vars["input"]["request"]["query"]["text"], "halo");
        assert_eq!(
            vars["input"]["request"]["userSelectedFeatureMode"],
            REMY_FEATURE_MODE
        );
    }
}
