use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use crate::agent_loop::run_local_agent_loop;
use crate::state::AppState;

pub fn spawn_telegram_bridge(state: Arc<AppState>, bot_token: String, allowed_chat_ids: Vec<i64>) {
    if bot_token.trim().is_empty() || allowed_chat_ids.is_empty() {
        return;
    }

    tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(35))
            .pool_max_idle_per_host(1)
            .pool_idle_timeout(Duration::from_secs(45))
            .build()
            .expect("telegram client");
        let base_url = format!("https://api.telegram.org/bot{bot_token}");
        let mut offset: i64 = 0;

        loop {
            let poll_url = format!("{base_url}/getUpdates?timeout=25&offset={offset}");
            let Ok(resp) = client.get(&poll_url).send().await else {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            };
            let Ok(val) = resp.json::<Value>().await else {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            };
            let Some(updates) = val.get("result").and_then(Value::as_array) else {
                continue;
            };

            for upd in updates {
                if let Some(uid) = upd.get("update_id").and_then(Value::as_i64) {
                    offset = uid + 1;
                }

                // Inline Approve / Deny callback button
                if let Some(cb) = upd.get("callback_query") {
                    let chat_id = cb
                        .pointer("/message/chat/id")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    if !allowed_chat_ids.contains(&chat_id) {
                        continue;
                    }
                    let data = cb.get("data").and_then(Value::as_str).unwrap_or("");
                    if let Some((action, id)) = data.split_once(':') {
                        let approve = action == "approve";
                        let _ = state.decide_approval(id, approve, "telegram").await;
                        let _ = client
                            .post(format!("{base_url}/sendMessage"))
                            .json(&json!({
                                "chat_id": chat_id,
                                "text": format!("Approval {id}: {}", if approve { "APPROVED" } else { "DENIED" })
                            }))
                            .send()
                            .await;
                    }
                    continue;
                }

                let Some(msg) = upd.get("message") else {
                    continue;
                };
                let chat_id = msg.pointer("/chat/id").and_then(Value::as_i64).unwrap_or(0);
                if !allowed_chat_ids.contains(&chat_id) {
                    continue;
                }
                let text = msg.get("text").and_then(Value::as_str).unwrap_or("").trim();
                if text.is_empty() {
                    continue;
                }

                let reply = if text == "/status" {
                    format!("gemini-omni online · accounts={}", state.account_pool.len())
                } else {
                    match run_local_agent_loop(&state, "gemini-3.6-flash", text, 8).await {
                        Ok(r) => r.reply,
                        Err(e) => format!("Error: {e}"),
                    }
                };
                let _ = client
                    .post(format!("{base_url}/sendMessage"))
                    .json(&json!({
                        "chat_id": chat_id,
                        "text": reply.chars().take(3800).collect::<String>()
                    }))
                    .send()
                    .await;
            }
        }
    });
}
