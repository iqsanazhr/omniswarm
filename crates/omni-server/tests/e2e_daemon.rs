use std::path::PathBuf;
use std::sync::Arc;

use omni_core::config::OmniConfig;
use omni_gemini::{OpenAiCompatConfig, ProviderBackend, ProviderRouter};
use omni_server::admin::admin_router;
use omni_server::gateway::gateway_router;
use omni_server::mcp::mcp_router;
use omni_server::state::AppState;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_router(app: axum::Router) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await;
    });
    port
}

#[tokio::test]
async fn test_e2e_gateway_mcp_admin_and_local_agent_loop() {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("omni_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    let mut cfg = OmniConfig::default();
    cfg.gateway.api_keys = vec!["sk-omni-test".to_owned()];
    cfg.security.path_denylist.clear();

    let state = AppState::build(base.clone(), cfg).unwrap();

    // Mock OpenAI-compat provider for Mode C Local Agent Loop (2 turns: tool_call -> final text)
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_port = mock_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        for turn in 0..2 {
            if let Ok((mut s, _)) = mock_listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let _ = s.read(&mut buf).await;
                let content = if turn == 0 {
                    "```tool_call\n{\"name\": \"get_system_info\", \"arguments\": {}}\n```"
                } else {
                    "System info checked successfully."
                };
                let body = json!({"choices": [{"message": {"content": content}}]}).to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = s.write_all(resp.as_bytes()).await;
            }
        }
    });
    {
        let router = Arc::new(
            ProviderRouter::new(vec![ProviderBackend::OpenAiCompat(OpenAiCompatConfig {
                name: "mock".to_owned(),
                base_url: format!("http://127.0.0.1:{mock_port}/v1"),
                api_key: String::new(),
                default_model: "mock-1".to_owned(),
            })])
            .unwrap(),
        );
        *state.router.write().unwrap() = router;
    }

    let gw_port = spawn_router(gateway_router(Arc::clone(&state))).await;
    let mcp_port = spawn_router(mcp_router(Arc::clone(&state))).await;
    let adm_port = spawn_router(admin_router(Arc::clone(&state))).await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Gateway Auth + Models
    let unauth = client
        .get(format!("http://127.0.0.1:{gw_port}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let models_ok = client
        .get(format!("http://127.0.0.1:{gw_port}/v1/models"))
        .bearer_auth("sk-omni-test")
        .send()
        .await
        .unwrap();
    assert_eq!(models_ok.status(), reqwest::StatusCode::OK);

    // 2. MCP Health + GET /mcp 405 + tools/call
    let health = client
        .get(format!("http://127.0.0.1:{mcp_port}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK);

    for path in ["/logo.png", "/favicon.ico"] {
        let icon_resp = client
            .get(format!("http://127.0.0.1:{mcp_port}{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(icon_resp.status(), reqwest::StatusCode::OK);
        assert_eq!(
            icon_resp.headers().get("content-type").and_then(|v| v.to_str().ok()),
            Some("image/png")
        );
        let bytes = icon_resp.bytes().await.unwrap();
        assert!(bytes.starts_with(b"\x89PNG"));
    }

    let mcp_get = client
        .get(format!("http://127.0.0.1:{mcp_port}/mcp"))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_get.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

    let mcp_tok = state.mcp_token.read().unwrap().clone();
    let rpc = client
        .post(format!("http://127.0.0.1:{mcp_port}/{mcp_tok}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "get_system_info", "arguments": {}}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rpc.status(), reqwest::StatusCode::OK);
    let rpc_val: Value = rpc.json().await.unwrap();
    assert_eq!(rpc_val.pointer("/result/isError"), Some(&json!(false)));

    // 2b. MCP OPTIONS strict CORS preflight (FR-4.4) & SSE endpoint event
    let opt_no_origin = client
        .request(reqwest::Method::OPTIONS, format!("http://127.0.0.1:{mcp_port}/mcp"))
        .send()
        .await
        .unwrap();
    assert_eq!(opt_no_origin.status(), reqwest::StatusCode::NO_CONTENT);
    assert_eq!(opt_no_origin.headers().get("access-control-allow-origin"), None);

    let opt_loopback = client
        .request(reqwest::Method::OPTIONS, format!("http://127.0.0.1:{mcp_port}/mcp"))
        .header("origin", "http://127.0.0.1:8768")
        .send()
        .await
        .unwrap();
    assert_eq!(opt_loopback.status(), reqwest::StatusCode::NO_CONTENT);
    assert_eq!(
        opt_loopback
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("http://127.0.0.1:8768")
    );

    let opt_evil = client
        .request(reqwest::Method::OPTIONS, format!("http://127.0.0.1:{mcp_port}/mcp"))
        .header("origin", "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(opt_evil.status(), reqwest::StatusCode::FORBIDDEN);

    let mut sse_resp = client
        .get(format!("http://127.0.0.1:{mcp_port}/{mcp_tok}/sse"))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), reqwest::StatusCode::OK);
    let first_chunk = sse_resp.chunk().await.unwrap().unwrap();
    let sse_text = String::from_utf8_lossy(&first_chunk);
    assert!(sse_text.contains("event: endpoint"), "got SSE: {sse_text}");
    assert!(sse_text.contains(&format!("/{mcp_tok}/messages/")), "got SSE: {sse_text}");
    drop(sse_resp);

    // 2c. External MCP wildcard policy & preserved inputSchema in tools/list
    state.registry.register_external_tools(
        "demo",
        &[omni_core::tool_registry::ExternalToolInput {
            name: "ping".to_owned(),
            description: "Demo ping".to_owned(),
            read_only_hint: true,
            input_schema: Some(json!({"type": "object", "properties": {"target": {"type": "string"}}})),
            ..Default::default()
        }],
    );
    state
        .config
        .write()
        .unwrap()
        .security
        .tool_policy
        .insert("demo__*".to_owned(), omni_core::config::PolicyAction::Allow);
    // Default compact mode exposes 9 meta-tools + 1 Nano Banana generate_image tool
    let compact_list = client
        .post(format!("http://127.0.0.1:{mcp_port}/{mcp_tok}/mcp"))
        .json(&json!({"jsonrpc": "2.0", "id": 19, "method": "tools/list", "params": {}}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let compact_tools = compact_list
        .pointer("/result/tools")
        .and_then(Value::as_array)
        .unwrap();
    assert_eq!(compact_tools.len(), 10);
    assert!(
        compact_tools
            .iter()
            .any(|t| t.get("name").and_then(Value::as_str) == Some("generate_image"))
    );

    // Switch to full mode to verify external MCP wildcard policy & preserved inputSchema in tools/list
    state.config.write().unwrap().server.mcp_exposure_mode = "full".to_owned();
    let tools_list = client
        .post(format!("http://127.0.0.1:{mcp_port}/{mcp_tok}/mcp"))
        .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let demo_tool = tools_list
        .pointer("/result/tools")
        .and_then(Value::as_array)
        .unwrap()
        .iter()
        .find(|t| t.get("name").and_then(Value::as_str) == Some("demo__ping"))
        .expect("demo__ping in tools/list");
    assert_eq!(
        demo_tool.pointer("/inputSchema/properties/target/type"),
        Some(&json!("string"))
    );
    assert_eq!(
        demo_tool.pointer("/annotations/readOnlyHint"),
        Some(&json!(true))
    );
    assert_eq!(
        demo_tool.pointer("/annotations/destructiveHint"),
        Some(&json!(false))
    );

    let init_resp = client
        .post(format!("http://127.0.0.1:{mcp_port}/{mcp_tok}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "initialize",
            "params": {"protocolVersion": "2025-03-26"}
        }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        init_resp.pointer("/result/protocolVersion"),
        Some(&json!("2025-03-26"))
    );
    assert_eq!(
        init_resp.pointer("/result/serverInfo/icons/0/mimeType"),
        Some(&json!("image/png"))
    );

    let tools_arr = tools_list.pointer("/result/tools").and_then(Value::as_array).unwrap();
    let ls_tool = tools_arr.iter().find(|t| t.get("name").and_then(Value::as_str) == Some("list_directory")).unwrap();
    assert_eq!(ls_tool.pointer("/annotations/readOnlyHint"), Some(&json!(true)));
    assert_eq!(ls_tool.pointer("/annotations/destructiveHint"), Some(&json!(false)));
    let wf_tool = tools_arr.iter().find(|t| t.get("name").and_then(Value::as_str) == Some("write_file")).unwrap();
    assert_eq!(wf_tool.pointer("/annotations/readOnlyHint"), Some(&json!(false)));
    assert_eq!(wf_tool.pointer("/annotations/destructiveHint"), Some(&json!(false)));
    let dp_tool = tools_arr.iter().find(|t| t.get("name").and_then(Value::as_str) == Some("delete_path")).unwrap();
    assert_eq!(dp_tool.pointer("/annotations/destructiveHint"), Some(&json!(true)));

    // 3. Admin SPA + Login + CSRF + Cookie Pool + Local Agent Chat + Tunnel/Plugins + Logout Revocation
    let index_html = client
        .get(format!("http://127.0.0.1:{adm_port}/"))
        .send()
        .await
        .unwrap();
    assert_eq!(index_html.status(), reqwest::StatusCode::OK);
    assert!(index_html.text().await.unwrap().contains("Gemini Omni"));

    let adm_tok = state.admin_token.read().unwrap().clone();
    let login_http = client
        .post(format!("http://127.0.0.1:{adm_port}/api/login"))
        .json(&json!({"token": adm_tok}))
        .send()
        .await
        .unwrap();
    let set_cookie = login_http
        .headers()
        .get(reqwest::header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));
    let session_cookie = set_cookie.split(';').next().unwrap().to_owned();
    let login_resp: Value = login_http.json().await.unwrap();
    let csrf = login_resp["csrf_token"].as_str().unwrap().to_owned();

    // Missing CSRF must be rejected with 403
    let no_csrf = client
        .post(format!("http://127.0.0.1:{adm_port}/api/gateway/cookies"))
        .header(reqwest::header::COOKIE, &session_cookie)
        .json(&json!({"raw": "SID=1; SAPISID=abc"}))
        .send()
        .await
        .unwrap();
    assert_eq!(no_csrf.status(), reqwest::StatusCode::FORBIDDEN);

    // Valid CSRF updates cookie pool
    let ok_cookie = client
        .post(format!("http://127.0.0.1:{adm_port}/api/gateway/cookies"))
        .header(reqwest::header::COOKIE, &session_cookie)
        .header("X-CSRF-Token", &csrf)
        .json(&json!({"raw": "SID=1; SAPISID=abc"}))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_cookie.status(), reqwest::StatusCode::OK);
    assert_eq!(state.account_pool.len(), 1);

    // Local Autonomous Agent Loop via Admin Chat
    let chat_resp = client
        .post(format!("http://127.0.0.1:{adm_port}/api/agent/chat"))
        .header(reqwest::header::COOKIE, &session_cookie)
        .header("X-CSRF-Token", &csrf)
        .json(&json!({"model": "mock-1", "prompt": "check my system info"}))
        .send()
        .await
        .unwrap();
    assert_eq!(chat_resp.status(), reqwest::StatusCode::OK);
    let chat_val: Value = chat_resp.json().await.unwrap();
    assert_eq!(chat_val["reply"], "System info checked successfully.");
    assert_eq!(chat_val["steps"].as_array().unwrap().len(), 1);

    // Tunnel status & Plugins discovery endpoints
    let tun_resp = client
        .get(format!("http://127.0.0.1:{adm_port}/api/tunnel/status"))
        .header(reqwest::header::COOKIE, &session_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(tun_resp.status(), reqwest::StatusCode::OK);
    let tun_val: Value = tun_resp.json().await.unwrap();
    assert!(tun_val.get("mode").is_some());

    let plug_resp = client
        .get(format!("http://127.0.0.1:{adm_port}/api/plugins"))
        .header(reqwest::header::COOKIE, &session_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(plug_resp.status(), reqwest::StatusCode::OK);
    let plug_val: Value = plug_resp.json().await.unwrap();
    assert!(plug_val.get("plugins").and_then(Value::as_array).is_some());

    // Logout revokes JWT in SQLite
    let out_resp = client
        .post(format!("http://127.0.0.1:{adm_port}/api/logout"))
        .header(reqwest::header::COOKIE, &session_cookie)
        .header("X-CSRF-Token", &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(out_resp.status(), reqwest::StatusCode::OK);

    let after_logout = client
        .get(format!("http://127.0.0.1:{adm_port}/api/me"))
        .header(reqwest::header::COOKIE, &session_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(after_logout.status(), reqwest::StatusCode::UNAUTHORIZED);

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn e2e_v05_ram_mb_changelog_and_agent_file_attachments() {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as B64;

    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("omni_e2e_v05_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    let mut cfg = OmniConfig::default();
    cfg.security.path_denylist.clear();

    // Start mock OpenAI-compatible backend so the local agent loop completes deterministically
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_port = mock_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = mock_listener.accept().await {
            let mut raw = Vec::new();
            let mut chunk = [0u8; 8192];
            let mut expected_total: Option<usize> = None;
            loop {
                let n = sock.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&chunk[..n]);
                if expected_total.is_none()
                    && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    let hdrs = String::from_utf8_lossy(&raw[..pos]);
                    let cl = hdrs
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            if k.eq_ignore_ascii_case("content-length") {
                                v.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    expected_total = Some(pos + 4 + cl);
                }
                if let Some(tot) = expected_total
                    && raw.len() >= tot
                {
                    break;
                }
            }
            let req_text = String::from_utf8_lossy(&raw).to_string();
            let saw_pdf = req_text.contains("laporan.pdf") && req_text.contains("application/pdf");
            let saw_pptx = req_text.contains("materi.pptx")
                && req_text.contains("presentationml.presentation");
            let saw_txt = req_text.contains("catatan.txt") && req_text.contains("halo-omni-050");
            let reply_text = format!("ok pdf={saw_pdf} pptx={saw_pptx} txt={saw_txt}");
            let body = serde_json::json!({
                "id": "chatcmpl-test",
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": reply_text},
                    "finish_reason": "stop"
                }]
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let state = AppState::build(base.clone(), cfg).unwrap();
    {
        let router = Arc::new(
            ProviderRouter::new(vec![ProviderBackend::OpenAiCompat(OpenAiCompatConfig {
                name: "mock-v05".to_owned(),
                base_url: format!("http://127.0.0.1:{mock_port}/v1"),
                api_key: "sk-mock".to_owned(),
                default_model: "mock-model".to_owned(),
            })])
            .unwrap(),
        );
        *state.router.write().unwrap() = router;
    }

    let adm_port = spawn_router(admin_router(Arc::clone(&state))).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let adm_tok = state.admin_token.read().unwrap().clone();
    let base_url = format!("http://127.0.0.1:{adm_port}");

    // 1. Version matches workspace omni_core::VERSION
    let st: Value = client
        .get(format!("{base_url}/api/status"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["version"], omni_core::VERSION);

    // 2. /api/system includes both system RAM in MB and daemon RSS in MB
    let sys: Value = client
        .get(format!("{base_url}/api/system"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(sys.get("ram_used_mb").and_then(Value::as_u64).is_some());
    assert!(sys.get("ram_total_mb").and_then(Value::as_u64).is_some());
    assert!(sys.get("ram_free_mb").and_then(Value::as_u64).is_some());
    assert!(sys.get("daemon_rss_mb").and_then(Value::as_f64).is_some());

    // 3. /api/changelog exposes embedded changelog with current workspace version
    let cl: Value = client
        .get(format!("{base_url}/api/changelog"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cl["version"], omni_core::VERSION);
    assert!(
        cl["changelog"]
            .as_str()
            .unwrap_or("")
            .contains(omni_core::VERSION)
    );

    // 4. /api/agent/chat accepts PDF, PPTX, and TXT attachments
    let pdf_b64 = B64.encode(b"%PDF-1.7\n%mock pdf");
    let pptx_b64 = B64.encode(b"PK\x03\x04mock-pptx");
    let txt_b64 = B64.encode(b"halo-omni-050");

    let chat_resp = client
        .post(format!("{base_url}/api/agent/chat"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({
            "model": "mock-model",
            "prompt": "Ringkas dokumen terlampir",
            "attachments": [
                {"name": "laporan.pdf", "data_base64": pdf_b64},
                {"name": "materi.pptx", "data_base64": pptx_b64},
                {"name": "catatan.txt", "mime_type": "text/plain", "data_base64": txt_b64}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(chat_resp.status(), reqwest::StatusCode::OK);
    let chat_body: Value = chat_resp.json().await.unwrap();
    assert_eq!(chat_body["reply"], "ok pdf=true pptx=true txt=true");
    let atts = chat_body["attachments"].as_array().unwrap();
    assert_eq!(atts.len(), 3);
    assert_eq!(atts[0]["mime_type"], "application/pdf");
    assert_eq!(
        atts[1]["mime_type"],
        "application/vnd.openxmlformats-officedocument.presentationml.presentation"
    );
    assert_eq!(atts[2]["mime_type"], "text/plain");
    for a in atts {
        let rel = a["local_path"].as_str().unwrap();
        assert!(base.join(rel).exists(), "missing saved attachment: {rel}");
    }

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn test_e2e_multi_account_routing_and_usage_api() {
    let mut base = std::env::temp_dir();
    base.push(format!("omni_e2e_multi_acc_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    let mut cfg = OmniConfig::default();
    cfg.tunnel.mode = "none".to_owned();
    let state = AppState::build(base.clone(), cfg).unwrap();
    let adm_tok = state.admin_token.read().unwrap().clone();

    let adm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let adm_port = adm_listener.local_addr().unwrap().port();
    let adm_app = admin_router(Arc::clone(&state));
    tokio::spawn(async move {
        let _ = axum::serve(adm_listener, adm_app).await;
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base_url = format!("http://127.0.0.1:{adm_port}");

    // 1. Add 2 accounts with skip_sync=true (offline deterministic test)
    let secret1 = "SECRET_SAPISID_ALPHA_12345";
    let secret2 = "SECRET_SAPISID_BETA_67890";
    let c1: Value = client
        .post(format!("{base_url}/api/accounts"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({
            "label": "Pro Utama",
            "auth_user": "0",
            "raw": format!("SAPISID={secret1}; __Secure-1PSID=PSID_A"),
            "priority": 10,
            "soft_limit_hourly": 20,
            "soft_limit_daily": 100,
            "skip_sync": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c1["ok"], true);
    let id1 = c1["created_ids"][0].as_str().unwrap().to_owned();

    let c2: Value = client
        .post(format!("{base_url}/api/accounts"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({
            "label": "Plus Backup",
            "auth_user": "1",
            "raw": format!("SAPISID={secret2}; __Secure-1PSID=PSID_B"),
            "priority": 20,
            "skip_sync": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c2["ok"], true);
    let id2 = c2["created_ids"][0].as_str().unwrap().to_owned();
    assert_ne!(id1, id2);

    // 2. List accounts & ensure zero credential leakage
    let list_txt = client
        .get(format!("{base_url}/api/accounts"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!list_txt.contains(secret1));
    assert!(!list_txt.contains(secret2));
    assert!(!list_txt.contains("PSID_A"));
    let list_val: Value = serde_json::from_str(&list_txt).unwrap();
    assert_eq!(list_val["total"], 2);
    assert_eq!(list_val["accounts"][0]["initials"], "PU");

    // 3. Patch account & update routing strategy
    let patch_resp = client
        .patch(format!("{base_url}/api/accounts/{id2}"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({"label": "Backup Utama", "soft_limit_daily": 50, "priority": 15}))
        .send()
        .await
        .unwrap();
    assert_eq!(patch_resp.status(), reqwest::StatusCode::OK);

    let route_resp = client
        .put(format!("{base_url}/api/gateway/routing"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({"routing_strategy": "pinned", "pinned_account_id": id1}))
        .send()
        .await
        .unwrap();
    assert_eq!(route_resp.status(), reqwest::StatusCode::OK);

    // Invalid routing rejected fail-closed
    let bad_route = client
        .put(format!("{base_url}/api/gateway/routing"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({"routing_strategy": "invalid_strategy"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_route.status(), reqwest::StatusCode::BAD_REQUEST);

    // 4. Trigger cooldown + clear-cooldown API
    state.account_pool.mark_rate_limited_adaptive(&id1);
    let clear_resp = client
        .post(format!("{base_url}/api/accounts/{id1}/clear-cooldown"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(clear_resp.status(), reqwest::StatusCode::OK);

    // 5. Usage GET + CSV/JSON Export (no secrets)
    let usage_val: Value = client
        .get(format!("{base_url}/api/usage?range=24h"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(usage_val["range"], "24h");
    assert_eq!(usage_val["accounts"].as_array().unwrap().len(), 2);

    let csv_resp = client
        .get(format!("{base_url}/api/usage/export?range=24h&format=csv"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(csv_resp.status(), reqwest::StatusCode::OK);
    let csv_txt = csv_resp.text().await.unwrap();
    assert!(csv_txt.starts_with("id,ts,account_id,account_label,"));
    assert!(!csv_txt.contains(secret1));

    // 5b. Extension multi-account cookie re-sync preserves metadata, soft limits & clears cooldown
    state.account_pool.mark_rate_limited_adaptive(&id2);
    let sync_resp: Value = client
        .post(format!("{base_url}/api/gateway/cookies"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({
            "account_id": id2,
            "cookie": "SAPISID=SECRET_SAPISID_BETA_ROTATED; __Secure-1PSID=PSID_B_ROTATED",
            "sapisid": "SECRET_SAPISID_BETA_ROTATED",
            "auth_user": "1",
            "skip_sync": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sync_resp["ok"], true);
    assert_eq!(sync_resp["saved_ids"][0], id2);
    assert_eq!(sync_resp["saved_accounts"][0]["label"], "Backup Utama");
    assert_eq!(sync_resp["saved_accounts"][0]["initials"], "BU");
    assert_eq!(sync_resp["saved_accounts"][0]["updated"], true);
    assert_eq!(sync_resp["saved_accounts"][0]["deduplicated"], false);

    let after_sync_txt = client
        .get(format!("{base_url}/api/accounts"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!after_sync_txt.contains("SECRET_SAPISID_BETA_ROTATED"));
    let after_sync: Value = serde_json::from_str(&after_sync_txt).unwrap();
    let acc2 = after_sync["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == id2)
        .unwrap();
    assert_eq!(acc2["label"], "Backup Utama");
    assert_eq!(acc2["priority"], 15);
    assert_eq!(acc2["soft_limit_daily"], 50);
    assert_eq!(acc2["consecutive_429"], 0);
    assert_eq!(acc2["cooldown_remaining_secs"], 0);

    // Dedup re-sync with same cookie_hash + auth_user without account_id maps to existing id2 without duplicating
    let dedup_resp: Value = client
        .post(format!("{base_url}/api/gateway/cookies"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({
            "mode": "add",
            "cookie": "SAPISID=SECRET_SAPISID_BETA_ROTATED; __Secure-1PSID=PSID_B_ROTATED",
            "sapisid": "SECRET_SAPISID_BETA_ROTATED",
            "auth_user": "1",
            "skip_sync": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dedup_resp["ok"], true);
    assert_eq!(dedup_resp["accounts"], 2);
    assert_eq!(dedup_resp["saved_ids"][0], id2);
    assert_eq!(dedup_resp["saved_accounts"][0]["deduplicated"], true);

    // 6. Delete pinned account clears pinned_account_id cleanly
    let del_resp = client
        .delete(format!("{base_url}/api/accounts/{id1}"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), reqwest::StatusCode::OK);
    let gw_st: Value = client
        .get(format!("{base_url}/api/gateway/status"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(gw_st["accounts_in_pool"], 1);
    assert!(gw_st["pinned_account_id"].is_null());

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn test_e2e_maintenance_and_gateway_image_limit() {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("omni_e2e_phase5_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    let mut cfg = OmniConfig::default();
    cfg.gateway.api_keys = vec!["sk-phase5-test".to_owned()];
    cfg.security.path_denylist.clear();

    let state = AppState::build(base.clone(), cfg).unwrap();
    let adm_tok = state.admin_token.read().unwrap().clone();

    let adm_port = spawn_router(admin_router(Arc::clone(&state))).await;
    let gw_port = spawn_router(gateway_router(Arc::clone(&state))).await;
    let client = reqwest::Client::new();

    // 1. POST /api/control/maintenance uses lightweight current_process_rss_mb()
    let maint_resp = client
        .post(format!("http://127.0.0.1:{adm_port}/api/control/maintenance"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(maint_resp.status(), reqwest::StatusCode::OK);
    let maint_body: Value = maint_resp.json().await.unwrap();
    assert_eq!(maint_body["ok"], true);
    assert!(maint_body["pruned_usage"].is_u64());
    assert!(maint_body["compacted_rows"].is_u64());
    let rss = maint_body["daemon_rss_mb"].as_f64().unwrap();
    assert!(rss.is_finite() && rss >= 0.0);

    // 2. OpenAI /v1/chat/completions rejects > 64 image attachments (hard cap) with 400 Bad Request
    let mut openai_parts = vec![json!({"type": "text", "text": "Compare these images"})];
    for _ in 0..65 {
        openai_parts.push(json!({
            "type": "image_url",
            "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="}
        }));
    }
    let oai_resp = client
        .post(format!("http://127.0.0.1:{gw_port}/v1/chat/completions"))
        .header("authorization", "Bearer sk-phase5-test")
        .json(&json!({
            "model": "gemini-4-hydrogen",
            "messages": [{"role": "user", "content": openai_parts}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(oai_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let oai_body: Value = oai_resp.json().await.unwrap();
    let oai_msg = oai_body["error"]["message"].as_str().unwrap_or("");
    assert!(
        oai_msg.contains("too many image attachments") && oai_msg.contains("max 64"),
        "unexpected error message: {oai_msg}"
    );

    // 3. Google /v1beta/models/{model}:generateContent rejects > 64 inlineData images with 400
    let mut google_parts = vec![json!({"text": "Analyze these images"})];
    for _ in 0..65 {
        google_parts.push(json!({
            "inlineData": {
                "mimeType": "image/png",
                "data": "iVBORw0KGgo="
            }
        }));
    }
    let goog_resp = client
        .post(format!(
            "http://127.0.0.1:{gw_port}/v1beta/models/gemini-4-hydrogen:generateContent"
        ))
        .header("x-goog-api-key", "sk-phase5-test")
        .json(&json!({
            "contents": [{"role": "user", "parts": google_parts}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(goog_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let goog_body: Value = goog_resp.json().await.unwrap();
    let goog_msg = goog_body["error"]["message"].as_str().unwrap_or("");
    assert!(
        goog_msg.contains("too many image attachments") && goog_msg.contains("max 64"),
        "unexpected error message: {goog_msg}"
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn test_e2e_wave2_zero_trust_mcp_hardening() {
    let mut base = std::env::temp_dir();
    base.push(format!("omni_e2e_wave2_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    let mut cfg = OmniConfig::default();
    cfg.tunnel.mode = "none".to_owned();
    let state = AppState::build(base.clone(), cfg).unwrap();
    let master_tok = state.mcp_token.read().unwrap().clone();
    let mcp_port = spawn_router(mcp_router(Arc::clone(&state))).await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base_url = format!("http://127.0.0.1:{mcp_port}");

    // 1. Silent 404 on unknown path (FR-4.4)
    let r404 = client
        .get(format!("{base_url}/totally-unknown-secret-probe"))
        .header("x-forwarded-for", "198.51.100.10")
        .send()
        .await
        .unwrap();
    assert_eq!(r404.status(), reqwest::StatusCode::NOT_FOUND);
    assert!(r404.text().await.unwrap().is_empty());

    // 2. Query-token guard rejects master token by default (FR-4.2)
    let master_in_query = client
        .post(format!("{base_url}/mcp?token={master_tok}"))
        .header("x-forwarded-for", "198.51.100.11")
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}))
        .send()
        .await
        .unwrap();
    assert_eq!(master_in_query.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 3. Stateless HMAC TTL token (omni1.*) works in query string & enforces readonly scope (FR-4.1, FR-4.5)
    let ro_tok = omni_core::security::issue_mcp_ttl_token(
        &master_tok,
        300,
        omni_core::security::McpTokenScope::ReadOnly,
        Some("203.0.113.10".to_owned()),
    )
    .unwrap();

    // Wrong IP rejected
    let wrong_ip = client
        .post(format!("{base_url}/mcp?token={ro_tok}"))
        .header("x-forwarded-for", "203.0.113.99")
        .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_ip.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Matching IP allowed for read-only tool
    let ro_ok = client
        .post(format!("{base_url}/mcp?token={ro_tok}"))
        .header("x-forwarded-for", "203.0.113.10")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "get_system_info", "arguments": {}}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ro_ok.status(), reqwest::StatusCode::OK);
    let ro_ok_val: Value = ro_ok.json().await.unwrap();
    assert_eq!(ro_ok_val.pointer("/result/isError"), Some(&json!(false)));

    // Mutating meta-tool blocked under readonly scope
    let ro_denied = client
        .post(format!("{base_url}/mcp?token={ro_tok}"))
        .header("x-forwarded-for", "203.0.113.10")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "omni_call_tool", "arguments": {"tool": "write_file", "arguments": {}}}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ro_denied.status(), reqwest::StatusCode::OK);
    let ro_denied_val: Value = ro_denied.json().await.unwrap();
    let err_msg = ro_denied_val
        .pointer("/error/message")
        .and_then(|v| v.as_str())
        .or_else(|| ro_denied_val.pointer("/result/content/0/text").and_then(|v| v.as_str()))
        .unwrap_or("");
    assert!(
        ro_denied_val.get("error").is_some()
            || ro_denied_val.pointer("/result/isError") == Some(&json!(true)),
        "expected readonly rejection, got: {ro_denied_val}"
    );
    assert!(
        err_msg.to_ascii_lowercase().contains("readonly")
            || err_msg.to_ascii_lowercase().contains("read-only")
            || err_msg.to_ascii_lowercase().contains("scope"),
        "expected readonly scope message, got: {err_msg}"
    );

    // 4. Fail2Ban sliding window (FR-4.3): 5 failures ban attacker IP, unaffected IP still passes
    let attacker_ip = "198.51.100.42";
    for _ in 0..5 {
        let r = client
            .post(format!("{base_url}/mcp"))
            .header("x-forwarded-for", attacker_ip)
            .header("authorization", "Bearer wrong-token")
            .json(&json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {}}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::UNAUTHORIZED);
    }

    // 6th request from banned IP gets 403 even on /health
    let banned = client
        .get(format!("{base_url}/health"))
        .header("x-forwarded-for", attacker_ip)
        .send()
        .await
        .unwrap();
    assert_eq!(banned.status(), reqwest::StatusCode::FORBIDDEN);

    // Different IP is still allowed
    let clean = client
        .get(format!("{base_url}/health"))
        .header("x-forwarded-for", "198.51.100.43")
        .send()
        .await
        .unwrap();
    assert_eq!(clean.status(), reqwest::StatusCode::OK);

    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn test_e2e_wave3_connect_snippets_and_security_admin_api() {
    let mut base = std::env::temp_dir();
    base.push(format!("omni_e2e_wave3_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();

    let mut cfg = OmniConfig::default();
    cfg.gateway.api_keys = vec!["sk-wave3-secret-key".to_owned()];
    cfg.tunnel.tunnel_idle_timeout_minutes = 15;
    let state = AppState::build(base.clone(), cfg).unwrap();
    let adm_tok = state.admin_token.read().unwrap().clone();
    let mcp_tok = state.mcp_token.read().unwrap().clone();

    // Trigger a fail2ban ban on a test IP
    for _ in 0..5 {
        state.fail2ban.record_failure("203.0.113.77");
    }

    let admin_app = omni_server::admin::admin_router(Arc::clone(&state));
    let mcp_app = omni_server::mcp::mcp_router(Arc::clone(&state));

    let admin_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_addr = admin_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(admin_listener, admin_app).await;
    });

    let mcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mcp_addr = mcp_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mcp_listener, mcp_app).await;
    });

    let client = reqwest::Client::new();
    let admin_url = format!("http://{admin_addr}");
    let mcp_url = format!("http://{mcp_addr}");

    // 1. GET /api/connect/snippets (redacted by default)
    let snip_redacted: Value = client
        .get(format!("{admin_url}/api/connect/snippets"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snip_redacted["context"]["secrets_redacted"], true);
    assert_eq!(snip_redacted["snippets"].as_array().unwrap().len(), 5);
    assert!(!snip_redacted.to_string().contains("sk-wave3-secret-key"));
    assert!(!snip_redacted.to_string().contains(&mcp_tok));

    // 2. GET /api/connect/snippets?target=claude&show_secrets=true
    let snip_claude: Value = client
        .get(format!(
            "{admin_url}/api/connect/snippets?target=claude&show_secrets=true"
        ))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snip_claude["context"]["secrets_redacted"], false);
    assert_eq!(snip_claude["snippets"].as_array().unwrap().len(), 1);
    assert!(
        snip_claude["snippets"][0]["snippet"]
            .as_str()
            .unwrap()
            .contains("sk-wave3-secret-key")
    );

    // 3. POST /api/security/mcp-token mints a live readonly TTL token accepted by MCP server
    let tok_resp = client
        .post(format!("{admin_url}/api/security/mcp-token"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({ "ttl": "15m", "scope": "readonly" }))
        .send()
        .await
        .unwrap();
    assert_eq!(tok_resp.status(), reqwest::StatusCode::OK);
    let tok_body: Value = tok_resp.json().await.unwrap();
    let issued_tok = tok_body["token"].as_str().unwrap().to_owned();
    assert!(issued_tok.starts_with("omni1."));
    assert_eq!(tok_body["scope"], "readonly");
    assert_eq!(tok_body["ttl_secs"], 900);

    // Verify minted TTL token authenticates against live MCP /mcp endpoint
    let mcp_init = client
        .post(format!("{mcp_url}/mcp"))
        .header("authorization", format!("Bearer {issued_tok}"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_init.status(), reqwest::StatusCode::OK);

    // 4. GET /api/security/status reports banned IP, hardening flags, and tunnel idle timeout
    let sec_status: Value = client
        .get(format!("{admin_url}/api/security/status"))
        .header("x-admin-token", &adm_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sec_status["fail2ban"]["banned_count"], 1);
    assert_eq!(
        sec_status["mcp_hardening"]["tunnel_idle_timeout_minutes"],
        15
    );

    // 5. POST /api/security/fail2ban/unban clears the banned IP
    let unban_resp = client
        .post(format!("{admin_url}/api/security/fail2ban/unban"))
        .header("x-admin-token", &adm_tok)
        .json(&json!({ "ip": "203.0.113.77" }))
        .send()
        .await
        .unwrap();
    assert_eq!(unban_resp.status(), reqwest::StatusCode::OK);
    let unban_body: Value = unban_resp.json().await.unwrap();
    assert_eq!(unban_body["removed"], 1);
    assert_eq!(unban_body["remaining"], 0);

    // 6. Embedded SPA serves Wave 3 dashboard panels and JS API bindings
    let index_html = client
        .get(format!("{admin_url}/"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(index_html.contains("connectSnippetsCard"));
    assert!(index_html.contains("mcpTokenCard"));
    assert!(index_html.contains("securityStatusCard"));

    let app_js = client
        .get(format!("{admin_url}/static/app.js"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(app_js.contains("/api/connect/snippets"));
    assert!(app_js.contains("/api/security/mcp-token"));
    assert!(app_js.contains("/api/security/status"));
    assert!(app_js.contains("/api/security/fail2ban/unban"));

    let _ = std::fs::remove_dir_all(&base);
}
