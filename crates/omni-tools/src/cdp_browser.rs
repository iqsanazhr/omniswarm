use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use omni_egress::{EgressPolicy, EgressProxy, validate_url};
use serde_json::{Value, json};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

struct CdpSession {
    child: Option<Child>,
    proxy: Option<EgressProxy>,
    ws_url: String,
    cdp_port: u16,
    user_data_dir: Option<PathBuf>,
}

pub struct CdpBrowserManager {
    session: Mutex<Option<CdpSession>>,
    policy: Arc<EgressPolicy>,
}

impl CdpBrowserManager {
    pub fn new(policy: Arc<EgressPolicy>) -> Self {
        Self {
            session: Mutex::new(None),
            policy,
        }
    }

    fn find_browser_exe() -> Option<PathBuf> {
        let candidates: &[&str] = if cfg!(windows) {
            &[
                r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
                r"C:\Program Files\BraveSoftware\Brave-Browser\Application\brave.exe",
                r"C:\Program Files (x86)\BraveSoftware\Brave-Browser\Application\brave.exe",
                r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
                r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            ]
        } else {
            &[
                "/usr/bin/google-chrome",
                "/usr/bin/brave-browser",
                "/usr/bin/chromium",
                "/usr/bin/chromium-browser",
            ]
        };
        candidates.iter().map(PathBuf::from).find(|p| p.is_file())
    }

    async fn fetch_page_ws(client: &reqwest::Client, cdp_port: u16) -> Option<String> {
        let list_url = format!("http://127.0.0.1:{cdp_port}/json/list");
        let resp = tokio::time::timeout(
            Duration::from_millis(800),
            client.get(&list_url).send(),
        )
        .await
        .ok()?
        .ok()?;
        let pages: Value = resp.json().await.ok()?;
        let arr = pages.as_array()?;
        let page = arr
            .iter()
            .find(|item| item.get("type").and_then(Value::as_str) == Some("page"))
            .or_else(|| arr.first())?;
        page.get("webSocketDebuggerUrl")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    async fn ensure_started(&self) -> Result<(String, u16), String> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .map_err(|e| e.to_string())?;

        let mut guard = self.session.lock().await;
        if let Some(ref sess) = *guard {
            if Self::fetch_page_ws(&client, sess.cdp_port).await.is_some() {
                return Ok((sess.ws_url.clone(), sess.cdp_port));
            }
            if let Some(mut old) = guard.take() {
                if let Some(ref mut ch) = old.child {
                    let _ = ch.kill().await;
                }
                if let Some(mut pr) = old.proxy {
                    pr.shutdown();
                }
                if let Some(ref dir) = old.user_data_dir {
                    let _ = std::fs::remove_dir_all(dir);
                }
            }
        }

        // Reuse an already-running Chrome/Brave CDP session on standard port 9222 if available
        if let Some(ws_url) = Self::fetch_page_ws(&client, 9222).await {
            *guard = Some(CdpSession {
                child: None,
                proxy: None,
                ws_url: ws_url.clone(),
                cdp_port: 9222,
                user_data_dir: None,
            });
            return Ok((ws_url, 9222));
        }

        let exe = Self::find_browser_exe()
            .ok_or_else(|| "ERROR: No Chrome/Brave/Edge binary found for CDP browser.".to_owned())?;
        let mut proxy = EgressProxy::start(Arc::clone(&self.policy))
            .await
            .map_err(|e| format!("ERROR: Failed to start EgressProxy: {e}"))?;
        let proxy_url = proxy.proxy_url();

        let requested_port: u16 = if std::net::TcpListener::bind("127.0.0.1:9222").is_ok() {
            9222
        } else {
            0
        };

        let user_data_dir = std::env::temp_dir().join(format!("omni_cdp_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&user_data_dir);

        let mut cmd = Command::new(&exe);
        cmd.args([
            "--headless=new",
            "--disable-gpu",
            "--no-first-run",
            "--no-default-browser-check",
            &format!("--remote-debugging-port={requested_port}"),
            "--remote-allow-origins=*",
            &format!("--proxy-server={proxy_url}"),
            // NO --proxy-bypass-list! All loopback goes through EgressProxy allowlist!
            &format!("--user-data-dir={}", user_data_dir.display()),
            "about:blank",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
        #[cfg(windows)]
        cmd.creation_flags(0x0800_0000);

        let child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                proxy.shutdown();
                return Err(format!("ERROR: Failed to spawn browser: {e}"));
            }
        };

        // DevToolsActivePort file written inside user_data_dir (or probe 9222 directly)
        let active_port_file = user_data_dir.join("DevToolsActivePort");
        let mut port_opt = None;
        for _ in 0..40 {
            if let Ok(txt) = std::fs::read_to_string(&active_port_file)
                && let Some(first) = txt.lines().next()
                && let Ok(p) = first.trim().parse::<u16>()
            {
                port_opt = Some(p);
                break;
            }
            if requested_port == 9222 && Self::fetch_page_ws(&client, 9222).await.is_some() {
                port_opt = Some(9222);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let Some(cdp_port) = port_opt else {
            proxy.shutdown();
            return Err("ERROR: Timed out waiting for Chrome DevToolsActivePort.".to_owned());
        };

        let mut ws_opt = None;
        for _ in 0..10 {
            if let Some(ws) = Self::fetch_page_ws(&client, cdp_port).await {
                ws_opt = Some(ws);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let Some(ws_url) = ws_opt else {
            proxy.shutdown();
            return Err("ERROR: No CDP page target available.".to_owned());
        };

        *guard = Some(CdpSession {
            child: Some(child),
            proxy: Some(proxy),
            ws_url: ws_url.clone(),
            cdp_port,
            user_data_dir: Some(user_data_dir),
        });
        Ok((ws_url, cdp_port))
    }

    async fn cdp_eval(&self, method: &str, params: Value) -> Result<Value, String> {
        let (ws_url, _) = self.ensure_started().await?;
        let (mut ws, _) = connect_async(&ws_url)
            .await
            .map_err(|e| format!("ERROR: CDP WS connect failed: {e}"))?;
        let req = json!({"id": 1, "method": method, "params": params});
        ws.send(Message::Text(req.to_string().into()))
            .await
            .map_err(|e| format!("ERROR: CDP WS send failed: {e}"))?;

        while let Some(msg) = ws.next().await {
            if let Ok(Message::Text(txt)) = msg
                && let Ok(val) = serde_json::from_str::<Value>(&txt)
                && val.get("id").and_then(Value::as_u64) == Some(1)
            {
                let _ = ws.close(None).await;
                if let Some(err) = val.get("error") {
                    return Err(format!("ERROR: CDP error: {err}"));
                }
                return Ok(val.get("result").cloned().unwrap_or(Value::Null));
            }
        }
        Err("ERROR: CDP socket closed before response.".to_owned())
    }

    pub async fn handle(&self, tool_name: &str, args: &Value) -> Result<String, String> {
        match tool_name {
            "browser_open" => {
                let raw_url = args.get("url").and_then(Value::as_str).unwrap_or("");
                validate_url(raw_url, &self.policy, false).map_err(|e| format!("ERROR: {e}"))?;
                let (_, cdp_port) = self.ensure_started().await?;
                let res = self
                    .cdp_eval("Page.navigate", json!({"url": raw_url}))
                    .await?;
                tokio::time::sleep(Duration::from_millis(800)).await;
                Ok(json!({
                    "url": raw_url,
                    "cdp_endpoint": format!("http://127.0.0.1:{cdp_port}"),
                    "targets_url": format!("http://127.0.0.1:{cdp_port}/json/list"),
                    "navigate_result": res
                })
                .to_string())
            }
            "browser_read" => {
                let res = self
                    .cdp_eval(
                        "Runtime.evaluate",
                        json!({"expression": "document.body ? document.body.innerText.slice(0, 20000) : ''", "returnByValue": true}),
                    )
                    .await?;
                let txt = res
                    .pointer("/result/value")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                Ok(txt.to_owned())
            }
            "browser_click" => {
                let sel = args.get("selector").and_then(Value::as_str).unwrap_or("");
                let js = format!(
                    "(() => {{ const el = document.querySelector({}); if (!el) return 'not_found'; el.click(); return 'clicked'; }})()",
                    serde_json::to_string(sel).unwrap_or_default()
                );
                let res = self
                    .cdp_eval(
                        "Runtime.evaluate",
                        json!({"expression": js, "returnByValue": true}),
                    )
                    .await?;
                Ok(res
                    .pointer("/result/value")
                    .and_then(Value::as_str)
                    .unwrap_or("done")
                    .to_owned())
            }
            "browser_type" => {
                let sel = args.get("selector").and_then(Value::as_str).unwrap_or("");
                let text = args.get("text").and_then(Value::as_str).unwrap_or("");
                let js = format!(
                    "(() => {{ const el = document.querySelector({}); if (!el) return 'not_found'; el.focus(); el.value = {}; el.dispatchEvent(new Event('input', {{bubbles:true}})); return 'typed'; }})()",
                    serde_json::to_string(sel).unwrap_or_default(),
                    serde_json::to_string(text).unwrap_or_default()
                );
                let res = self
                    .cdp_eval(
                        "Runtime.evaluate",
                        json!({"expression": js, "returnByValue": true}),
                    )
                    .await?;
                Ok(res
                    .pointer("/result/value")
                    .and_then(Value::as_str)
                    .unwrap_or("done")
                    .to_owned())
            }
            "browser_screenshot" => {
                let res = self
                    .cdp_eval(
                        "Page.captureScreenshot",
                        json!({"format": "jpeg", "quality": 80}),
                    )
                    .await?;
                let b64 = res.get("data").and_then(Value::as_str).unwrap_or("");
                Ok(json!({"format": "jpeg", "base64": b64}).to_string())
            }
            "browser_close" => {
                let mut guard = self.session.lock().await;
                if let Some(mut sess) = guard.take() {
                    if let Some(ref mut ch) = sess.child {
                        let _ = ch.kill().await;
                    }
                    if let Some(mut pr) = sess.proxy {
                        pr.shutdown();
                    }
                    if let Some(ref dir) = sess.user_data_dir {
                        let _ = std::fs::remove_dir_all(dir);
                    }
                }
                Ok("Browser session closed.".to_owned())
            }
            _ => Err(format!("ERROR: unknown browser tool '{tool_name}'")),
        }
    }
}
