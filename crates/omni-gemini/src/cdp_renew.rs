use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::process::Command;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::cookies::{extract_sapisid_variants, sanitize_gemini_cookie_str};

pub const DEFAULT_CDP_FAILURE_COOLDOWN_SECS: u64 = 600; // 10 minutes
pub const DEFAULT_CDP_HEADLESS_TIMEOUT_SECS: u64 = 35;

#[derive(Debug, Clone)]
pub struct RenewedCookies {
    pub cookie_str: String,
    pub sapisid: Option<String>,
    pub sapisid_1p: Option<String>,
    pub sapisid_3p: Option<String>,
    pub cookie_count: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CdpCookie {
    pub name: String,
    pub value: String,
    #[serde(default)]
    pub domain: String,
    #[serde(default)]
    pub path: String,
}

pub fn find_chromium_binary() -> Option<PathBuf> {
    if let Ok(env_bin) = std::env::var("OMNI_CDP_BROWSER_BIN") {
        let p = PathBuf::from(env_bin.trim());
        if p.is_file() {
            return Some(p);
        }
    }

    let mut candidates: Vec<PathBuf> = if cfg!(windows) {
        let mut list = vec![
            PathBuf::from(r"C:\Program Files\Google\Chrome\Application\chrome.exe"),
            PathBuf::from(r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe"),
            PathBuf::from(r"C:\Program Files\BraveSoftware\Brave-Browser\Application\brave.exe"),
            PathBuf::from(
                r"C:\Program Files (x86)\BraveSoftware\Brave-Browser\Application\brave.exe",
            ),
            PathBuf::from(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"),
            PathBuf::from(r"C:\Program Files\Microsoft\Edge\Application\msedge.exe"),
        ];
        if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
            let base = PathBuf::from(local_app);
            list.push(base.join(r"Google\Chrome\Application\chrome.exe"));
            list.push(base.join(r"BraveSoftware\Brave-Browser\Application\brave.exe"));
            list.push(base.join(r"Chromium\Application\chrome.exe"));
        }
        list
    } else if cfg!(target_os = "macos") {
        vec![
            PathBuf::from("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"),
            PathBuf::from("/Applications/Brave Browser.app/Contents/MacOS/Brave Browser"),
            PathBuf::from("/Applications/Chromium.app/Contents/MacOS/Chromium"),
            PathBuf::from("/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge"),
        ]
    } else {
        vec![
            PathBuf::from("/usr/bin/google-chrome"),
            PathBuf::from("/usr/bin/google-chrome-stable"),
            PathBuf::from("/usr/bin/brave-browser"),
            PathBuf::from("/usr/bin/chromium"),
            PathBuf::from("/usr/bin/chromium-browser"),
        ]
    };

    if let Some(path_var) = std::env::var_os("PATH") {
        let names: &[&str] = if cfg!(windows) {
            &["chrome.exe", "brave.exe", "msedge.exe"]
        } else {
            &["google-chrome", "chromium", "chromium-browser", "brave-browser"]
        };
        for dir in std::env::split_paths(&path_var) {
            for name in names {
                candidates.push(dir.join(name));
            }
        }
    }

    candidates.into_iter().find(|p| p.is_file())
}

pub fn sanitize_profile_id(account_id: &str) -> Result<String, String> {
    let trimmed = account_id.trim();
    if trimmed.is_empty() || trimmed.len() > 96 {
        return Err("invalid CDP account_id length".to_owned());
    }
    if trimmed.starts_with('.') || trimmed.contains("..") {
        return Err("invalid CDP account_id path segment".to_owned());
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err("CDP account_id may only contain ASCII alphanumerics, '-', '_', '.'".to_owned());
    }
    Ok(trimmed.to_owned())
}

pub fn parse_devtools_active_port(contents: &str) -> Result<(u16, String), String> {
    let mut lines = contents.lines().map(str::trim).filter(|l| !l.is_empty());
    let port_line = lines
        .next()
        .ok_or_else(|| "DevToolsActivePort is empty".to_owned())?;
    let port = port_line
        .parse::<u16>()
        .map_err(|e| format!("invalid port in DevToolsActivePort: {e}"))?;
    if port == 0 {
        return Err("DevToolsActivePort port is 0".to_owned());
    }
    let ws_path = lines
        .next()
        .map(str::to_owned)
        .unwrap_or_else(|| "/devtools/browser".to_owned());
    if !ws_path.starts_with('/') {
        return Err(format!("invalid ws_path in DevToolsActivePort: {ws_path}"));
    }
    Ok((port, ws_path))
}

async fn wait_for_devtools_active_port(
    profile_dir: &Path,
    timeout: Duration,
) -> Result<(u16, String), String> {
    let port_file = profile_dir.join("DevToolsActivePort");
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(raw) = std::fs::read_to_string(&port_file)
            && let Ok(parsed) = parse_devtools_active_port(&raw)
        {
            return Ok(parsed);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for {}",
                port_file.display()
            ));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

async fn cdp_ws_call(ws_url: &str, method: &str, params: Value) -> Result<Value, String> {
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(8), connect_async(ws_url))
        .await
        .map_err(|_| format!("CDP connect timed out: {ws_url}"))?
        .map_err(|e| format!("CDP connect failed: {e}"))?;

    let req = json!({
        "id": 1,
        "method": method,
        "params": params,
    });
    ws.send(Message::Text(req.to_string().into()))
        .await
        .map_err(|e| format!("CDP send failed: {e}"))?;

    let read_res = tokio::time::timeout(Duration::from_secs(8), async {
        while let Some(msg) = ws.next().await {
            if let Ok(Message::Text(txt)) = msg
                && let Ok(val) = serde_json::from_str::<Value>(&txt)
                && val.get("id").and_then(Value::as_u64) == Some(1)
            {
                let _ = ws.close(None).await;
                if let Some(err) = val.get("error") {
                    return Err(format!("CDP {method} error: {err}"));
                }
                return Ok(val.get("result").cloned().unwrap_or(Value::Null));
            }
        }
        Err(format!("CDP {method} closed without response"))
    })
    .await
    .map_err(|_| format!("CDP {method} timed out"))??;

    Ok(read_res)
}

async fn fetch_page_target_ws(port: u16) -> Option<String> {
    let client = reqwest::Client::builder().no_proxy().build().ok()?;
    let url = format!("http://127.0.0.1:{port}/json/list");
    let resp = tokio::time::timeout(Duration::from_secs(3), client.get(&url).send())
        .await
        .ok()?
        .ok()?;
    let pages: Value = resp.json().await.ok()?;
    let arr = pages.as_array()?;
    let page = arr
        .iter()
        .find(|item| {
            item.get("type").and_then(Value::as_str) == Some("page")
                && item
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .contains("google.com")
        })
        .or_else(|| {
            arr.iter()
                .find(|item| item.get("type").and_then(Value::as_str) == Some("page"))
        })
        .or_else(|| arr.first())?;
    page.get("webSocketDebuggerUrl")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

async fn cdp_fetch_all_cookies(port: u16, browser_ws_path: &str) -> Result<Vec<CdpCookie>, String> {
    // Prefer Network.getAllCookies on a page target (per FR-5.3), with fallback to browser-level Storage.getCookies
    if let Some(page_ws) = fetch_page_target_ws(port).await
        && let Ok(res) = cdp_ws_call(&page_ws, "Network.getAllCookies", json!({})).await
        && let Some(cookies_val) = res.get("cookies")
        && let Ok(cookies) = serde_json::from_value::<Vec<CdpCookie>>(cookies_val.clone())
    {
        return Ok(cookies);
    }

    let browser_ws = format!("ws://127.0.0.1:{port}{browser_ws_path}");
    let res = cdp_ws_call(&browser_ws, "Storage.getCookies", json!({})).await?;
    let cookies_val = res
        .get("cookies")
        .cloned()
        .ok_or_else(|| "CDP Storage.getCookies returned no cookies field".to_owned())?;
    serde_json::from_value::<Vec<CdpCookie>>(cookies_val)
        .map_err(|e| format!("invalid CDP cookies payload: {e}"))
}

fn is_google_cookie_domain(domain: &str) -> bool {
    let d = domain.trim().trim_start_matches('.').to_ascii_lowercase();
    d == "google.com" || d.ends_with(".google.com")
}

fn domain_priority(domain: &str) -> u8 {
    let d = domain.trim().to_ascii_lowercase();
    if d == "gemini.google.com" || d == ".gemini.google.com" {
        3
    } else if d == ".google.com" || d == "google.com" {
        2
    } else {
        1
    }
}

pub fn extract_google_cookie_string(cookies: &[CdpCookie]) -> Option<RenewedCookies> {
    let mut best: HashMap<String, (u8, String)> = HashMap::new();
    for c in cookies {
        if !is_google_cookie_domain(&c.domain) {
            continue;
        }
        let name = c.name.trim();
        let val = c.value.trim();
        if name.is_empty() || val.is_empty() {
            continue;
        }
        let prio = domain_priority(&c.domain);
        match best.get(name) {
            Some((existing_prio, _)) if *existing_prio > prio => {}
            _ => {
                best.insert(name.to_owned(), (prio, val.to_owned()));
            }
        }
    }

    let mut pairs: Vec<(String, String)> = best
        .into_iter()
        .map(|(k, (_, v))| (k, v))
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let raw_str = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("; ");
    let sanitized = sanitize_gemini_cookie_str(&raw_str);
    let has_1psid = sanitized.contains("__Secure-1PSID=");
    let (sapisid, sapisid_1p, sapisid_3p) = extract_sapisid_variants(&sanitized);
    let has_sapisid = sapisid.is_some() || sapisid_1p.is_some() || sapisid_3p.is_some();

    if !has_1psid || !has_sapisid {
        return None;
    }

    Some(RenewedCookies {
        cookie_str: sanitized,
        sapisid,
        sapisid_1p,
        sapisid_3p,
        cookie_count: pairs.len(),
    })
}

pub struct CdpRenewalManager {
    profiles_root: PathBuf,
    failure_cooldown: Duration,
    account_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    failed_at: Mutex<HashMap<String, Instant>>,
}

impl CdpRenewalManager {
    pub fn new(profiles_root: PathBuf) -> Self {
        Self::with_cooldown(
            profiles_root,
            Duration::from_secs(DEFAULT_CDP_FAILURE_COOLDOWN_SECS),
        )
    }

    pub fn with_cooldown(profiles_root: PathBuf, failure_cooldown: Duration) -> Self {
        Self {
            profiles_root,
            failure_cooldown,
            account_locks: Mutex::new(HashMap::new()),
            failed_at: Mutex::new(HashMap::new()),
        }
    }

    pub fn profiles_root(&self) -> &Path {
        &self.profiles_root
    }

    pub fn profile_dir(&self, account_id: &str) -> Result<PathBuf, String> {
        let safe_id = sanitize_profile_id(account_id)?;
        Ok(self.profiles_root.join(safe_id))
    }

    pub fn has_profile(&self, account_id: &str) -> bool {
        self.profile_dir(account_id)
            .map(|p| p.is_dir())
            .unwrap_or(false)
    }

    pub fn is_in_cooldown(&self, account_id: &str) -> bool {
        if let Ok(guard) = self.failed_at.lock()
            && let Some(ts) = guard.get(account_id)
        {
            return ts.elapsed() < self.failure_cooldown;
        }
        false
    }

    pub fn record_failure(&self, account_id: &str) {
        if let Ok(mut guard) = self.failed_at.lock() {
            guard.insert(account_id.to_owned(), Instant::now());
        }
    }

    pub fn clear_cooldown(&self, account_id: &str) {
        if let Ok(mut guard) = self.failed_at.lock() {
            guard.remove(account_id);
        }
    }

    fn single_flight_lock(&self, account_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self.account_locks.lock().expect("cdp account locks");
        Arc::clone(
            guard
                .entry(account_id.to_owned())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Background headless CDP cookie renewal for an already bound account profile.
    pub async fn renew_headless(
        &self,
        account_id: &str,
        timeout: Duration,
    ) -> Result<RenewedCookies, String> {
        let profile_dir = self.profile_dir(account_id)?;
        if !profile_dir.is_dir() {
            return Err(format!("no CDP profile bound for account '{account_id}'"));
        }
        if self.is_in_cooldown(account_id) {
            return Err(format!(
                "CDP renewal for '{account_id}' is in 10m failure cooldown"
            ));
        }

        let lock = self.single_flight_lock(account_id);
        let _guard = lock.lock().await;

        // Re-check cooldown after acquiring single-flight lock
        if self.is_in_cooldown(account_id) {
            return Err(format!(
                "CDP renewal for '{account_id}' entered failure cooldown"
            ));
        }

        let res = self
            .run_cdp_session(&profile_dir, true, timeout)
            .await;
        match res {
            Ok(renewed) => {
                self.clear_cooldown(account_id);
                Ok(renewed)
            }
            Err(e) => {
                self.record_failure(account_id);
                Err(e)
            }
        }
    }

    /// Interactive one-time login window (`gemini-omni cdp-login --account <id>`).
    /// Launches a clean browser WITHOUT `--remote-debugging-port` so Google does not
    /// block sign-in with "This browser or app may not be secure", waits for the user
    /// to sign in and close the window, then extracts all cookies via headless CDP.
    pub async fn interactive_login(
        &self,
        account_id: &str,
        timeout: Duration,
    ) -> Result<RenewedCookies, String> {
        let profile_dir = self.profile_dir(account_id)?;
        std::fs::create_dir_all(&profile_dir)
            .map_err(|e| format!("failed to create CDP profile dir: {e}"))?;

        let lock = self.single_flight_lock(account_id);
        let _guard = lock.lock().await;

        let bin = find_chromium_binary()
            .ok_or_else(|| "no Chromium/Chrome/Brave/Edge binary found for CDP".to_owned())?;

        eprintln!(
            "Login ke akun Google di jendela browser yang terbuka ({}), lalu TUTUP jendela browser setelah masuk ke Gemini.",
            bin.display()
        );

        let mut cmd = Command::new(&bin);
        cmd.arg(format!("--user-data-dir={}", profile_dir.display()))
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg("https://gemini.google.com/app")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to launch {}: {e}", bin.display()))?;

        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(Some(_)) = child.try_wait() {
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = child.wait().await;
                return Err("timed out waiting for user to finish login and close the browser".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        // Brief settle so Chromium finishes flushing cookies to SQLite
        tokio::time::sleep(Duration::from_millis(750)).await;

        let res = self
            .run_cdp_session(&profile_dir, true, Duration::from_secs(30))
            .await;
        if res.is_ok() {
            self.clear_cooldown(account_id);
        }
        res
    }

    async fn run_cdp_session(
        &self,
        profile_dir: &Path,
        headless: bool,
        timeout: Duration,
    ) -> Result<RenewedCookies, String> {
        let bin = find_chromium_binary()
            .ok_or_else(|| "no Chromium/Chrome/Brave/Edge binary found for CDP".to_owned())?;

        // Remove stale DevToolsActivePort to eliminate TOCTOU with previous runs
        let port_file = profile_dir.join("DevToolsActivePort");
        let _ = std::fs::remove_file(&port_file);

        let mut cmd = Command::new(&bin);
        if headless {
            cmd.arg("--headless=new").arg("--disable-gpu");
        }
        #[cfg(target_os = "linux")]
        cmd.arg("--password-store=basic");
        cmd.arg("--remote-debugging-port=0")
            .arg("--remote-debugging-address=127.0.0.1")
            .arg(format!("--user-data-dir={}", profile_dir.display()))
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg("--disable-background-networking")
            .arg("https://gemini.google.com/app")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            if headless {
                cmd.creation_flags(CREATE_NO_WINDOW);
            }
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to launch {}: {e}", bin.display()))?;

        let deadline = Instant::now() + timeout;
        let port_wait = timeout.min(Duration::from_secs(15));
        let port_res = wait_for_devtools_active_port(profile_dir, port_wait).await;
        let (port, ws_path) = match port_res {
            Ok(pair) => pair,
            Err(e) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                return Err(e);
            }
        };

        // Give headless mode a short settle delay so Gemini can refresh rotating cookies (1PSIDTS/1PSIDCC)
        if headless {
            tokio::time::sleep(Duration::from_secs(4)).await;
        }

        let mut final_res: Result<RenewedCookies, String> =
            Err("timed out waiting for authenticated Google cookies via CDP".to_owned());

        loop {
            if let Ok(Some(status)) = child.try_wait() {
                final_res = Err(format!("browser exited before cookies were captured ({status})"));
                break;
            }

            if let Ok(cookies) = cdp_fetch_all_cookies(port, &ws_path).await
                && let Some(extracted) = extract_google_cookie_string(&cookies)
            {
                final_res = Ok(extracted);
                break;
            }

            if Instant::now() >= deadline {
                break;
            }
            let sleep_ms = if headless { 1000 } else { 2000 };
            tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
        }

        let _ = child.kill().await;
        let _ = child.wait().await;
        final_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sanitize_profile_id_blocks_traversal() {
        assert_eq!(sanitize_profile_id("acc-1234abcd").unwrap(), "acc-1234abcd");
        assert!(sanitize_profile_id("").is_err());
        assert!(sanitize_profile_id("../escape").is_err());
        assert!(sanitize_profile_id("a/b").is_err());
        assert!(sanitize_profile_id("a\\b").is_err());
        assert!(sanitize_profile_id(".hidden").is_err());
    }

    #[test]
    fn test_parse_devtools_active_port() {
        let raw = "54321\n/devtools/browser/abc-123\n";
        let (port, path) = parse_devtools_active_port(raw).unwrap();
        assert_eq!(port, 54321);
        assert_eq!(path, "/devtools/browser/abc-123");

        assert!(parse_devtools_active_port("").is_err());
        assert!(parse_devtools_active_port("0\n/devtools/browser").is_err());
        assert!(parse_devtools_active_port("9222\ninvalid-no-slash").is_err());
    }

    #[test]
    fn test_extract_google_cookie_string_filters_and_dedups() {
        let cookies = vec![
            CdpCookie {
                name: "__Secure-1PSID".to_owned(),
                value: "sid-root".to_owned(),
                domain: ".google.com".to_owned(),
                path: "/".to_owned(),
            },
            CdpCookie {
                name: "__Secure-1PSID".to_owned(),
                value: "sid-sub".to_owned(),
                domain: "accounts.google.com".to_owned(),
                path: "/".to_owned(),
            },
            CdpCookie {
                name: "SAPISID".to_owned(),
                value: "sapi-val".to_owned(),
                domain: ".google.com".to_owned(),
                path: "/".to_owned(),
            },
            CdpCookie {
                name: "OTHER_SITE".to_owned(),
                value: "ignored".to_owned(),
                domain: ".example.com".to_owned(),
                path: "/".to_owned(),
            },
        ];
        let extracted = extract_google_cookie_string(&cookies).expect("valid cookies");
        assert!(extracted.cookie_str.contains("__Secure-1PSID=sid-root"));
        assert!(extracted.cookie_str.contains("SAPISID=sapi-val"));
        assert!(!extracted.cookie_str.contains("OTHER_SITE"));
        assert_eq!(extracted.sapisid.as_deref(), Some("sapi-val"));
    }

    #[test]
    fn test_cdp_renewal_manager_cooldown_and_profile_detection() {
        let tmp = std::env::temp_dir().join(format!(
            "omni_cdp_test_{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mgr = CdpRenewalManager::with_cooldown(tmp.clone(), Duration::from_secs(600));
        assert!(!mgr.has_profile("acc-test"));
        std::fs::create_dir_all(tmp.join("acc-test")).unwrap();
        assert!(mgr.has_profile("acc-test"));

        assert!(!mgr.is_in_cooldown("acc-test"));
        mgr.record_failure("acc-test");
        assert!(mgr.is_in_cooldown("acc-test"));
        mgr.clear_cooldown("acc-test");
        assert!(!mgr.is_in_cooldown("acc-test"));

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
