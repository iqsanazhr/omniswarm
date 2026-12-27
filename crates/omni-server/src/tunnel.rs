use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{OnceLock, RwLock};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use omni_core::config::TunnelConfig;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::tailscale::{MappingDecision, check_mapping_conflict, format_public_url, validate_https_port};
use regex::Regex;
use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, oneshot};

#[derive(Debug, Clone, Serialize)]
pub struct TunnelStatus {
    pub mode: String,
    pub expose: String,
    pub https_port: u16,
    pub target_port: u16,
    pub active: bool,
    pub public_url: Option<String>,
    pub mcp_url: Option<String>,
    pub sse_url: Option<String>,
    pub health_url: Option<String>,
    pub error: Option<String>,
    pub tailscale_available: bool,
    pub cloudflared_available: bool,
    pub ngrok_available: bool,
    pub auth_required: bool,
    pub tailscale_dns: Option<String>,
}

pub struct TunnelManager {
    status: RwLock<TunnelStatus>,
    cf_child: Mutex<Option<Child>>,
    last_activity_epoch: AtomicU64,
    mcp_open_no_auth: AtomicBool,
    mcp_custom_password: RwLock<Option<String>>,
}

fn unix_now_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn find_in_path(names: &[&str]) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        for name in names {
            let p = dir.join(name);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

pub fn find_tailscale_bin() -> Option<PathBuf> {
    find_in_path(&["tailscale.exe", "tailscale"]).or_else(|| {
        let p = PathBuf::from(r"C:\Program Files\Tailscale\tailscale.exe");
        p.is_file().then_some(p)
    })
}

pub fn find_cloudflared_bin() -> Option<PathBuf> {
    find_in_path(&["cloudflared.exe", "cloudflared"]).or_else(|| {
        for raw in &[
            r"C:\Program Files (x86)\cloudflared\cloudflared.exe",
            r"C:\Program Files\cloudflared\cloudflared.exe",
            "/usr/local/bin/cloudflared",
            "/usr/bin/cloudflared",
        ] {
            let p = PathBuf::from(raw);
            if p.is_file() {
                return Some(p);
            }
        }
        if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
            let p = PathBuf::from(local_app)
                .join("cloudflared")
                .join("cloudflared.exe");
            if p.is_file() {
                return Some(p);
            }
        }
        if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
            let home_p = PathBuf::from(&home);
            let local_bin = home_p.join(".local").join("bin").join("cloudflared");
            if local_bin.is_file() {
                return Some(local_bin);
            }
            // Check ~/.t3/tools/cloudflared/<version>/<arch>/cloudflared(.exe)
            let t3_root = home_p.join(".t3").join("tools").join("cloudflared");
            if let Ok(vers) = std::fs::read_dir(&t3_root) {
                for ver in vers.flatten() {
                    if let Ok(arches) = std::fs::read_dir(ver.path()) {
                        for arch in arches.flatten() {
                            for name in &["cloudflared.exe", "cloudflared"] {
                                let cand = arch.path().join(name);
                                if cand.is_file() {
                                    return Some(cand);
                                }
                            }
                        }
                    }
                }
            }
        }
        None
    })
}

pub fn find_ngrok_bin() -> Option<PathBuf> {
    find_in_path(&["ngrok.exe", "ngrok"]).or_else(|| {
        if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
            let p = PathBuf::from(local_app)
                .join("Microsoft")
                .join("WindowsApps")
                .join("ngrok.exe");
            if p.is_file() {
                return Some(p);
            }
        }
        for raw in &[
            r"C:\Program Files\ngrok\ngrok.exe",
            r"C:\ngrok\ngrok.exe",
        ] {
            let p = PathBuf::from(raw);
            if p.is_file() {
                return Some(p);
            }
        }
        None
    })
}

fn build_urls(public_url: &str, mcp_token: &str) -> (String, String, String) {
    let base = public_url.trim_end_matches('/');
    let (mcp_url, sse_url) = if mcp_token.trim().is_empty() {
        (format!("{base}/mcp"), format!("{base}/sse"))
    } else {
        (
            format!("{base}/{mcp_token}/mcp"),
            format!("{base}/{mcp_token}/sse"),
        )
    };
    let health_url = format!("{base}/health");
    (mcp_url, sse_url, health_url)
}

fn write_public_url_file(data_dir: &Path, mcp_url: &str) {
    let _ = atomic_write_text(
        &data_dir.join("public-url.txt"),
        mcp_url,
        false,
        true,
        NewlineMode::Lf,
        4096,
    );
}

async fn run_cli(bin: &Path, args: &[&str]) -> Result<(i32, String, String), String> {
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    cmd.creation_flags(0x0800_0000);

    let out = tokio::time::timeout(Duration::from_secs(15), cmd.output())
        .await
        .map_err(|_| format!("{} {} timed out", bin.display(), args.join(" ")))?
        .map_err(|e| format!("failed to run {}: {e}", bin.display()))?;
    let code = out.status.code().unwrap_or(-1);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    Ok((code, stdout, stderr))
}

fn merge_serve_dicts(primary: Value, secondary: Value) -> Value {
    let mut web = primary
        .get("Web")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(sec_web) = secondary.get("Web").and_then(Value::as_object) {
        for (k, v) in sec_web {
            web.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }
    let mut allow_funnel = primary
        .get("AllowFunnel")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(sec_af) = secondary.get("AllowFunnel").and_then(Value::as_object) {
        for (k, v) in sec_af {
            if v.as_bool().unwrap_or(false) || !allow_funnel.contains_key(k) {
                allow_funnel.insert(k.clone(), v.clone());
            }
        }
    }
    serde_json::json!({"Web": web, "AllowFunnel": allow_funnel})
}

impl TunnelManager {
    pub fn new(cfg: &TunnelConfig, mcp_port: u16) -> Self {
        Self {
            status: RwLock::new(TunnelStatus {
                mode: cfg.mode.clone(),
                expose: cfg.expose.clone(),
                https_port: cfg.https_port,
                target_port: mcp_port,
                active: false,
                public_url: None,
                mcp_url: None,
                sse_url: None,
                health_url: None,
                error: None,
                tailscale_available: find_tailscale_bin().is_some(),
                cloudflared_available: find_cloudflared_bin().is_some(),
                ngrok_available: find_ngrok_bin().is_some(),
                auth_required: true,
                tailscale_dns: None,
            }),
            cf_child: Mutex::new(None),
            last_activity_epoch: AtomicU64::new(unix_now_u64()),
            mcp_open_no_auth: AtomicBool::new(false),
            mcp_custom_password: RwLock::new(None),
        }
    }

    pub fn set_mcp_connector_auth(&self, password: Option<String>, open_no_auth: bool) {
        let clean = password
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let no_auth = open_no_auth && clean.is_none();
        self.mcp_open_no_auth.store(no_auth, Ordering::Relaxed);
        if let Ok(mut g) = self.mcp_custom_password.write() {
            *g = clean;
        }
        let mut st = self.write_status();
        st.auth_required = !no_auth;
    }

    pub fn is_mcp_open_no_auth(&self) -> bool {
        self.mcp_open_no_auth.load(Ordering::Relaxed)
    }

    pub fn custom_mcp_password(&self) -> Option<String> {
        self.mcp_custom_password
            .read()
            .ok()
            .and_then(|g| g.clone())
    }

    pub fn touch_activity(&self) {
        self.last_activity_epoch
            .store(unix_now_u64(), Ordering::Relaxed);
    }

    pub fn idle_seconds(&self) -> u64 {
        let last = self.last_activity_epoch.load(Ordering::Relaxed);
        unix_now_u64().saturating_sub(last)
    }

    pub fn is_active(&self) -> bool {
        self.status.read().map(|g| g.active).unwrap_or(false)
    }

    pub fn status(&self) -> TunnelStatus {
        let mut s = self.read_status().clone();
        s.tailscale_available = find_tailscale_bin().is_some();
        s.cloudflared_available = find_cloudflared_bin().is_some();
        s.ngrok_available = find_ngrok_bin().is_some();
        s.auth_required = !self.is_mcp_open_no_auth();
        s
    }

    fn read_status(&self) -> std::sync::RwLockReadGuard<'_, TunnelStatus> {
        self.status.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write_status(&self) -> std::sync::RwLockWriteGuard<'_, TunnelStatus> {
        self.status.write().unwrap_or_else(|e| e.into_inner())
    }

    pub fn refresh_urls_for_token(&self, mcp_token: &str, data_dir: &Path) {
        let mut guard = self.write_status();
        if guard.active
            && let Some(ref pub_url) = guard.public_url.clone()
        {
            let (mcp_url, sse_url, health_url) = build_urls(pub_url, mcp_token);
            write_public_url_file(data_dir, &mcp_url);
            guard.mcp_url = Some(mcp_url);
            guard.sse_url = Some(sse_url);
            guard.health_url = Some(health_url);
        }
    }

    pub async fn start(
        &self,
        tunnel_cfg: &TunnelConfig,
        mcp_port: u16,
        mcp_token: &str,
        data_dir: &Path,
    ) -> TunnelStatus {
        // Reset idle timer whenever tunnel starts
        self.touch_activity();
        // Kill any previous managed cloudflared child before starting
        {
            let mut cg = self.cf_child.lock().await;
            if let Some(mut ch) = cg.take() {
                let _ = ch.kill().await;
            }
        }

        let mode = tunnel_cfg.mode.trim().to_ascii_lowercase();
        let expose = tunnel_cfg.expose.trim().to_ascii_lowercase();
        let https_port = tunnel_cfg.https_port;

        if mode == "none" {
            self.set_mcp_connector_auth(None, false);
            let st = TunnelStatus {
                mode,
                expose,
                https_port,
                target_port: mcp_port,
                active: false,
                public_url: None,
                mcp_url: None,
                sse_url: None,
                health_url: None,
                error: None,
                tailscale_available: find_tailscale_bin().is_some(),
                cloudflared_available: find_cloudflared_bin().is_some(),
                ngrok_available: find_ngrok_bin().is_some(),
                auth_required: true,
                tailscale_dns: None,
            };
            *self.write_status() = st.clone();
            return st;
        }

        if mode == "tailscale" {
            self.set_mcp_connector_auth(None, false);
            return self
                .start_tailscale(&expose, https_port, mcp_port, tunnel_cfg.force_overwrite, mcp_token, data_dir)
                .await;
        }

        if mode == "cloudflare" {
            self.set_mcp_connector_auth(None, false);
            return self
                .start_cloudflare(&expose, https_port, mcp_port, mcp_token, data_dir)
                .await;
        }

        if mode == "ngrok" {
            return self
                .start_ngrok(&expose, https_port, mcp_port, data_dir, None, true, false)
                .await;
        }

        let st = TunnelStatus {
            mode,
            expose,
            https_port,
            target_port: mcp_port,
            active: false,
            public_url: None,
            mcp_url: None,
            sse_url: None,
            health_url: None,
            error: Some("Unsupported tunnel.mode (use 'tailscale', 'cloudflare', 'ngrok', or 'none')".to_owned()),
            tailscale_available: find_tailscale_bin().is_some(),
            cloudflared_available: find_cloudflared_bin().is_some(),
            ngrok_available: find_ngrok_bin().is_some(),
            auth_required: true,
            tailscale_dns: None,
        };
        *self.write_status() = st.clone();
        st
    }

    async fn start_tailscale(
        &self,
        expose: &str,
        https_port: u16,
        mcp_port: u16,
        force_overwrite: bool,
        mcp_token: &str,
        data_dir: &Path,
    ) -> TunnelStatus {
        let mut st = TunnelStatus {
            mode: "tailscale".to_owned(),
            expose: expose.to_owned(),
            https_port,
            target_port: mcp_port,
            active: false,
            public_url: None,
            mcp_url: None,
            sse_url: None,
            health_url: None,
            error: None,
            tailscale_available: false,
            cloudflared_available: find_cloudflared_bin().is_some(),
            ngrok_available: find_ngrok_bin().is_some(),
            auth_required: true,
            tailscale_dns: None,
        };

        if let Err(e) = validate_https_port(https_port) {
            st.error = Some(e);
            *self.write_status() = st.clone();
            return st;
        }
        if !matches!(expose, "private" | "public") {
            st.error = Some(format!("tunnel.expose must be 'private' or 'public', got '{expose}'"));
            *self.write_status() = st.clone();
            return st;
        }

        let Some(ts_bin) = find_tailscale_bin() else {
            st.error = Some("Tailscale binary not found on PATH or C:\\Program Files\\Tailscale\\tailscale.exe".to_owned());
            *self.write_status() = st.clone();
            return st;
        };
        st.tailscale_available = true;

        let (code, stdout, stderr) = match run_cli(&ts_bin, &["status", "--json"]).await {
            Ok(v) => v,
            Err(e) => {
                st.error = Some(e);
                *self.write_status() = st.clone();
                return st;
            }
        };
        if code != 0 {
            st.error = Some(format!("tailscale status failed: {}", stderr.trim()));
            *self.write_status() = st.clone();
            return st;
        }
        let status_json: Value = serde_json::from_str(&stdout).unwrap_or(Value::Null);
        let backend_state = status_json
            .get("BackendState")
            .and_then(Value::as_str)
            .unwrap_or("");
        if backend_state != "Running" {
            st.error = Some(format!("Tailscale BackendState is '{backend_state}' (expected 'Running')"));
            *self.write_status() = st.clone();
            return st;
        }
        let dns_name = status_json
            .pointer("/Self/DNSName")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .trim_end_matches('.')
            .to_owned();
        if dns_name.is_empty() {
            st.error = Some("Tailscale MagicDNS name is empty; enable MagicDNS in tailnet".to_owned());
            *self.write_status() = st.clone();
            return st;
        }
        st.tailscale_dns = Some(dns_name.clone());

        let (_, serve_out, _) = run_cli(&ts_bin, &["serve", "status", "--json"])
            .await
            .unwrap_or((-1, "{}".to_owned(), String::new()));
        let (_, funnel_out, _) = run_cli(&ts_bin, &["funnel", "status", "--json"])
            .await
            .unwrap_or((-1, "{}".to_owned(), String::new()));
        let serve_json: Value = serde_json::from_str(&serve_out).unwrap_or(Value::Null);
        let funnel_raw: Value = serde_json::from_str(&funnel_out).unwrap_or(Value::Null);
        let funnel_merged = merge_serve_dicts(serve_json.clone(), funnel_raw);

        match check_mapping_conflict(&serve_json, &funnel_merged, https_port, mcp_port, expose, force_overwrite) {
            MappingDecision::ConflictRefused(msg) | MappingDecision::ForeignPrivateNoEscalate(msg) => {
                st.error = Some(msg);
                *self.write_status() = st.clone();
                return st;
            }
            MappingDecision::Owned => {}
            MappingDecision::Free => {
                let sub = if expose == "private" { "serve" } else { "funnel" };
                let https_arg = format!("--https={https_port}");
                let target_arg = format!("127.0.0.1:{mcp_port}");
                match run_cli(&ts_bin, &[sub, "--bg", &https_arg, &target_arg]).await {
                    Ok((c, _so, se)) if c != 0 => {
                        st.error = Some(format!("tailscale {sub} failed: {}", se.trim()));
                        *self.write_status() = st.clone();
                        return st;
                    }
                    Err(e) => {
                        st.error = Some(e);
                        *self.write_status() = st.clone();
                        return st;
                    }
                    _ => {}
                }
            }
        }

        let pub_url = format_public_url(&dns_name, https_port);
        let (mcp_url, sse_url, health_url) = build_urls(&pub_url, mcp_token);
        write_public_url_file(data_dir, &mcp_url);
        st.active = true;
        st.public_url = Some(pub_url);
        st.mcp_url = Some(mcp_url);
        st.sse_url = Some(sse_url);
        st.health_url = Some(health_url);
        *self.write_status() = st.clone();
        st
    }

    async fn start_cloudflare(
        &self,
        expose: &str,
        https_port: u16,
        mcp_port: u16,
        mcp_token: &str,
        data_dir: &Path,
    ) -> TunnelStatus {
        let mut st = TunnelStatus {
            mode: "cloudflare".to_owned(),
            expose: expose.to_owned(),
            https_port,
            target_port: mcp_port,
            active: false,
            public_url: None,
            mcp_url: None,
            sse_url: None,
            health_url: None,
            error: None,
            tailscale_available: find_tailscale_bin().is_some(),
            cloudflared_available: false,
            ngrok_available: find_ngrok_bin().is_some(),
            auth_required: true,
            tailscale_dns: None,
        };

        let Some(cf_bin) = find_cloudflared_bin() else {
            st.error = Some("cloudflared binary not found on PATH or standard install dirs".to_owned());
            *self.write_status() = st.clone();
            return st;
        };
        st.cloudflared_available = true;

        let mut cmd = Command::new(&cf_bin);
        cmd.args([
            "tunnel",
            "--url",
            &format!("http://127.0.0.1:{mcp_port}"),
            "--no-autoupdate",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
        #[cfg(windows)]
        cmd.creation_flags(0x0800_0000);

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                st.error = Some(format!("failed to spawn cloudflared: {e}"));
                *self.write_status() = st.clone();
                return st;
            }
        };

        let (tx, rx) = oneshot::channel::<Result<String, String>>();
        let tx_shared = std::sync::Arc::new(std::sync::Mutex::new(Some(tx)));
        static CF_URL_RE: OnceLock<Option<Regex>> = OnceLock::new();
        let url_re = CF_URL_RE
            .get_or_init(|| Regex::new(r"https://[a-z0-9-]+\.trycloudflare\.com").ok())
            .clone();

        if let Some(stdout) = child.stdout.take() {
            let tx_c = std::sync::Arc::clone(&tx_shared);
            let re_c = url_re.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(stdout).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Some(re) = re_c.as_ref()
                        && let Some(m) = re.find(&line)
                        && let Ok(mut g) = tx_c.lock()
                        && let Some(sender) = g.take()
                    {
                        let _ = sender.send(Ok(m.as_str().to_owned()));
                    }
                }
            });
        }
        if let Some(stderr) = child.stderr.take() {
            let tx_c = std::sync::Arc::clone(&tx_shared);
            let re_c = url_re;
            tokio::spawn(async move {
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Some(re) = re_c.as_ref()
                        && let Some(m) = re.find(&line)
                        && let Ok(mut g) = tx_c.lock()
                        && let Some(sender) = g.take()
                    {
                        let _ = sender.send(Ok(m.as_str().to_owned()));
                    } else if (line.contains("status 429") || line.contains("Too Many Requests"))
                        && let Ok(mut g) = tx_c.lock()
                        && let Some(sender) = g.take()
                    {
                        let _ = sender.send(Err(
                            "Cloudflare Quick Tunnel rate-limited (HTTP 429). Wait a few minutes or switch Tunnel Transport to ngrok / Custom Public URL.".to_owned(),
                        ));
                    } else if line.contains("provisioning failed")
                        && let Ok(mut g) = tx_c.lock()
                        && let Some(sender) = g.take()
                    {
                        let _ = sender.send(Err(format!("Cloudflare Quick Tunnel failed: {}", line.trim())));
                    }
                }
            });
        }

        match tokio::time::timeout(Duration::from_secs(25), rx).await {
            Ok(Ok(Ok(pub_url))) => {
                *self.cf_child.lock().await = Some(child);
                let (mcp_url, sse_url, health_url) = build_urls(&pub_url, mcp_token);
                write_public_url_file(data_dir, &mcp_url);
                st.active = true;
                st.public_url = Some(pub_url);
                st.mcp_url = Some(mcp_url);
                st.sse_url = Some(sse_url);
                st.health_url = Some(health_url);
            }
            Ok(Ok(Err(cf_err))) => {
                let _ = child.kill().await;
                st.error = Some(cf_err);
            }
            _ => {
                let _ = child.kill().await;
                st.error = Some("Timed out waiting for trycloudflare.com URL (25s)".to_owned());
            }
        }

        *self.write_status() = st.clone();
        st
    }

    pub async fn start_ngrok(
        &self,
        expose: &str,
        https_port: u16,
        mcp_port: u16,
        data_dir: &Path,
        password: Option<&str>,
        allow_no_auth: bool,
        restart_existing_ngrok: bool,
    ) -> TunnelStatus {
        self.touch_activity();
        {
            let mut cg = self.cf_child.lock().await;
            if let Some(mut ch) = cg.take() {
                let _ = ch.kill().await;
            }
        }

        let clean_pw = password
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let open_no_auth = allow_no_auth && clean_pw.is_none();
        self.set_mcp_connector_auth(clean_pw.clone(), open_no_auth);

        let mut st = TunnelStatus {
            mode: "ngrok".to_owned(),
            expose: expose.to_owned(),
            https_port,
            target_port: mcp_port,
            active: false,
            public_url: None,
            mcp_url: None,
            sse_url: None,
            health_url: None,
            error: None,
            tailscale_available: find_tailscale_bin().is_some(),
            cloudflared_available: find_cloudflared_bin().is_some(),
            ngrok_available: find_ngrok_bin().is_some(),
            auth_required: !open_no_auth,
            tailscale_dns: None,
        };

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap_or_default();

        let extract_ngrok_url_for_port = |tunnels_json: &Value, port: u16| -> Option<String> {
            let arr = tunnels_json.get("tunnels").and_then(|v| v.as_array())?;
            let port_suffix = format!(":{port}");
            for t in arr {
                let proto = t.get("proto").and_then(|v| v.as_str()).unwrap_or("");
                let addr = t
                    .pointer("/config/addr")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let pub_u = t.get("public_url").and_then(|v| v.as_str()).unwrap_or("");
                if proto == "https"
                    && pub_u.starts_with("https://")
                    && (addr.ends_with(&port_suffix) || addr == port.to_string())
                {
                    return Some(pub_u.to_owned());
                }
            }
            None
        };

        if restart_existing_ngrok {
            #[cfg(windows)]
            {
                let mut kill_cmd = Command::new("taskkill");
                kill_cmd
                    .args(["/IM", "ngrok.exe", "/F"])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null());
                kill_cmd.creation_flags(0x0800_0000);
                let _ = kill_cmd.status().await;
                tokio::time::sleep(Duration::from_millis(600)).await;
            }
        }

        // 1. Check if ngrok agent API (:4040) is already running.
        // Guard against ngrok free-tier domain collision: never attach a second tunnel
        // (`omniswarm-mcp`) onto an existing ngrok static domain already owned by another
        // local port (e.g. an external MCP bridge on :8085), which would cause 50/50
        // round-robin routing and "Unknown tool" errors across MCP servers.
        let mut found_url: Option<String> = None;
        let mut other_ngrok_addr: Option<String> = None;
        if let Ok(resp) = http.get("http://127.0.0.1:4040/api/tunnels").send().await
            && resp.status().is_success()
            && let Ok(val) = resp.json::<Value>().await
        {
            let arr = val
                .get("tunnels")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let port_suffix = format!(":{mcp_port}");
            let own_tunnel = arr.iter().find(|t| {
                let proto = t.get("proto").and_then(|v| v.as_str()).unwrap_or("");
                let addr = t.pointer("/config/addr").and_then(|v| v.as_str()).unwrap_or("");
                let pub_u = t.get("public_url").and_then(|v| v.as_str()).unwrap_or("");
                proto == "https"
                    && pub_u.starts_with("https://")
                    && (addr.ends_with(&port_suffix) || addr == mcp_port.to_string())
            });
            let foreign_tunnel = arr.iter().find(|t| {
                let proto = t.get("proto").and_then(|v| v.as_str()).unwrap_or("");
                let addr = t.pointer("/config/addr").and_then(|v| v.as_str()).unwrap_or("");
                let pub_u = t.get("public_url").and_then(|v| v.as_str()).unwrap_or("");
                proto == "https"
                    && pub_u.starts_with("https://")
                    && !(addr.ends_with(&port_suffix) || addr == mcp_port.to_string())
            });

            if let (Some(own), Some(foreign)) = (own_tunnel, foreign_tunnel)
                && own.get("public_url") == foreign.get("public_url")
            {
                // Clean up prior colliding omniswarm-mcp tunnel sharing the same static domain
                let _ = http
                    .delete("http://127.0.0.1:4040/api/tunnels/omniswarm-mcp")
                    .send()
                    .await;
                found_url = foreign
                    .get("public_url")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_owned());
            } else if let Some(u) = extract_ngrok_url_for_port(&val, mcp_port) {
                found_url = Some(u);
            } else if let Some(foreign) = foreign_tunnel {
                // Another local MCP bridge already owns this ngrok static URL; reuse its URL
                // cleanly without creating a colliding duplicate tunnel (unless restart_existing_ngrok
                // was explicitly requested).
                other_ngrok_addr = foreign
                    .pointer("/config/addr")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_owned());
                found_url = foreign
                    .get("public_url")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_owned());
            } else {
                let create_body = serde_json::json!({
                    "name": "omniswarm-mcp",
                    "proto": "http",
                    "addr": format!("http://127.0.0.1:{mcp_port}")
                });
                if let Ok(cr) = http
                    .post("http://127.0.0.1:4040/api/tunnels")
                    .json(&create_body)
                    .send()
                    .await
                    && cr.status().is_success()
                    && let Ok(cv) = cr.json::<Value>().await
                    && let Some(pu) = cv.get("public_url").and_then(|v| v.as_str())
                    && pu.starts_with("https://")
                {
                    found_url = Some(pu.to_owned());
                }
            }
        }

        // 2. If no tunnel found yet and no conflicting agent, spawn ngrok http 127.0.0.1:<mcp_port>
        if found_url.is_none() && other_ngrok_addr.is_none() {
            let Some(ngrok_bin) = find_ngrok_bin() else {
                st.error = Some(
                    "ngrok CLI tidak ditemukan. Install ngrok (winget install ngrok.ngrok) lalu jalankan `ngrok config add-authtoken <token>`."
                        .to_owned(),
                );
                *self.write_status() = st.clone();
                return st;
            };
            let target = format!("http://127.0.0.1:{mcp_port}");
            let mut cmd = Command::new(&ngrok_bin);
            cmd.args(["http", &target, "--log=stdout"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            #[cfg(windows)]
            cmd.creation_flags(0x0800_0000);

            match cmd.spawn() {
                Ok(mut child) => {
                    let mut spawned_err: Option<String> = None;
                    for _ in 0..30 {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        if let Ok(resp) = http.get("http://127.0.0.1:4040/api/tunnels").send().await
                            && resp.status().is_success()
                            && let Ok(val) = resp.json::<Value>().await
                            && let Some(u) = extract_ngrok_url_for_port(&val, mcp_port)
                        {
                            found_url = Some(u);
                            break;
                        }
                        if let Ok(Some(exit)) = child.try_wait() {
                            spawned_err = Some(format!(
                                "ngrok berhenti lebih awal (exit {}). Pastikan authtoken ngrok sudah terpasang dan tidak ada sesi ngrok lain aktif.",
                                exit.code().unwrap_or(-1)
                            ));
                            break;
                        }
                    }
                    if found_url.is_some() {
                        *self.cf_child.lock().await = Some(child);
                    } else {
                        let _ = child.kill().await;
                        st.error = spawned_err.or_else(|| {
                            Some("Timeout menunggu link HTTPS ngrok (15 dtk).".to_owned())
                        });
                    }
                }
                Err(e) => {
                    st.error = Some(format!("Gagal menjalankan ngrok: {e}"));
                }
            }
        } else if found_url.is_none()
            && let Some(existing_addr) = other_ngrok_addr
        {
            st.error = Some(format!(
                "Sesi ngrok lain sedang aktif meneruskan {existing_addr} (batas 1 tunnel pada paket free). Klik 'Alihkan Ngrok ke Port {mcp_port}' untuk memindahkan tunnel ke MCP OmniSwarm."
            ));
        }

        if let Some(pub_url) = found_url {
            let base = pub_url.trim_end_matches('/');
            let mcp_url = format!("{base}/mcp");
            let sse_url = format!("{base}/sse");
            let health_url = format!("{base}/health");
            write_public_url_file(data_dir, &mcp_url);
            st.active = true;
            st.public_url = Some(pub_url);
            st.mcp_url = Some(mcp_url);
            st.sse_url = Some(sse_url);
            st.health_url = Some(health_url);
            st.error = None;
        }

        *self.write_status() = st.clone();
        st
    }

    pub async fn stop(&self, teardown_tailscale: bool) -> TunnelStatus {
        self.set_mcp_connector_auth(None, false);
        {
            let mut cg = self.cf_child.lock().await;
            if let Some(mut ch) = cg.take() {
                let _ = ch.kill().await;
            }
        }
        let cur_mode = self.read_status().mode.clone();
        if cur_mode == "ngrok" {
            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap_or_default();
            let _ = http
                .delete("http://127.0.0.1:4040/api/tunnels/omniswarm-mcp")
                .send()
                .await;
        }

        let cur = self.read_status().clone();
        if teardown_tailscale
            && cur.mode == "tailscale"
            && let Some(ts_bin) = find_tailscale_bin()
        {
            let (_, serve_out, _) = run_cli(&ts_bin, &["serve", "status", "--json"])
                .await
                .unwrap_or((-1, "{}".to_owned(), String::new()));
            let (_, funnel_out, _) = run_cli(&ts_bin, &["funnel", "status", "--json"])
                .await
                .unwrap_or((-1, "{}".to_owned(), String::new()));
            let serve_json: Value = serde_json::from_str(&serve_out).unwrap_or(Value::Null);
            let funnel_raw: Value = serde_json::from_str(&funnel_out).unwrap_or(Value::Null);
            let funnel_merged = merge_serve_dicts(serve_json.clone(), funnel_raw);

            if check_mapping_conflict(
                &serve_json,
                &funnel_merged,
                cur.https_port,
                cur.target_port,
                &cur.expose,
                false,
            ) == MappingDecision::Owned
            {
                let https_arg = format!("--https={}", cur.https_port);
                if cur.expose == "public" {
                    let _ = run_cli(&ts_bin, &["funnel", &https_arg, "off"]).await;
                }
                let _ = run_cli(&ts_bin, &["serve", &https_arg, "off"]).await;
            }
        }

        let mut guard = self.write_status();
        guard.active = false;
        guard.public_url = None;
        guard.mcp_url = None;
        guard.sse_url = None;
        guard.health_url = None;
        guard.error = None;
        guard.clone()
    }
}
