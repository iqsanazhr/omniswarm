use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{OnceLock, RwLock};
use std::sync::atomic::{AtomicU64, Ordering};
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
    pub tailscale_dns: Option<String>,
}

pub struct TunnelManager {
    status: RwLock<TunnelStatus>,
    cf_child: Mutex<Option<Child>>,
    last_activity_epoch: AtomicU64,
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
                tailscale_dns: None,
            }),
            cf_child: Mutex::new(None),
            last_activity_epoch: AtomicU64::new(unix_now_u64()),
        }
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
                tailscale_dns: None,
            };
            *self.write_status() = st.clone();
            return st;
        }

        if mode == "tailscale" {
            return self
                .start_tailscale(&expose, https_port, mcp_port, tunnel_cfg.force_overwrite, mcp_token, data_dir)
                .await;
        }

        if mode == "cloudflare" {
            return self
                .start_cloudflare(&expose, https_port, mcp_port, mcp_token, data_dir)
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
            error: Some("Unsupported tunnel.mode (use 'tailscale', 'cloudflare', or 'none')".to_owned()),
            tailscale_available: find_tailscale_bin().is_some(),
            cloudflared_available: find_cloudflared_bin().is_some(),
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

        let (tx, rx) = oneshot::channel::<String>();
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
                        let _ = sender.send(m.as_str().to_owned());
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
                        let _ = sender.send(m.as_str().to_owned());
                    }
                }
            });
        }

        match tokio::time::timeout(Duration::from_secs(25), rx).await {
            Ok(Ok(pub_url)) => {
                *self.cf_child.lock().await = Some(child);
                let (mcp_url, sse_url, health_url) = build_urls(&pub_url, mcp_token);
                write_public_url_file(data_dir, &mcp_url);
                st.active = true;
                st.public_url = Some(pub_url);
                st.mcp_url = Some(mcp_url);
                st.sse_url = Some(sse_url);
                st.health_url = Some(health_url);
            }
            _ => {
                let _ = child.kill().await;
                st.error = Some("Timed out waiting for trycloudflare.com URL (25s)".to_owned());
            }
        }

        *self.write_status() = st.clone();
        st
    }

    pub async fn stop(&self, teardown_tailscale: bool) -> TunnelStatus {
        {
            let mut cg = self.cf_child.lock().await;
            if let Some(mut ch) = cg.take() {
                let _ = ch.kill().await;
            }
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
