use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use reqwest::redirect::Policy as RedirectPolicy;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, lookup_host};
use tokio::sync::{Semaphore, oneshot};
use url::Url;

use crate::policy::{
    EgressError, EgressPolicy, normalize_host, validate_resolved_ips, validate_url,
};

const MAX_CONNECTIONS: usize = 64;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_TUNNEL_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_REDIRECT_HOPS: usize = 5;

pub struct EgressProxy {
    port: u16,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

impl EgressProxy {
    pub async fn start(policy: Arc<EgressPolicy>) -> Result<Self, EgressError> {
        Self::start_with_tunnel_timeout(policy, CONNECT_TUNNEL_TIMEOUT).await
    }

    pub async fn start_with_tunnel_timeout(
        policy: Arc<EgressPolicy>,
        tunnel_timeout: Duration,
    ) -> Result<Self, EgressError> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| EgressError::Network(format!("bind proxy failed: {e}")))?;
        let port = listener
            .local_addr()
            .map_err(|e| EgressError::Network(e.to_string()))?
            .port();
        let (tx, mut rx) = oneshot::channel::<()>();
        let sem = Arc::new(Semaphore::new(MAX_CONNECTIONS));

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    res = listener.accept() => {
                        let Ok((stream, _)) = res else { break; };
                        let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let pol = Arc::clone(&policy);
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _ = handle_client(stream, pol, tunnel_timeout).await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            port,
            shutdown_tx: Some(tx),
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn proxy_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn shutdown(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for EgressProxy {
    fn drop(&mut self) {
        self.shutdown();
    }
}

async fn resolve_and_pin(
    host: &str,
    port: u16,
    policy: &EgressPolicy,
    scheme_opt: Option<&str>,
    path_opt: Option<&str>,
) -> Result<IpAddr, EgressError> {
    let norm = normalize_host(host);
    if let Ok(lit) = norm.parse::<IpAddr>() {
        return validate_resolved_ips(&norm, port, &[lit], policy, scheme_opt, path_opt);
    }
    let addrs = lookup_host((norm.as_str(), port))
        .await
        .map_err(|e| EgressError::DnsFailed {
            host: norm.clone(),
            reason: e.to_string(),
        })?;
    let ips: Vec<IpAddr> = addrs.map(|a| a.ip()).collect();
    validate_resolved_ips(&norm, port, &ips, policy, scheme_opt, path_opt)
}

async fn read_head(reader: &mut BufReader<TcpStream>) -> Result<Vec<String>, EgressError> {
    let mut lines = Vec::new();
    let mut total = 0usize;
    loop {
        let mut line = String::new();
        let n = tokio::time::timeout(HEADER_READ_TIMEOUT, reader.read_line(&mut line))
            .await
            .map_err(|_| EgressError::Network("header read timeout".to_owned()))?
            .map_err(|e| EgressError::Network(e.to_string()))?;
        if n == 0 {
            return Err(EgressError::Network("unexpected EOF".to_owned()));
        }
        total += n;
        if total > MAX_HEADER_BYTES {
            return Err(EgressError::Blocked(
                "request headers exceed 64 KiB".to_owned(),
            ));
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        lines.push(trimmed.to_owned());
    }
    Ok(lines)
}

async fn send_error(stream: &mut TcpStream, status: u16, msg: &str) {
    let resp = format!(
        "HTTP/1.1 {status} Forbidden\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        msg.len(),
        msg
    );
    let _ = stream.write_all(resp.as_bytes()).await;
}

fn parse_host_port(authority: &str, default_port: u16) -> Result<(String, u16), EgressError> {
    let trimmed = authority.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest
            .find(']')
            .ok_or_else(|| EgressError::InvalidUrl("unclosed IPv6 bracket".to_owned()))?;
        let host = &rest[..end];
        let tail = &rest[end + 1..];
        let port = if let Some(p) = tail.strip_prefix(':') {
            p.parse::<u16>()
                .map_err(|_| EgressError::InvalidUrl("invalid port".to_owned()))?
        } else if tail.is_empty() {
            default_port
        } else {
            return Err(EgressError::InvalidUrl("invalid authority".to_owned()));
        };
        return Ok((host.to_owned(), port));
    }
    if let Some((h, p)) = trimmed.rsplit_once(':') {
        let port = p
            .parse::<u16>()
            .map_err(|_| EgressError::InvalidUrl("invalid port".to_owned()))?;
        return Ok((h.to_owned(), port));
    }
    Ok((trimmed.to_owned(), default_port))
}

async fn handle_client(
    stream: TcpStream,
    policy: Arc<EgressPolicy>,
    tunnel_timeout: Duration,
) -> Result<(), EgressError> {
    let mut reader = BufReader::new(stream);
    let lines = read_head(&mut reader).await?;
    let Some(req_line) = lines.first() else {
        return Ok(());
    };
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let version = parts.next().unwrap_or("HTTP/1.1");

    // Smuggling check on headers
    let mut content_length: Option<usize> = None;
    let mut has_te = false;
    for h in &lines[1..] {
        if let Some((k, v)) = h.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vl = v.trim();
            if kl == "content-length" {
                let cl = vl
                    .parse::<usize>()
                    .map_err(|_| EgressError::Blocked("invalid Content-Length".to_owned()))?;
                if let Some(prev) = content_length
                    && prev != cl
                {
                    return Err(EgressError::Blocked(
                        "conflicting Content-Length".to_owned(),
                    ));
                }
                content_length = Some(cl);
            } else if kl == "transfer-encoding" {
                has_te = true;
            }
        }
    }
    if has_te && content_length.is_some() {
        let mut inner = reader.into_inner();
        send_error(
            &mut inner,
            400,
            "ambiguous Content-Length + Transfer-Encoding",
        )
        .await;
        return Ok(());
    }
    if let Some(cl) = content_length
        && cl > MAX_HTTP_BODY_BYTES
    {
        let mut inner = reader.into_inner();
        send_error(&mut inner, 413, "request body too large").await;
        return Ok(());
    }

    if method.eq_ignore_ascii_case("CONNECT") {
        let (host, port) = match parse_host_port(target, 443) {
            Ok(hp) => hp,
            Err(e) => {
                let mut inner = reader.into_inner();
                send_error(&mut inner, 400, &e.to_string()).await;
                return Ok(());
            }
        };
        let pinned_ip = match resolve_and_pin(&host, port, &policy, Some("https"), None).await {
            Ok(ip) => ip,
            Err(e) => {
                let mut inner = reader.into_inner();
                send_error(&mut inner, 403, &e.to_string()).await;
                return Ok(());
            }
        };
        let mut upstream = match tokio::time::timeout(
            CONNECT_TIMEOUT,
            TcpStream::connect(SocketAddr::new(pinned_ip, port)),
        )
        .await
        {
            Ok(Ok(s)) => s,
            _ => {
                let mut inner = reader.into_inner();
                send_error(&mut inner, 502, "upstream connect failed").await;
                return Ok(());
            }
        };
        let mut client = reader.into_inner();
        let _ = client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await;
        let _ = tokio::time::timeout(
            tunnel_timeout,
            tokio::io::copy_bidirectional(&mut client, &mut upstream),
        )
        .await;
        return Ok(());
    }

    if has_te {
        let mut inner = reader.into_inner();
        send_error(&mut inner, 501, "Transfer-Encoding is not supported").await;
        return Ok(());
    }

    // Plain HTTP proxy request
    let validated = match validate_url(target, &policy, false) {
        Ok(v) => v,
        Err(e) => {
            let mut inner = reader.into_inner();
            send_error(&mut inner, 403, &e.to_string()).await;
            return Ok(());
        }
    };
    let parsed_path = Url::parse(target)
        .map(|u| u.path().to_owned())
        .unwrap_or_else(|_| "/".to_owned());

    let pinned_ip = match resolve_and_pin(
        &validated.host,
        validated.port,
        &policy,
        Some(&validated.scheme),
        Some(&parsed_path),
    )
    .await
    {
        Ok(ip) => ip,
        Err(e) => {
            let mut inner = reader.into_inner();
            send_error(&mut inner, 403, &e.to_string()).await;
            return Ok(());
        }
    };

    let mut body_buf = Vec::new();
    if let Some(cl) = content_length
        && cl > 0
    {
        body_buf.resize(cl, 0);
        reader
            .read_exact(&mut body_buf)
            .await
            .map_err(|e| EgressError::Network(e.to_string()))?;
    }

    let mut upstream = tokio::time::timeout(
        CONNECT_TIMEOUT,
        TcpStream::connect(SocketAddr::new(pinned_ip, validated.port)),
    )
    .await
    .map_err(|_| EgressError::Network("upstream timeout".to_owned()))?
    .map_err(|e| EgressError::Network(e.to_string()))?;

    let mut req_bytes = format!("{method} {} {version}\r\n", validated.path_and_query).into_bytes();
    for h in &lines[1..] {
        if let Some((k, _)) = h.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            if kl == "proxy-connection" || kl == "proxy-authorization" {
                continue;
            }
            if kl == "connection" {
                req_bytes.extend_from_slice(b"Connection: close\r\n");
                continue;
            }
        }
        req_bytes.extend_from_slice(h.as_bytes());
        req_bytes.extend_from_slice(b"\r\n");
    }
    req_bytes.extend_from_slice(b"\r\n");
    req_bytes.extend_from_slice(&body_buf);
    upstream
        .write_all(&req_bytes)
        .await
        .map_err(|e| EgressError::Network(e.to_string()))?;

    let mut client = reader.into_inner();
    let _ = tokio::io::copy(&mut upstream, &mut client).await;
    Ok(())
}

pub async fn safe_fetch_bytes(
    raw_url: &str,
    policy: &EgressPolicy,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Vec<u8>, EgressError> {
    let mut current_url = raw_url.to_owned();
    for _hop in 0..=MAX_REDIRECT_HOPS {
        let target = validate_url(&current_url, policy, false)?;
        let parsed =
            Url::parse(&current_url).map_err(|e| EgressError::InvalidUrl(e.to_string()))?;
        let pinned_ip = resolve_and_pin(
            &target.host,
            target.port,
            policy,
            Some(&target.scheme),
            Some(parsed.path()),
        )
        .await?;

        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(RedirectPolicy::none())
            .timeout(timeout)
            .pool_max_idle_per_host(0)
            .resolve(&target.host, SocketAddr::new(pinned_ip, target.port))
            .build()
            .map_err(|e| EgressError::Network(e.to_string()))?;

        let mut resp = client
            .get(&current_url)
            .send()
            .await
            .map_err(|e| EgressError::Network(e.to_string()))?;

        if resp.status().is_redirection() {
            let loc = resp
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| EgressError::Network("redirect missing Location".to_owned()))?;
            let next = parsed
                .join(loc)
                .map_err(|e| EgressError::InvalidUrl(e.to_string()))?;
            current_url = next.to_string();
            continue;
        }

        if !resp.status().is_success() {
            return Err(EgressError::Network(format!(
                "HTTP status {}",
                resp.status()
            )));
        }

        if let Some(cl) = resp.content_length()
            && (cl as usize) > max_bytes
        {
            return Err(EgressError::BodyTooLarge(cl as usize));
        }

        let mut out = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| EgressError::Network(e.to_string()))?
        {
            if out.len() + chunk.len() > max_bytes {
                return Err(EgressError::BodyTooLarge(out.len() + chunk.len()));
            }
            out.extend_from_slice(&chunk);
        }
        return Ok(out);
    }

    Err(EgressError::Blocked("too many redirects".to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_proxy_blocks_unlisted_loopback_and_allows_allowlisted() {
        // Start a dummy local server on an unlisted port
        let blocked_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let blocked_port = blocked_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = blocked_listener.accept().await {
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK")
                    .await;
            }
        });

        // Start a dummy local server representing allowlisted endpoint
        let ok_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_port = ok_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = ok_listener.accept().await {
                let mut buf = [0u8; 512];
                let _ = s.read(&mut buf).await;
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nPONG")
                    .await;
            }
        });

        let mut policy = EgressPolicy::default();
        policy
            .loopback_allowlist
            .push(crate::policy::LoopbackAllowRule {
                scheme: "http".to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ok_port,
                allowed_path_prefixes: vec!["/health".to_owned()],
                requires_auth: false,
            });
        let policy = Arc::new(policy);

        let mut proxy = EgressProxy::start(Arc::clone(&policy)).await.unwrap();
        let proxy_client = reqwest::Client::builder()
            .proxy(reqwest::Proxy::http(proxy.proxy_url()).unwrap())
            .build()
            .unwrap();

        let denied = proxy_client
            .get(format!("http://127.0.0.1:{blocked_port}/"))
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);

        let allowed = proxy_client
            .get(format!("http://127.0.0.1:{ok_port}/health"))
            .send()
            .await
            .unwrap();
        assert_eq!(allowed.status(), reqwest::StatusCode::OK);
        assert_eq!(allowed.text().await.unwrap(), "PONG");

        proxy.shutdown();
    }

    #[tokio::test]
    async fn test_safe_fetch_blocks_redirect_to_loopback_and_enforces_cap() {
        let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_port = target_listener.local_addr().unwrap().port();

        // Allowlist only /start on ok_port, redirect to unlisted target_port -> MUST BE BLOCKED!
        let ok_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_port = ok_listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = ok_listener.accept().await {
                let mut buf = [0u8; 512];
                let _ = s.read(&mut buf).await;
                let body = format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{target_port}/secret\r\nContent-Length: 0\r\n\r\n"
                );
                let _ = s.write_all(body.as_bytes()).await;
            }
        });

        let mut policy = EgressPolicy::default();
        policy
            .loopback_allowlist
            .push(crate::policy::LoopbackAllowRule {
                scheme: "http".to_owned(),
                host: "127.0.0.1".to_owned(),
                port: ok_port,
                allowed_path_prefixes: vec!["/start".to_owned()],
                requires_auth: false,
            });

        let res = safe_fetch_bytes(
            &format!("http://127.0.0.1:{ok_port}/start"),
            &policy,
            1024,
            Duration::from_secs(5),
        )
        .await;
        assert!(matches!(res, Err(EgressError::Blocked(_))));
    }

    #[tokio::test]
    async fn test_proxy_rejects_chunked_and_times_out_idle_connect() {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = upstream.local_addr().unwrap().port();
        let _server = tokio::spawn(async move {
            loop {
                if let Ok((s, _)) = upstream.accept().await {
                    tokio::spawn(async move {
                        let _keep = s;
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    });
                }
            }
        });

        let mut policy = EgressPolicy::default();
        policy
            .loopback_allowlist
            .push(crate::policy::LoopbackAllowRule {
                scheme: "http".to_owned(),
                host: "127.0.0.1".to_owned(),
                port: up_port,
                allowed_path_prefixes: vec!["/".to_owned()],
                requires_auth: false,
            });
        policy
            .loopback_allowlist
            .push(crate::policy::LoopbackAllowRule {
                scheme: "https".to_owned(),
                host: "127.0.0.1".to_owned(),
                port: up_port,
                allowed_path_prefixes: vec!["/".to_owned()],
                requires_auth: false,
            });

        let proxy =
            EgressProxy::start_with_tunnel_timeout(Arc::new(policy), Duration::from_millis(120))
                .await
                .unwrap();

        // 1. Transfer-Encoding: chunked on plain HTTP proxy gets 501
        let mut c1 = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], proxy.port())))
            .await
            .unwrap();
        let req = format!(
            "POST http://127.0.0.1:{up_port}/upload HTTP/1.1\r\nHost: 127.0.0.1:{up_port}\r\nTransfer-Encoding: chunked\r\n\r\n"
        );
        c1.write_all(req.as_bytes()).await.unwrap();
        let mut buf = [0u8; 256];
        let n = c1.read(&mut buf).await.unwrap();
        let head = String::from_utf8_lossy(&buf[..n]);
        assert!(head.starts_with("HTTP/1.1 501"), "got: {head}");

        // 2. Idle CONNECT tunnel closes at tunnel_timeout
        let mut c2 = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], proxy.port())))
            .await
            .unwrap();
        let creq = format!(
            "CONNECT 127.0.0.1:{up_port} HTTP/1.1\r\nHost: 127.0.0.1:{up_port}\r\n\r\n"
        );
        c2.write_all(creq.as_bytes()).await.unwrap();
        let n2 = c2.read(&mut buf).await.unwrap();
        let established = String::from_utf8_lossy(&buf[..n2]);
        assert!(established.contains("200 Connection Established"));

        let mut eof_buf = [0u8; 64];
        let eof_res = tokio::time::timeout(Duration::from_secs(2), c2.read(&mut eof_buf))
            .await
            .expect("tunnel should close before 2s")
            .unwrap();
        assert_eq!(eof_res, 0);
    }
}
