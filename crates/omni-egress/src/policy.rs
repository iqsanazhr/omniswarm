use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::OnceLock;

use ipnet::{IpNet, Ipv4Net, Ipv6Net};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

#[derive(Debug, Error)]
pub enum EgressError {
    #[error("SSRF policy blocked URL: {0}")]
    Blocked(String),
    #[error("invalid URL: {0}")]
    InvalidUrl(String),
    #[error("DNS resolution failed for {host}: {reason}")]
    DnsFailed { host: String, reason: String },
    #[error("network/proxy error: {0}")]
    Network(String),
    #[error("response body exceeded limit ({0} bytes)")]
    BodyTooLarge(usize),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoopbackAllowRule {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub allowed_path_prefixes: Vec<String>,
    pub requires_auth: bool,
}

#[derive(Debug, Clone)]
pub struct EgressPolicy {
    pub loopback_allowlist: Vec<LoopbackAllowRule>,
}

impl Default for EgressPolicy {
    fn default() -> Self {
        Self {
            loopback_allowlist: vec![
                LoopbackAllowRule {
                    scheme: "http".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 8768,
                    allowed_path_prefixes: vec![
                        "/".to_owned(),
                        "/health".to_owned(),
                        "/api/".to_owned(),
                        "/static/".to_owned(),
                        "/login".to_owned(),
                        "/logout".to_owned(),
                    ],
                    requires_auth: true,
                },
                LoopbackAllowRule {
                    scheme: "http".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 8767,
                    allowed_path_prefixes: vec!["/health".to_owned()],
                    requires_auth: false,
                },
            ],
        }
    }
}

#[derive(Debug, Clone)]
pub struct ValidatedTarget {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub path_and_query: String,
    pub is_allowlisted_loopback: bool,
}

fn private_networks() -> &'static Vec<IpNet> {
    static NETS: OnceLock<Vec<IpNet>> = OnceLock::new();
    NETS.get_or_init(|| {
        let cidrs = [
            "0.0.0.0/8",
            "10.0.0.0/8",
            "100.64.0.0/10",
            "127.0.0.0/8",
            "169.254.0.0/16",
            "172.16.0.0/12",
            "192.0.0.0/24",
            "192.0.2.0/24",
            "192.88.99.0/24",
            "192.168.0.0/16",
            "198.18.0.0/15",
            "198.51.100.0/24",
            "203.0.113.0/24",
            "224.0.0.0/4",
            "240.0.0.0/4",
            "255.255.255.255/32",
            "::/128",
            "::1/128",
            "::ffff:0:0/96",
            "64:ff9b::/96",
            "100::/64",
            "2001::/32",
            "2001:10::/28",
            "2001:20::/28",
            "2001:db8::/32",
            "fc00::/7",
            "fe80::/10",
            "ff00::/8",
        ];
        cidrs
            .iter()
            .map(|c| {
                c.parse::<IpNet>()
                    .or_else(|_| c.parse::<Ipv4Net>().map(IpNet::V4))
                    .or_else(|_| c.parse::<Ipv6Net>().map(IpNet::V6))
                    .expect("valid static CIDR")
            })
            .collect()
    })
}

pub fn is_private_ip(ip: IpAddr) -> bool {
    if let IpAddr::V6(v6) = ip
        && let Some(v4) = v6.to_ipv4_mapped()
    {
        return is_private_ip(IpAddr::V4(v4));
    }
    private_networks().iter().any(|net| net.contains(&ip))
}

pub fn normalize_host(host: &str) -> String {
    let mut h = host.trim().to_ascii_lowercase();
    if h.starts_with('[') && h.ends_with(']') && h.len() >= 2 {
        h = h[1..h.len() - 1].to_owned();
    }
    h.trim_end_matches('.').to_owned()
}

pub fn is_blocked_hostname(host: &str) -> bool {
    let h = normalize_host(host);
    if h.is_empty() {
        return true;
    }
    if h == "localhost" || h.starts_with("localhost.") {
        return true;
    }
    if h.ends_with(".local")
        || h.ends_with(".internal")
        || h.ends_with(".corp")
        || h.ends_with(".lan")
    {
        return true;
    }
    // Reject obfuscated decimal/hex/octal IPv4 forms like 2130706433, 0x7f000001, 0177.0.0.1, 127.1
    if h.parse::<u32>().is_ok() {
        return true;
    }
    if h.starts_with("0x") && u32::from_str_radix(&h[2..], 16).is_ok() {
        return true;
    }
    let parts: Vec<&str> = h.split('.').collect();
    if parts.len() >= 2
        && parts.len() <= 4
        && parts.iter().all(|p| {
            !p.is_empty()
                && p.chars()
                    .all(|c| c.is_ascii_hexdigit() || c == 'x' || c == 'X')
        })
    {
        let is_plain_decimal_quad = parts.len() == 4
            && parts
                .iter()
                .all(|p| p.parse::<u8>().is_ok() && !(p.len() > 1 && p.starts_with('0')));
        if !is_plain_decimal_quad {
            // e.g. 127.1, 0177.0.0.1, 0x7f.0.0.1
            return true;
        }
    }
    false
}

fn match_loopback_rule(
    policy: &EgressPolicy,
    scheme: &str,
    host: &str,
    port: u16,
    path: Option<&str>,
) -> bool {
    let norm_host = normalize_host(host);
    for rule in &policy.loopback_allowlist {
        if !rule.scheme.eq_ignore_ascii_case(scheme) {
            continue;
        }
        if normalize_host(&rule.host) != norm_host || rule.port != port {
            continue;
        }
        let Some(p) = path else {
            // CONNECT tunnel only sees host:port
            return true;
        };
        if rule.allowed_path_prefixes.iter().any(|pref| {
            if pref == "/" {
                p == "/"
            } else if pref.ends_with('/') {
                p.starts_with(pref)
            } else {
                p == pref || p.starts_with(&format!("{pref}/"))
            }
        }) {
            return true;
        }
    }
    false
}

pub fn validate_url(
    raw_url: &str,
    policy: &EgressPolicy,
    allow_ws: bool,
) -> Result<ValidatedTarget, EgressError> {
    let parsed = Url::parse(raw_url).map_err(|e| EgressError::InvalidUrl(e.to_string()))?;
    let scheme = parsed.scheme().to_ascii_lowercase();
    let allowed = if allow_ws {
        matches!(scheme.as_str(), "http" | "https" | "ws" | "wss")
    } else {
        matches!(scheme.as_str(), "http" | "https")
    };
    if !allowed {
        return Err(EgressError::Blocked(format!(
            "disallowed URL scheme '{scheme}'"
        )));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(EgressError::Blocked(
            "embedded URL credentials are blocked".to_owned(),
        ));
    }
    let raw_host = parsed
        .host_str()
        .ok_or_else(|| EgressError::InvalidUrl("missing host".to_owned()))?;
    let host = normalize_host(raw_host);
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| EgressError::InvalidUrl("missing port".to_owned()))?;

    let path_and_query = match parsed.query() {
        Some(q) => format!("{}?{}", parsed.path(), q),
        None => parsed.path().to_owned(),
    };

    if match_loopback_rule(policy, &scheme, &host, port, Some(parsed.path())) {
        return Ok(ValidatedTarget {
            scheme,
            host,
            port,
            path_and_query,
            is_allowlisted_loopback: true,
        });
    }

    if is_blocked_hostname(&host) {
        return Err(EgressError::Blocked(format!("blocked hostname '{host}'")));
    }

    if let Ok(ip) = host.parse::<IpAddr>()
        && is_private_ip(ip)
    {
        return Err(EgressError::Blocked(format!(
            "private/reserved IP literal '{ip}' is blocked"
        )));
    }

    Ok(ValidatedTarget {
        scheme,
        host,
        port,
        path_and_query,
        is_allowlisted_loopback: false,
    })
}

pub fn validate_resolved_ips(
    host: &str,
    port: u16,
    ips: &[IpAddr],
    policy: &EgressPolicy,
    scheme_opt: Option<&str>,
    path_opt: Option<&str>,
) -> Result<IpAddr, EgressError> {
    let norm_host = normalize_host(host);
    if ips.is_empty() {
        return Err(EgressError::DnsFailed {
            host: norm_host,
            reason: "no addresses returned".to_owned(),
        });
    }

    if let Some(scheme) = scheme_opt
        && match_loopback_rule(policy, scheme, &norm_host, port, path_opt)
    {
        // Even for allowlisted loopback, every IP must be loopback 127.0.0.1 / ::1
        let loopback_ip = ips
            .iter()
            .copied()
            .find(|ip| {
                *ip == IpAddr::V4(Ipv4Addr::LOCALHOST) || *ip == IpAddr::V6(Ipv6Addr::LOCALHOST)
            })
            .ok_or_else(|| {
                EgressError::Blocked("allowlisted loopback must resolve to loopback IP".to_owned())
            })?;
        return Ok(loopback_ip);
    }

    // Fail-closed: if ANY resolved record is private/reserved, reject the entire host (defeats DNS rebinding)
    let mut preferred: Option<IpAddr> = None;
    for &ip in ips {
        if is_private_ip(ip) {
            return Err(EgressError::Blocked(format!(
                "'{norm_host}' resolved to private/reserved address '{ip}' (DNS rebinding protection)"
            )));
        }
        if preferred.is_none() || (preferred.is_some_and(|p| p.is_ipv6()) && ip.is_ipv4()) {
            preferred = Some(ip);
        }
    }

    preferred.ok_or_else(|| EgressError::DnsFailed {
        host: norm_host,
        reason: "no valid public IP".to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_private_cidrs_ipv4_mapped_and_obfuscated_hosts() {
        assert!(is_private_ip("127.0.0.1".parse().unwrap()));
        assert!(is_private_ip("10.1.2.3".parse().unwrap()));
        assert!(is_private_ip("100.64.0.1".parse().unwrap()));
        assert!(is_private_ip("169.254.169.254".parse().unwrap()));
        assert!(is_private_ip("172.16.0.1".parse().unwrap()));
        assert!(is_private_ip("192.168.1.1".parse().unwrap()));
        assert!(is_private_ip("::1".parse().unwrap()));
        assert!(is_private_ip("::ffff:127.0.0.1".parse().unwrap()));
        assert!(is_private_ip("fe80::1".parse().unwrap()));
        assert!(!is_private_ip("8.8.8.8".parse().unwrap()));

        assert!(is_blocked_hostname("localhost"));
        assert!(is_blocked_hostname("metadata.google.internal"));
        assert!(is_blocked_hostname("2130706433"));
        assert!(is_blocked_hostname("0x7f000001"));
        assert!(is_blocked_hostname("127.1"));
        assert!(!is_blocked_hostname("93.184.216.34"));
        assert!(!is_blocked_hostname("gemini.google.com"));
    }

    #[test]
    fn test_dns_rebinding_mixed_public_private_rejected() {
        let policy = EgressPolicy::default();
        let ips: Vec<IpAddr> = vec![
            "93.184.216.34".parse().unwrap(),
            "127.0.0.1".parse().unwrap(),
        ];
        assert!(
            validate_resolved_ips(
                "evil.example.com",
                443,
                &ips,
                &policy,
                Some("https"),
                Some("/")
            )
            .is_err()
        );
    }

    #[test]
    fn test_loopback_allowlist_strictness() {
        let policy = EgressPolicy::default();
        assert!(validate_url("http://127.0.0.1:8767/health", &policy, false).is_ok());
        assert!(validate_url("http://127.0.0.1:8767/mcp", &policy, false).is_err());
        assert!(validate_url("http://127.0.0.1:9999/", &policy, false).is_err());
        assert!(validate_url("http://user:pass@example.com/", &policy, false).is_err());
        assert!(validate_url("file:///etc/passwd", &policy, false).is_err());
    }
}
