use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MappingDecision {
    Owned,
    Free,
    ConflictRefused(String),
    ForeignPrivateNoEscalate(String),
}

pub fn validate_https_port(port: u16) -> Result<(), String> {
    if matches!(port, 443 | 8443 | 10000) {
        Ok(())
    } else {
        Err(format!(
            "tunnel.https_port must be 443, 8443, or 10000 (got {port})"
        ))
    }
}

pub fn format_public_url(dns_name: &str, https_port: u16) -> String {
    let host = dns_name.trim().trim_end_matches('.');
    if https_port == 443 {
        format!("https://{host}")
    } else {
        format!("https://{host}:{https_port}")
    }
}

fn find_port_proxy_target(status_json: &Value, https_port: u16) -> Option<String> {
    let port_key = https_port.to_string();
    let web = status_json.get("Web")?.as_object()?;
    for (host_port, site) in web {
        if (host_port == &port_key || host_port.ends_with(&format!(":{port_key}")))
            && let Some(proxy) = site
                .get("Handlers")
                .and_then(|h| h.get("/"))
                .and_then(|root| root.get("Proxy"))
                .and_then(Value::as_str)
        {
            return Some(proxy.to_owned());
        }
    }
    None
}

fn is_agent_target(proxy_url: &str, target_port: u16) -> bool {
    let expected_http = format!("http://127.0.0.1:{target_port}");
    let expected_localhost = format!("http://localhost:{target_port}");
    let normalized = proxy_url.trim().trim_end_matches('/');
    normalized == expected_http || normalized == expected_localhost
}

pub fn check_mapping_conflict(
    serve_json: &Value,
    funnel_json: &Value,
    https_port: u16,
    target_port: u16,
    expose: &str,
    force_overwrite: bool,
) -> MappingDecision {
    let existing_funnel = find_port_proxy_target(funnel_json, https_port);
    let existing_serve = find_port_proxy_target(serve_json, https_port);

    if expose == "public" {
        if let Some(ref p) = existing_serve
            && !is_agent_target(p, target_port)
        {
            return MappingDecision::ForeignPrivateNoEscalate(format!(
                "Port {https_port} has a foreign private Serve mapping ({p}); refusing to escalate to public Funnel."
            ));
        }
        if let Some(ref p) = existing_funnel {
            if is_agent_target(p, target_port) {
                return MappingDecision::Owned;
            }
            if !force_overwrite {
                return MappingDecision::ConflictRefused(format!(
                    "Port {https_port} is already used by foreign Funnel mapping ({p})."
                ));
            }
        }
        return MappingDecision::Free;
    }

    if let Some(ref p) = existing_serve {
        if is_agent_target(p, target_port) {
            return MappingDecision::Owned;
        }
        if !force_overwrite {
            return MappingDecision::ConflictRefused(format!(
                "Port {https_port} is already used by foreign Serve mapping ({p})."
            ));
        }
    }
    if let Some(ref p) = existing_funnel
        && !is_agent_target(p, target_port)
        && !force_overwrite
    {
        return MappingDecision::ConflictRefused(format!(
            "Port {https_port} is already used by foreign Funnel mapping ({p})."
        ));
    }

    MappingDecision::Free
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_inc001_tailscale_conflict_and_no_escalate() {
        assert_eq!(
            format_public_url("pc.tailnet.ts.net.", 443),
            "https://pc.tailnet.ts.net"
        );
        assert_eq!(
            format_public_url("pc.tailnet.ts.net", 8443),
            "https://pc.tailnet.ts.net:8443"
        );

        let empty = json!({});
        let opencode_serve = json!({
            "Web": { "pc.ts.net:443": { "Handlers": { "/": { "Proxy": "http://127.0.0.1:4096" } } } }
        });
        assert!(matches!(
            check_mapping_conflict(&opencode_serve, &empty, 443, 8767, "public", true),
            MappingDecision::ForeignPrivateNoEscalate(_)
        ));

        let own_funnel = json!({
            "Web": { "pc.ts.net:8443": { "Handlers": { "/": { "Proxy": "http://127.0.0.1:8767" } } } }
        });
        assert_eq!(
            check_mapping_conflict(&empty, &own_funnel, 8443, 8767, "public", false),
            MappingDecision::Owned
        );
    }
}
