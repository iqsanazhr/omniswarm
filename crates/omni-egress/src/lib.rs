pub mod policy;
pub mod proxy;

pub use policy::{
    EgressError, EgressPolicy, LoopbackAllowRule, ValidatedTarget, is_blocked_hostname,
    is_private_ip, validate_resolved_ips, validate_url,
};
pub use proxy::{EgressProxy, safe_fetch_bytes};

pub fn ready() -> bool {
    true
}
