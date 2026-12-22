pub mod config;
pub mod db;
pub mod file_io;
pub mod security;
pub mod tailscale;
pub mod tool_registry;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub use config::{ConfigError, OmniConfig, PolicyAction, ScopeMode};
pub use db::{DbError, OmniDb};
pub use tool_registry::{RiskTier, ScopeKind, ToolRegistry, ToolSource, ToolSpec};
