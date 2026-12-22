pub mod cdp_browser;
pub mod executor;
pub mod fs_tools;
pub mod git_obsidian;
pub mod gui_tools;
pub mod mcp_hub;
pub mod meta_tools;
pub mod plugins;
pub mod sys_tools;
pub mod undo;

pub use executor::{ApprovalWaiters, ToolExecResult, ToolExecutor};
pub use mcp_hub::{ExternalMcpServerCfg, McpHub};
pub use meta_tools::{
    DEFAULT_MCP_COMPACT_THRESHOLD_BYTES, execute_meta_tool, is_meta_tool,
    maybe_compact_mcp_output, meta_tool_specs, sanitize_mcp_schema,
};
pub use plugins::{DiscoveredPlugin, PluginEnableResult};
pub use sys_tools::{current_process_rss_mb, get_system_snapshot};
pub use undo::{UndoEntry, UndoManager};

pub fn ready() -> bool {
    true
}
