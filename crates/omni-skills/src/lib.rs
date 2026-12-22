pub mod compaction;
pub mod frontmatter;
pub mod hooks;
pub mod indexer;
pub mod rules;
pub mod tool_search;

pub use compaction::{
    CompactOutput, ContextSnippet, compact_messages_grapheme_safe, compact_tool_output, ctx_query,
};
pub use frontmatter::{SkillFrontmatter, parse_skill_frontmatter};
pub use hooks::{HookEvent, HookHandler, HooksConfig};
pub use indexer::{
    LoadedSkill, RootKind, SkillError, SkillHit, SkillIndex, SkillRoot, SyncStats, TrustTier,
    discover_skill_roots,
};
pub use rules::{LoadedRule, condense_rule_markdown, load_plugin_rules, load_workspace_rules};
pub use tool_search::ToolSearchIndex;

pub fn ready() -> bool {
    true
}
