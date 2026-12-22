use std::collections::BTreeMap;

use regex::Regex;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookEvent {
    SessionStart,
    PreToolUse,
    PostToolUse,
    PreInvocation,
    PostInvocation,
    Stop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HookHandler {
    #[serde(default = "default_hook_type")]
    pub r#type: String,
    pub command: String,
    #[serde(default = "default_timeout")]
    pub timeout: u64,
}

fn default_hook_type() -> String {
    "command".to_owned()
}

fn default_timeout() -> u64 {
    30
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HookMatcherGroup {
    #[serde(default)]
    pub matcher: String,
    #[serde(default)]
    pub hooks: Vec<HookHandler>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct NamedHookSpec {
    #[serde(default = "default_enabled", alias = "enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub session_start: Vec<HookHandler>,
    #[serde(default)]
    pub pre_tool_use: Vec<HookMatcherGroup>,
    #[serde(default)]
    pub post_tool_use: Vec<HookMatcherGroup>,
    #[serde(default)]
    pub pre_invocation: Vec<HookHandler>,
    #[serde(default)]
    pub post_invocation: Vec<HookHandler>,
    #[serde(default)]
    pub stop: Vec<HookHandler>,
}

fn default_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Default)]
pub struct HooksConfig {
    pub hooks: BTreeMap<String, NamedHookSpec>,
}

impl HooksConfig {
    pub fn from_json_str(raw: &str) -> Result<Self, serde_json::Error> {
        let hooks: BTreeMap<String, NamedHookSpec> = serde_json::from_str(raw)?;
        Ok(Self { hooks })
    }

    pub fn matching_handlers(
        &self,
        event: HookEvent,
        tool_name: Option<&str>,
    ) -> Vec<&HookHandler> {
        let mut out = Vec::new();
        for spec in self.hooks.values() {
            if !spec.enabled {
                continue;
            }
            match event {
                HookEvent::SessionStart => out.extend(spec.session_start.iter()),
                HookEvent::PreInvocation => out.extend(spec.pre_invocation.iter()),
                HookEvent::PostInvocation => out.extend(spec.post_invocation.iter()),
                HookEvent::Stop => out.extend(spec.stop.iter()),
                HookEvent::PreToolUse => {
                    collect_matched(&spec.pre_tool_use, tool_name, &mut out);
                }
                HookEvent::PostToolUse => {
                    collect_matched(&spec.post_tool_use, tool_name, &mut out);
                }
            }
        }
        out
    }
}

fn collect_matched<'a>(
    groups: &'a [HookMatcherGroup],
    tool_name: Option<&str>,
    out: &mut Vec<&'a HookHandler>,
) {
    let target = tool_name.unwrap_or("");
    for g in groups {
        let pat = g.matcher.trim();
        let matched = if pat.is_empty() || pat == "*" {
            true
        } else if let Ok(re) = Regex::new(&format!("^(?:{pat})$")) {
            re.is_match(target)
        } else {
            false
        };
        if matched {
            out.extend(g.hooks.iter());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hooks_json_parsing_and_matcher() {
        let raw = r#"{
          "lint-checker": {
            "PostToolUse": [
              {"matcher": "write_file|edit_file", "hooks": [{"command": "./lint.ps1", "timeout": 10}]}
            ]
          },
          "disabled-gate": {
            "enabled": false,
            "PreToolUse": [{"matcher": "*", "hooks": [{"command": "exit 1"}]}]
          }
        }"#;
        let cfg = HooksConfig::from_json_str(raw).unwrap();
        assert_eq!(
            cfg.matching_handlers(HookEvent::PostToolUse, Some("edit_file"))
                .len(),
            1
        );
        assert_eq!(
            cfg.matching_handlers(HookEvent::PostToolUse, Some("read_file"))
                .len(),
            0
        );
        assert_eq!(
            cfg.matching_handlers(HookEvent::PreToolUse, Some("run_command"))
                .len(),
            0
        );
    }
}
