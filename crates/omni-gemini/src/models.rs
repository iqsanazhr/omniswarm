use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ModelError {
    #[error("Invalid think level: {0}")]
    InvalidThinkLevel(String),
}

#[derive(Debug, Clone, Serialize)]
pub struct ModelDef {
    pub id: &'static str,
    pub display_name: &'static str,
    pub mode_id: i64,
    pub mode_label: &'static str,
    pub default_think: i64,
    pub primary_web: bool,
    pub supports_thinking_level: bool,
    pub description: &'static str,
    pub extra_fields: &'static [(usize, i64)],
}

pub const MODELS: &[ModelDef] = &[
    ModelDef {
        id: "gemini-auto",
        display_name: "Auto",
        mode_id: 4,
        mode_label: "Auto",
        default_think: 4,
        primary_web: true,
        supports_thinking_level: false,
        description: "Adapts to your needs",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-helium",
        display_name: "Helium",
        mode_id: 1,
        mode_label: "Everyday help",
        default_think: 1,
        primary_web: true,
        supports_thinking_level: true,
        description: "Everyday help (Gemini Helium, Thinking: Low/Medium/High)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-4-hydrogen",
        display_name: "4 Hydrogen",
        mode_id: 1,
        mode_label: "Everyday help",
        default_think: 1,
        primary_web: true,
        supports_thinking_level: false,
        description: "Everyday help (Gemini 4 Hydrogen)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-4-neon",
        display_name: "4 Neon",
        mode_id: 3,
        mode_label: "Deeper analysis",
        default_think: 1,
        primary_web: true,
        supports_thinking_level: true,
        description: "Deeper analysis (Gemini 4 Neon, Thinking: Low/Medium/High)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-4-carbon",
        display_name: "4 Carbon",
        mode_id: 8,
        mode_label: "Code & complex work",
        default_think: 2,
        primary_web: true,
        supports_thinking_level: true,
        description: "Code & complex work (Gemini 4 Carbon, requires Ultra tier)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-3.7-flash",
        display_name: "3.7 Flash",
        mode_id: 1,
        mode_label: "Fast",
        default_think: 4,
        primary_web: false,
        supports_thinking_level: false,
        description: "Latest all-around model (Gemini 3.7 Flash)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-3.6-flash",
        display_name: "3.6 Flash",
        mode_id: 1,
        mode_label: "Fast",
        default_think: 4,
        primary_web: false,
        supports_thinking_level: false,
        description: "All-around model (Gemini 3.6 Flash)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-3.5-flash",
        display_name: "3.5 Flash",
        mode_id: 1,
        mode_label: "Fast",
        default_think: 4,
        primary_web: false,
        supports_thinking_level: false,
        description: "Alias for gemini-3.6-flash (backend upgraded)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-3.5-flash-thinking",
        display_name: "3.5 Flash Thinking",
        mode_id: 2,
        mode_label: "Thinking",
        default_think: 0,
        primary_web: false,
        supports_thinking_level: false,
        description: "Deep thinking mode, longest output (~20k chars)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-3.1-pro",
        display_name: "3.1 Pro",
        mode_id: 3,
        mode_label: "Pro",
        default_think: 4,
        primary_web: false,
        supports_thinking_level: false,
        description: "Pro model (requires cookie for real routing)",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-3.1-pro-enhanced",
        display_name: "3.1 Pro Enhanced",
        mode_id: 3,
        mode_label: "Pro+",
        default_think: 4,
        primary_web: false,
        supports_thinking_level: false,
        description: "Pro with enhanced output (experimental)",
        extra_fields: &[(31, 2), (80, 3)],
    },
    ModelDef {
        id: "gemini-3.5-flash-thinking-lite",
        display_name: "3.5 Thinking Lite",
        mode_id: 5,
        mode_label: "Thinking Lite",
        default_think: 0,
        primary_web: false,
        supports_thinking_level: false,
        description: "Dynamic thinking with adaptive depth",
        extra_fields: &[],
    },
    ModelDef {
        id: "gemini-flash-lite",
        display_name: "Flash Lite",
        mode_id: 6,
        mode_label: "Flash Lite",
        default_think: 4,
        primary_web: false,
        supports_thinking_level: false,
        description: "Lightweight fast model",
        extra_fields: &[],
    },
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedModel {
    pub name: String,
    pub mode_id: i64,
    pub think_mode: i64,
    pub extra_fields: BTreeMap<usize, i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bard_mode_id: Option<String>,
    pub mode_category_name: String,
    pub thinking_level_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_variant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_variant_id: Option<String>,
    #[serde(default)]
    pub task_mode: bool,
}

pub fn mode_id_to_category_name(mode_id: i64) -> &'static str {
    match mode_id {
        1 => "MODE_CATEGORY_FAST",
        2 => "MODE_CATEGORY_THINKING",
        3 => "MODE_CATEGORY_PRO",
        4 => "MODE_CATEGORY_AUTO",
        5 => "MODE_CATEGORY_FAST_DYNAMIC_THINKING",
        6 => "MODE_CATEGORY_FLASH_LITE",
        7 => "MODE_CATEGORY_FLASH_PLUS",
        8 => "MODE_CATEGORY_ULTRA",
        _ => "MODE_CATEGORY_AUTO",
    }
}

pub fn think_mode_to_level_name(think_mode: i64) -> &'static str {
    match think_mode {
        1 => "THINKING_LEVEL_STANDARD",
        2 => "THINKING_LEVEL_EXTENDED",
        3 => "THINKING_LEVEL_DEEP_THINK",
        4 => "THINKING_LEVEL_MEDIUM",
        _ => "THINKING_LEVEL_STANDARD",
    }
}

pub fn default_bard_mode_id(model_id: &str) -> Option<&'static str> {
    match model_id.trim().to_ascii_lowercase().as_str() {
        "gemini-helium" | "gemini-4-hydrogen" => Some("56fdd199312815e2"),
        "gemini-4-neon" | "gemini-3.1-pro" => Some("e6fa609c3fa255c0"),
        "gemini-auto" => Some("8c46e95b1a07cecc"),
        _ => None,
    }
}

pub fn find_model(name: &str) -> Option<&'static ModelDef> {
    let norm = name.trim().to_ascii_lowercase();
    if let Some(exact) = MODELS.iter().find(|m| m.id == norm) {
        return Some(exact);
    }
    let canonical = match norm.as_str() {
        "helium" | "gemini-4-helium" => "gemini-helium",
        "4-hydrogen" | "hydrogen" | "everyday" => "gemini-4-hydrogen",
        "4-neon" | "neon" | "deeper" => "gemini-4-neon",
        "4-carbon" | "carbon" | "ultra" | "gemini-ultra" => "gemini-4-carbon",
        "fast" | "gemini-fast" | "gemini-3-flash" | "gemini-3.0-flash" | "gemini-2.5-flash" => {
            "gemini-3.7-flash"
        }
        "thinking"
        | "gemini-thinking"
        | "gemini-3-thinking"
        | "gemini-3.0-thinking"
        | "gemini-2.5-flash-thinking"
        | "gemini-2.5-pro-thinking" => "gemini-3.5-flash-thinking",
        "pro" | "gemini-pro" | "gemini-3-pro" | "gemini-3.0-pro" | "gemini-2.5-pro" => {
            "gemini-3.1-pro"
        }
        "auto" => "gemini-auto",
        "dynamic-thinking" | "thinking-lite" => "gemini-3.5-flash-thinking-lite",
        "flash-lite" | "gemini-2.5-flash-lite" | "gemini-3-flash-lite" => "gemini-flash-lite",
        _ => return None,
    };
    MODELS.iter().find(|m| m.id == canonical)
}

fn parse_think_level(raw: &str) -> Result<i64, ModelError> {
    let norm = raw.trim().to_ascii_lowercase();
    match norm.as_str() {
        "low" | "standard" => Ok(1),
        "medium" | "med" => Ok(4),
        "high" | "extended" => Ok(2),
        "xhigh" | "max" | "deep" | "deep_think" | "deep-think" => Ok(3),
        _ => norm
            .parse::<i64>()
            .map_err(|_| ModelError::InvalidThinkLevel(raw.to_owned())),
    }
}

/// Split trailing effort suffix (e.g. `gemini-4-carbon-max`, `gemini-4-neon-high`)
/// unless the full string is already a known exact model ID.
pub fn split_model_and_effort_suffix<'a>(
    raw: &'a str,
    catalog: Option<&AccountCatalog>,
) -> (&'a str, Option<i64>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (trimmed, None);
    }
    if find_model(trimmed).is_some()
        || catalog.is_some_and(|c| find_catalog_model(c, trimmed).is_some())
    {
        return (trimmed, None);
    }
    const SUFFIXES: &[(&str, i64)] = &[
        ("-deep-think", 3),
        ("-xhigh", 3),
        ("-max", 3),
        ("-deep", 3),
        ("-high", 2),
        ("-medium", 4),
        ("-med", 4),
        ("-low", 1),
    ];
    let lower = trimmed.to_ascii_lowercase();
    for &(suf, level) in SUFFIXES {
        if lower.ends_with(suf) && trimmed.len() > suf.len() {
            let base = &trimmed[..trimmed.len() - suf.len()];
            if !base.is_empty() {
                return (base, Some(level));
            }
        }
    }
    (trimmed, None)
}

use crate::types::{AccountCatalog, AccountModel};

pub fn resolve_model(model_name: &str, default: &str) -> Result<ResolvedModel, ModelError> {
    resolve_model_with_catalog(model_name, default, None)
}

fn find_catalog_model<'a>(
    catalog: &'a AccountCatalog,
    name: &str,
) -> Option<&'a AccountModel> {
    let norm = name.trim().to_ascii_lowercase();
    if norm.is_empty() {
        return None;
    }
    if let Some(m) = catalog
        .available_models
        .iter()
        .find(|m| !m.locked && m.id.eq_ignore_ascii_case(&norm))
    {
        return Some(m);
    }
    if let Some(m) = catalog
        .available_models
        .iter()
        .find(|m| !m.locked && m.display_name.eq_ignore_ascii_case(&norm))
    {
        return Some(m);
    }
    let alias_id = match norm.as_str() {
        "auto" => "gemini-auto",
        "helium" | "gemini-helium" => "gemini-helium",
        "4-hydrogen" | "hydrogen" | "everyday" => "gemini-4-hydrogen",
        "4-neon" | "neon" | "deeper" => "gemini-4-neon",
        "4-carbon" | "carbon" | "ultra" | "gemini-ultra" => "gemini-4-carbon",
        "nano-banana" | "nano-banana-pro" | "gemini-image" | "imagen-3" => {
            return catalog
                .available_models
                .iter()
                .find(|m| !m.locked && m.id == "gemini-4-neon")
                .or_else(|| {
                    catalog
                        .available_models
                        .iter()
                        .find(|m| !m.locked && m.id == "gemini-4-hydrogen")
                })
                .or_else(|| catalog.available_models.iter().find(|m| !m.locked));
        }
        s if s.starts_with("gpt-5")
            || s.contains("codex")
            || s.starts_with("o1")
            || s.starts_with("o3")
            || s.starts_with("o4")
            || s.starts_with("claude-opus")
            || s.starts_with("claude-sonnet")
            || s.contains("2.5-pro")
            || s.contains("3-pro") =>
        {
            "gemini-4-neon"
        }
        s if s.starts_with("gpt-4")
            || s.starts_with("claude-haiku")
            || s.contains("flash")
            || s.contains("mini")
            || s.contains("nano") =>
        {
            "gemini-helium"
        }
        _ => return None,
    };
    catalog
        .available_models
        .iter()
        .find(|m| !m.locked && m.id == alias_id)
}

pub fn is_image_model(name: &str) -> bool {
    let base = name
        .trim()
        .split('@')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    matches!(
        base.as_str(),
        "nano-banana"
            | "nano-banana-pro"
            | "gemini-image"
            | "imagen-3"
            | "imagen-3.0"
            | "imagen-3.0-generate-002"
    )
}

pub fn resolve_model_with_catalog(
    model_name: &str,
    default: &str,
    catalog: Option<&AccountCatalog>,
) -> Result<ResolvedModel, ModelError> {
    let mut base_name = model_name;
    let mut think_override: Option<i64> = None;

    if let Some((left, right)) = model_name.rsplit_once("@think=") {
        think_override = Some(parse_think_level(right)?);
        base_name = left;
    }

    let mut task_mode = false;
    if let Some(stripped) = base_name
        .trim()
        .strip_suffix("-task")
        .or_else(|| base_name.trim().strip_suffix("-TASK"))
        && !stripped.is_empty()
    {
        base_name = stripped;
        task_mode = true;
    }

    if think_override.is_none() {
        let (stripped, suf_level) = split_model_and_effort_suffix(base_name, catalog);
        if suf_level.is_some() {
            base_name = stripped;
            think_override = suf_level;
        }
    }

    if let Some(cat) = catalog {
        if let Some(cm) = find_catalog_model(cat, base_name) {
            let mut tm = if cm.supports_thinking_level {
                think_override.unwrap_or(cm.default_think)
            } else {
                cm.default_think
            };
            // Clamp unsupported thinking levels (e.g. Deep Think on a model whose catalog only unlocks Low/Medium/High)
            // toward the closest supported effort rather than dropping High/Deep all the way to Low.
            if cm.supports_thinking_level && !cm.thinking_options.is_empty() {
                let is_valid = cm.thinking_options.iter().any(|o| o.value == tm);
                if !is_valid {
                    let preferred_order: &[i64] = match tm {
                        3 => &[2, 4, cm.default_think],
                        2 => &[4, cm.default_think],
                        4 => &[2, cm.default_think],
                        _ => &[cm.default_think],
                    };
                    if let Some(fallback_opt) = preferred_order
                        .iter()
                        .find_map(|&v| cm.thinking_options.iter().find(|o| o.value == v))
                        .or_else(|| cm.thinking_options.first())
                    {
                        tm = fallback_opt.value;
                    }
                }
            }
            let routing_variant_id = cm
                .thinking_options
                .iter()
                .find(|o| o.value == tm)
                .and_then(|o| o.routing_variant_id.clone());
            return Ok(ResolvedModel {
                name: cm.id.clone(),
                mode_id: cm.mode_id,
                think_mode: tm,
                extra_fields: BTreeMap::new(),
                bard_mode_id: cm.bard_mode_id.clone(),
                mode_category_name: if cm.mode_category.is_empty() {
                    mode_id_to_category_name(cm.mode_id).to_owned()
                } else {
                    cm.mode_category.clone()
                },
                thinking_level_name: think_mode_to_level_name(tm).to_owned(),
                mode_variant_id: cm.mode_variant_id.clone(),
                routing_variant_id,
                task_mode,
            });
        }
        if let Some(def) = find_model(base_name) {
            let mut extra_fields = BTreeMap::new();
            for &(k, v) in def.extra_fields {
                extra_fields.insert(k, v);
            }
            let tm = if def.supports_thinking_level || def.mode_id != 1 {
                think_override.unwrap_or(def.default_think)
            } else {
                def.default_think
            };
            return Ok(ResolvedModel {
                name: def.id.to_owned(),
                mode_id: def.mode_id,
                think_mode: tm,
                extra_fields,
                bard_mode_id: default_bard_mode_id(def.id).map(str::to_owned),
                mode_category_name: mode_id_to_category_name(def.mode_id).to_owned(),
                thinking_level_name: think_mode_to_level_name(tm).to_owned(),
                mode_variant_id: None,
                routing_variant_id: None,
                task_mode,
            });
        }
        let fallback_id = cat.best_default_model(default);
        if let Some(cm) = find_catalog_model(cat, &fallback_id) {
            let tm = if cm.supports_thinking_level {
                think_override.unwrap_or(cm.default_think)
            } else {
                cm.default_think
            };
            let routing_variant_id = cm
                .thinking_options
                .iter()
                .find(|o| o.value == tm)
                .and_then(|o| o.routing_variant_id.clone());
            return Ok(ResolvedModel {
                name: cm.id.clone(),
                mode_id: cm.mode_id,
                think_mode: tm,
                extra_fields: BTreeMap::new(),
                bard_mode_id: cm.bard_mode_id.clone(),
                mode_category_name: if cm.mode_category.is_empty() {
                    mode_id_to_category_name(cm.mode_id).to_owned()
                } else {
                    cm.mode_category.clone()
                },
                thinking_level_name: think_mode_to_level_name(tm).to_owned(),
                mode_variant_id: cm.mode_variant_id.clone(),
                routing_variant_id,
                task_mode,
            });
        }
    }

    let def = if is_image_model(base_name) {
        find_model("gemini-4-neon")
            .or_else(|| find_model(default))
            .unwrap_or_else(|| find_model("gemini-4-hydrogen").unwrap_or(&MODELS[0]))
    } else {
        find_model(base_name)
            .or_else(|| find_model(default))
            .unwrap_or_else(|| find_model("gemini-4-hydrogen").unwrap_or(&MODELS[0]))
    };

    let mut extra_fields = BTreeMap::new();
    for &(k, v) in def.extra_fields {
        extra_fields.insert(k, v);
    }

    let tm = if def.supports_thinking_level || def.mode_id != 1 {
        think_override.unwrap_or(def.default_think)
    } else {
        def.default_think
    };
    Ok(ResolvedModel {
        name: def.id.to_owned(),
        mode_id: def.mode_id,
        think_mode: tm,
        extra_fields,
        bard_mode_id: default_bard_mode_id(def.id).map(str::to_owned),
        mode_category_name: mode_id_to_category_name(def.mode_id).to_owned(),
        thinking_level_name: think_mode_to_level_name(tm).to_owned(),
        mode_variant_id: None,
        routing_variant_id: None,
        task_mode,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_model_parity() {
        let r1 = resolve_model("gemini-3.5-flash-thinking@think=2", "gemini-3.6-flash").unwrap();
        assert_eq!(r1.name, "gemini-3.5-flash-thinking");
        assert_eq!(r1.mode_id, 2);
        assert_eq!(r1.think_mode, 2);

        let r2 = resolve_model("gemini-3.1-pro-enhanced", "gemini-3.6-flash").unwrap();
        assert_eq!(r2.extra_fields.get(&31), Some(&2));
        assert_eq!(r2.extra_fields.get(&80), Some(&3));

        let r3 = resolve_model("unknown-model", "gemini-3.6-flash").unwrap();
        assert_eq!(r3.name, "gemini-3.6-flash");

        assert!(resolve_model("gemini-3.6-flash@think=abc", "gemini-3.6-flash").is_err());

        let pro_alias = resolve_model("gemini-2.5-pro", "gemini-3.7-flash").unwrap();
        assert_eq!(pro_alias.name, "gemini-3.1-pro");
        assert_eq!(pro_alias.mode_id, 3);

        let flash_alias = resolve_model("gemini-2.5-flash", "gemini-3.6-flash").unwrap();
        assert_eq!(flash_alias.name, "gemini-3.7-flash");
        assert_eq!(flash_alias.mode_id, 1);

        let think_alias = resolve_model("gemini-thinking", "gemini-3.6-flash").unwrap();
        assert_eq!(think_alias.name, "gemini-3.5-flash-thinking");
        assert_eq!(think_alias.mode_id, 2);

        let auto_alias = resolve_model("auto", "gemini-3.6-flash").unwrap();
        assert_eq!(auto_alias.name, "gemini-auto");
        assert_eq!(auto_alias.mode_id, 4);

        let h4 = resolve_model("gemini-4-hydrogen", "gemini-4-neon").unwrap();
        assert_eq!(h4.mode_id, 1);
        assert_eq!(h4.think_mode, 1);
        assert_eq!(h4.bard_mode_id.as_deref(), Some("56fdd199312815e2"));

        let hel = resolve_model("helium", "gemini-4-neon").unwrap();
        assert_eq!(hel.name, "gemini-helium");
        assert_eq!(hel.mode_id, 1);
        assert_eq!(hel.think_mode, 1);
        assert_eq!(hel.bard_mode_id.as_deref(), Some("56fdd199312815e2"));

        let n_def = resolve_model("gemini-4-neon", "gemini-helium").unwrap();
        assert_eq!(n_def.mode_id, 3);
        assert_eq!(n_def.think_mode, 1);
        assert_eq!(n_def.bard_mode_id.as_deref(), Some("e6fa609c3fa255c0"));

        let n_low = resolve_model("gemini-4-neon@think=low", "gemini-4-neon").unwrap();
        assert_eq!(n_low.mode_id, 3);
        assert_eq!(n_low.think_mode, 1);

        let n_med = resolve_model("gemini-4-neon@think=medium", "gemini-4-neon").unwrap();
        assert_eq!(n_med.mode_id, 3);
        assert_eq!(n_med.think_mode, 4);

        let n_high = resolve_model("gemini-4-neon@think=high", "gemini-4-neon").unwrap();
        assert_eq!(n_high.mode_id, 3);
        assert_eq!(n_high.think_mode, 2);

        let c_high = resolve_model("gemini-4-carbon@think=high", "gemini-4-neon").unwrap();
        assert_eq!(c_high.mode_id, 8);
        assert_eq!(c_high.think_mode, 2);

        let n_alias = resolve_model("neon", "gemini-4-neon").unwrap();
        assert_eq!(n_alias.name, "gemini-4-neon");
        assert_eq!(n_alias.mode_id, 3);
    }

    #[test]
    fn test_resolve_model_with_dynamic_catalog() {
        let mut cat = AccountCatalog::minimal_fallback();
        cat.available_models.push(crate::catalog::AccountModel {
            id: "gemini-4-neon".to_owned(),
            display_name: "4 Neon".to_owned(),
            mode_label: "Deeper analysis".to_owned(),
            description: "4 Neon".to_owned(),
            mode_id: 3,
            mode_category: "MODE_CATEGORY_PRO".to_owned(),
            default_think: 1,
            supports_thinking_level: true,
            thinking_options: vec![],
            bard_mode_id: None,
            mode_variant_id: None,
            locked: false,
            upsell: false,
            primary_web: true,
        });

        let r_dyn = resolve_model_with_catalog("neon@think=high", "gemini-auto", Some(&cat)).unwrap();
        assert_eq!(r_dyn.name, "gemini-4-neon");
        assert_eq!(r_dyn.mode_id, 3);
        assert_eq!(r_dyn.think_mode, 2);

        let r_fb = resolve_model_with_catalog("not-found", "gemini-4-neon", Some(&cat)).unwrap();
        assert_eq!(r_fb.name, "gemini-4-neon");

        let anon = AccountCatalog::minimal_fallback();
        let r_anon = resolve_model_with_catalog("not-found", "gemini-4-neon", Some(&anon)).unwrap();
        assert_eq!(r_anon.name, "gemini-auto");
        assert_eq!(r_anon.mode_id, 4);
    }

    #[test]
    fn test_effort_suffix_parsing_and_resolution() {
        assert_eq!(
            split_model_and_effort_suffix("gemini-4-neon-low", None),
            ("gemini-4-neon", Some(1))
        );
        assert_eq!(
            split_model_and_effort_suffix("gemini-4-neon-med", None),
            ("gemini-4-neon", Some(4))
        );
        assert_eq!(
            split_model_and_effort_suffix("gemini-4-neon-medium", None),
            ("gemini-4-neon", Some(4))
        );
        assert_eq!(
            split_model_and_effort_suffix("gemini-4-neon-high", None),
            ("gemini-4-neon", Some(2))
        );
        assert_eq!(
            split_model_and_effort_suffix("gemini-4-neon-max", None),
            ("gemini-4-neon", Some(3))
        );
        assert_eq!(
            split_model_and_effort_suffix("gemini-4-neon-deep-think", None),
            ("gemini-4-neon", Some(3))
        );

        let r_high = resolve_model("gemini-4-neon-high", "gemini-4-hydrogen").unwrap();
        assert_eq!(r_high.name, "gemini-4-neon");
        assert_eq!(r_high.think_mode, 2);

        let r_deep = resolve_model("gemini-4-neon-deep", "gemini-4-hydrogen").unwrap();
        assert_eq!(r_deep.name, "gemini-4-neon");
        assert_eq!(r_deep.think_mode, 3);

        // Explicit @think= takes precedence over suffix
        let r_override = resolve_model("gemini-4-neon-high@think=low", "gemini-4-hydrogen").unwrap();
        assert_eq!(r_override.think_mode, 1);
    }

    #[test]
    fn test_image_model_aliases() {
        assert!(is_image_model("nano-banana"));
        assert!(is_image_model("NANO-BANANA-PRO"));
        assert!(is_image_model("gemini-image"));
        assert!(is_image_model("imagen-3"));
        assert!(!is_image_model("gemini-4-neon"));

        let r = resolve_model("nano-banana", "gemini-4-hydrogen").unwrap();
        assert_eq!(r.name, "gemini-4-neon");
    }
}
