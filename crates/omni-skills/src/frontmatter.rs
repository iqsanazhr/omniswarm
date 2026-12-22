#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkillFrontmatter {
    pub name: Option<String>,
    pub description: Option<String>,
    pub license: Option<String>,
    pub compatibility: Option<String>,
}

fn unquote_yaml_scalar(val: &str) -> String {
    let t = val.trim();
    if t.len() >= 2
        && ((t.starts_with('"') && t.ends_with('"')) || (t.starts_with('\'') && t.ends_with('\'')))
    {
        return t[1..t.len() - 1].trim().to_owned();
    }
    t.to_owned()
}

pub fn parse_skill_frontmatter(raw: &str) -> (SkillFrontmatter, &str) {
    let text = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let mut lines = text.split_inclusive('\n');
    let Some(first_line) = lines.next() else {
        return (SkillFrontmatter::default(), text);
    };

    if first_line.trim() != "---" {
        return (SkillFrontmatter::default(), text);
    }

    let mut fm_end_byte: Option<usize> = None;
    let mut offset = first_line.len();
    for line in lines {
        if line.trim() == "---" {
            fm_end_byte = Some(offset);
            offset += line.len();
            break;
        }
        offset += line.len();
    }

    let Some(fm_end) = fm_end_byte else {
        // Fallback: truncated header buffer (e.g. 4 KiB read) — parse as much YAML as present
        let fm_slice = &text[first_line.len()..];
        return (parse_yaml_kv(fm_slice), "");
    };

    let fm_slice = &text[first_line.len()..fm_end];
    let body = &text[offset..];
    (parse_yaml_kv(fm_slice), body)
}

fn parse_yaml_kv(yaml: &str) -> SkillFrontmatter {
    let mut out = SkillFrontmatter::default();
    let lines: Vec<&str> = yaml.lines().collect();
    let mut i = 0usize;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        // Top-level key only (no leading indentation)
        if line.starts_with(' ') || line.starts_with('\t') {
            i += 1;
            continue;
        }
        let Some((k_raw, v_raw)) = line.split_once(':') else {
            i += 1;
            continue;
        };
        let key = k_raw.trim().to_ascii_lowercase();
        let val_trimmed = v_raw.trim();

        let value = if matches!(val_trimmed, ">" | ">-" | "|" | "|-" | "|+") {
            let mut block_lines = Vec::new();
            i += 1;
            while i < lines.len() {
                let next_line = lines[i];
                if next_line.trim().is_empty() {
                    block_lines.push(String::new());
                    i += 1;
                    continue;
                }
                if next_line.starts_with(' ') || next_line.starts_with('\t') {
                    block_lines.push(next_line.trim().to_owned());
                    i += 1;
                } else {
                    break;
                }
            }
            block_lines
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        } else {
            i += 1;
            unquote_yaml_scalar(val_trimmed)
        };

        if value.is_empty() {
            continue;
        }
        match key.as_str() {
            "name" => out.name = Some(value),
            "description" => out.description = Some(value),
            "license" => out.license = Some(value),
            "compatibility" => out.compatibility = Some(value),
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_handles_trailing_space_crlf_and_multiline_yaml() {
        let raw = "\u{feff}--- \r\nname: \"animejs-animation\"\r\ndescription: >-\r\n  Advanced JS animation\r\n  for high-FPS web.\r\n--- \r\n# Body\r\nHello";
        let (fm, body) = parse_skill_frontmatter(raw);
        assert_eq!(fm.name.as_deref(), Some("animejs-animation"));
        assert_eq!(
            fm.description.as_deref(),
            Some("Advanced JS animation for high-FPS web.")
        );
        assert!(body.starts_with("# Body"));
    }
}
