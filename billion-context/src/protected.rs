//! Tool patterns for hard protection and exceptions to the soft recent tail.
use crate::{Config, Message, MessageId, Policy};
use std::collections::HashSet;

fn matches(name: &str, pattern: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => name
            .get(..prefix.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(prefix)),
        None => name.eq_ignore_ascii_case(pattern),
    }
}

pub(crate) fn skips_recent(name: &str, cfg: &Config) -> bool {
    // Subtract from the list entries, not the expanded tool names (v0.1.219).
    !name.is_empty()
        && cfg.never_preserve_recent_tools.iter().any(|entry| {
            matches(name, entry) && !cfg.preserve_recent_tools.iter().any(|p| matches(entry, p))
        })
}

fn matches_path(path: &str, pattern: &str) -> bool {
    let (head, tail) = pattern.split_once('/').unwrap_or((pattern, "*"));
    let mut parts = path.split('/');
    matches(parts.next().unwrap(), head)
        && (tail == "*"
            || (tail
                .split('/')
                .all(|p| parts.next().is_some_and(|s| matches(s, p)))
                && parts.next().is_none()))
}

fn valid_skill(name: &str) -> bool {
    name.len() <= 128
        && name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
}

fn skill_path(tool: &str, args: &str) -> Option<String> {
    // The proxy enables serde; the dependency-free kernel can still recognize Pi file reads.
    #[cfg(feature = "serde")]
    if tool.eq_ignore_ascii_case("skill")
        && let Ok(input) = serde_json::from_str::<serde_json::Value>(args)
    {
        for key in ["skill", "name", "command"] {
            if let Some(name) = input[key].as_str().filter(|s| valid_skill(s)) {
                return Some(format!("skill/{name}"));
            }
        }
    }
    if tool.is_empty() || !args.contains(['/', '\\']) {
        return None;
    }
    // Pi loads skills through arbitrary tools, including bash. JSON doubles Windows separators.
    let mut parent = "";
    for part in args.split(['/', '\\']).filter(|p| !p.is_empty()) {
        if part
            .get(..8)
            .is_some_and(|s| s.eq_ignore_ascii_case("SKILL.md"))
            && valid_skill(parent)
        {
            return Some(format!("skill/{parent}"));
        }
        parent = part
            .rsplit(|c: char| !c.is_ascii_alphanumeric() && !"._-".contains(c))
            .next()
            .unwrap();
    }
    None
}

pub(crate) fn hard_ids(
    messages: &[Message],
    cfg: &Config,
    policy: &dyn Policy,
) -> HashSet<MessageId> {
    let configured = !cfg.protected_tools.is_empty() || !cfg.protected_latest_tools.is_empty();
    let released = if configured {
        crate::receipts::foldable(messages, policy)
    } else {
        HashSet::new()
    };
    let mut ids = HashSet::new();
    let mut pairs = HashSet::new();
    let mut seen = HashSet::new();
    for (i, msg) in messages.iter().enumerate().rev() {
        let name = msg.content.tool_name();
        let args = msg.content.tool_arguments();
        let mut keep = policy.is_message_protected(msg);
        if !released.contains(&i) {
            keep |= name.is_some_and(|tool| policy.is_tool_protected(tool, args));
            if configured {
                let skill = args.and_then(|input| skill_path(name?, crate::strip_ref_tag(input)));
                let path = skill
                    .as_deref()
                    .or(name)
                    .or_else(|| policy.message_path(msg));
                if let Some(path) = path.filter(|p| !p.is_empty()) {
                    let hit =
                        |p: &str| matches_path(path, p) || name.is_some_and(|n| matches(n, p));
                    keep |= cfg.protected_tools.iter().any(|p| hit(p));
                    // A late result cannot supersede the last call. Slash patterns pin each identity.
                    if args.is_some() || name.is_none() {
                        for (index, pattern) in cfg.protected_latest_tools.iter().enumerate() {
                            if hit(pattern) {
                                let key = if pattern.contains('/') { path } else { "" };
                                keep |= seen.insert((index, key.to_owned()));
                            }
                        }
                    }
                }
            }
        }
        if keep {
            ids.insert(msg.id.clone());
            if let Some(id) = msg.content.tool_call_id().filter(|id| !id.is_empty()) {
                pairs.insert(id);
            }
        }
    }
    if !pairs.is_empty() {
        for m in messages {
            if m.content
                .tool_call_id()
                .is_some_and(|id| pairs.contains(id))
            {
                ids.insert(m.id.clone());
            }
        }
    }
    ids
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DefaultPolicy;

    #[test]
    fn latest_paths_use_call_order_and_keep_one_pair_per_skill() {
        let messages = [
            Message::tool_call("a", "read", "1", r#"{"path":"/tmp/alpha/SKILL.md"}"#),
            Message::tool_call("b", "read", "2", r#"{"path":"c:\\skills\\beta\\SKILL.md"}"#),
            Message::tool_result("br", "", "2", "beta"),
            Message::tool_call("c", "bash", "3", "cat alpha/SKILL.md"),
            Message::tool_result("cr", "bash", "3", "new"),
            Message::tool_result("ar", "read", "1", "old but delayed"),
        ];
        let mut cfg = Config::new(32_000);
        for (pattern, expected) in [
            ("SKILL/*", &[1, 2, 3, 4][..]),
            ("skill/a*", &[3, 4][..]),
            ("skill", &[3, 4][..]),
            ("read", &[1, 2][..]),
        ] {
            cfg.protected_latest_tools = vec![pattern.into()];
            let pins = hard_ids(&messages, &cfg, &DefaultPolicy);
            assert_eq!(
                pins,
                expected.iter().map(|&i| messages[i].id.clone()).collect(),
                "{pattern}"
            );
        }
    }

    #[cfg(feature = "serde")]
    #[test]
    fn named_skill_calls_and_file_reads_share_an_identity() {
        for field in ["skill", "name", "command"] {
            let args = format!(r#"{{"{field}":"a-1"}}"#);
            assert_eq!(
                skill_path("Skill", &args),
                skill_path("read", "skills/a-1/SKILL.md")
            );
        }
        assert!(skill_path("Skill", r#"{"command":"run this"}"#).is_none());
    }
}
