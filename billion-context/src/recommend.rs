//! Protection and recommendation.
//!
//! Ported from `kernel/src/recommend.ts` + `kernel/src/turn-integrity.ts`.
//!
//! Two questions get answered every turn, and getting either wrong is a
//! correctness bug rather than a cosmetic one:
//!
//! * **Protection** — which messages must not be folded? Folding the tail
//!   destroys the conversation the model is working on; folding half a
//!   tool exchange strands an orphan `function_call` that strict providers
//!   reject outright.
//! * **Foldability** — which spans may actually be folded? A range advertised
//!   here that `apply_compression` would refuse is worse than no advice: the
//!   caller submits it, gets an error, and retries forever.
//!
//! Everything here is pure: no state mutation, no I/O.

use std::collections::{HashMap, HashSet};

use crate::config::Config;
use crate::ids::{MessageId, MsgRef};
use crate::message::{Content, Message, Role};
use crate::pipeline::nodes::SUMMARY_HEADER;
use crate::session::Shape;
use crate::state::State;

// ─── Message classification ───────────────────────────────────────────────────

fn is_tool_call(m: &Message) -> bool {
    m.role == Role::Assistant && matches!(m.content, Content::ToolCall { .. })
}

fn is_tool_result(m: &Message) -> bool {
    matches!(m.content, Content::ToolResult { .. })
}

fn tool_call_id(m: &Message) -> Option<&str> {
    match &m.content {
        Content::ToolCall { call_id, .. } | Content::ToolResult { call_id, .. } => Some(call_id),
        _ => None,
    }
}

/// Assistant output that can follow a reasoning run: prose or a call.
fn is_assistant_act(shape: &Shape) -> bool {
    matches!(shape, Shape::Act | Shape::Call(_))
}

pub(crate) fn user_anchor(m: &Message, state: &State, policy: &dyn crate::Policy) -> bool {
    m.role == Role::User
        && !is_summary_carrier(m)
        && !state.is_covered(&m.id)
        && policy.message_path(m).is_none()
}

/// A message holding a block's summary in place of its originals.
pub(crate) fn is_summary_carrier(m: &Message) -> bool {
    m.summary_of_block.is_some()
        || matches!(&m.content, Content::Text(t) if crate::strip_ref_tag(t).starts_with(SUMMARY_HEADER))
}

// ─── Turn groups ──────────────────────────────────────────────────────────────

/// Reasoning runs and their following assistant bursts. The pair pass below
/// also withdraws the results of any calls we leave visible here.
fn turn_groups(messages: &[(MessageId, Shape)]) -> Vec<std::ops::Range<usize>> {
    let mut groups = Vec::new();

    let mut i = 0;
    while i < messages.len() {
        if !matches!(messages[i].1, Shape::Reasoning) {
            i += 1;
            continue;
        }
        let start = i;
        while i < messages.len() && matches!(messages[i].1, Shape::Reasoning) {
            i += 1;
        }
        let mut has_call = false;
        while i < messages.len() && is_assistant_act(&messages[i].1) {
            has_call |= matches!(messages[i].1, Shape::Call(_));
            i += 1;
        }
        if has_call {
            groups.push(start..i);
        }
    }
    groups
}

// ─── Fold integrity ───────────────────────────────────────────────────────────

/// Index once per view. Only pairs touching a fold and turns whose reasoning
/// would fold can cause a withdrawal, even when results arrive much later.
pub(crate) struct Integrity<'a> {
    messages: &'a [(MessageId, Shape)],
    partners: Vec<Vec<usize>>,
    groups: Vec<std::ops::Range<usize>>,
}

impl<'a> Integrity<'a> {
    pub(crate) fn new(messages: &'a [(MessageId, Shape)]) -> Self {
        let mut results = HashMap::new();
        for (i, (_, shape)) in messages.iter().enumerate() {
            if let Shape::Result(call) = shape {
                results.entry(call).or_insert(i);
            }
        }
        let mut partners = Vec::new();
        if !results.is_empty() {
            partners.resize_with(messages.len(), Vec::new);
            for (i, (_, shape)) in messages.iter().enumerate() {
                if let Shape::Call(call) = shape {
                    if let Some(&result) = results.get(call) {
                        partners[i].push(result);
                        partners[result].push(i);
                    }
                }
            }
        }
        Self {
            messages,
            partners,
            groups: turn_groups(messages),
        }
    }

    // #5919: close only the broken exchanges owned by this merge, never an unrelated old split.
    pub(crate) fn missing_partners(
        &self,
        owned: &HashSet<usize>,
        covered: &HashSet<usize>,
    ) -> Vec<usize> {
        let mut turn = owned.clone();
        for group in &self.groups {
            if group
                .clone()
                .any(|i| owned.contains(&i) && matches!(self.messages[i].1, Shape::Reasoning))
            {
                turn.extend(
                    group
                        .clone()
                        .filter(|&i| matches!(self.messages[i].1, Shape::Call(_))),
                );
            }
        }
        let mut missing = Vec::new();
        for i in turn {
            if !covered.contains(&i) {
                missing.push(i);
            }
            if let Some(pair) = self.partners.get(i) {
                missing.extend(pair.iter().filter(|p| !covered.contains(p)));
            }
        }
        missing.sort_unstable();
        missing.dedup();
        missing
    }

    // A split pair can strand reasoning, and withdrawing a turn can split
    // another pair. Repeat until stable. Keeping reasoning alone is allowed.
    pub(crate) fn withdrawals(
        &self,
        span: std::ops::Range<usize>,
        folded: impl Fn(usize) -> bool,
    ) -> HashSet<usize> {
        let mut withdrawn = HashSet::new();
        let first = self.groups.partition_point(|g| g.end <= span.start);
        let last = self.groups.partition_point(|g| g.start < span.end);
        loop {
            let before = withdrawn.len();
            if !self.partners.is_empty() {
                for i in span.clone() {
                    let partners = &self.partners[i];
                    if !partners.is_empty()
                        && folded(i)
                        && partners
                            .iter()
                            .any(|&p| !folded(p) || withdrawn.contains(&p))
                    {
                        withdrawn.insert(i);
                    }
                }
            }
            for group in &self.groups[first..last] {
                let inside = |i| folded(i) && !withdrawn.contains(&i);
                let folds_reasoning =
                    |i: usize| matches!(self.messages[i].1, Shape::Reasoning) && inside(i);
                let keeps_call =
                    |i: usize| matches!(self.messages[i].1, Shape::Call(_)) && !inside(i);
                if group.clone().any(folds_reasoning) && group.clone().any(keeps_call) {
                    withdrawn.extend(group.clone());
                }
            }
            if before == withdrawn.len() {
                return withdrawn;
            }
        }
    }
}

// ─── Protection ───────────────────────────────────────────────────────────────

/// The refs forming the soft-protected zone at the tail of the conversation.
///
/// Three rules, plus a closure over tool pairs:
///
/// 1. the last `preserve_recent_messages` visible messages;
/// 2. the last `preserve_recent_tokens` tokens, expanding backward;
/// 3. the last visible user message — the intent the model is answering.
///
/// Rule 2 is what makes a large conversation foldable at all: with ~900-token
/// messages and a 5 000-token window the zone reaches back six messages, not
/// three. Skipping it recommends folding content the model is still working on.
///
/// Then the tool-pair closure: if either half of a call/result pair is
/// protected, both are. Otherwise the zone can hold the call while the fold
/// takes its result, stranding an orphan call.
pub(crate) fn protected_refs(
    messages: &[Message],
    state: &State,
    cfg: &Config,
    policy: &dyn crate::Policy,
) -> HashSet<MsgRef> {
    let foldable = crate::receipts::foldable(messages, policy);
    let preserve_n = cfg.preserve_recent_messages;
    let preserve_tokens = cfg.preserve_recent_tokens;

    let mut result: HashSet<MsgRef> = HashSet::new();
    let mut work = (0, 0u32);
    let mut all = (0, 0u32);
    let mut has_calls = false;

    // Failed drafts age in the ordinary tail, but even a huge draft must not
    // displace the work the model was protecting before it tried to compress.
    for (i, msg) in messages.iter().enumerate().rev() {
        has_calls |= is_tool_call(msg);
        let receipt = foldable.contains(&i);
        let (recent, tokens) = if receipt { all } else { work };
        let in_tail = recent < preserve_n || tokens < preserve_tokens;
        let tool = msg.content.tool_name();
        let always = state.hard_protected.contains(&msg.id)
            || (!receipt
                && tool.is_some_and(|name| {
                    crate::config::ALWAYS_PROTECTED_TOOLS.contains(&name)
                        || policy.is_compress_tool(name)
                }));
        // Skip both budgets, not the pair closure: the other half may still require protection.
        if !always
            && (!in_tail || tool.is_some_and(|name| crate::protected::skips_recent(name, cfg)))
        {
            continue;
        }
        if is_summary_carrier(msg) || state.is_covered(&msg.id) {
            continue;
        }
        let Some(r) = state.refs.ref_of(&msg.id) else {
            continue;
        };
        result.insert(r);
        // Always-protected exchanges consume neither tail budget.
        if !always {
            let size = state.token_snapshot.get(&r).copied().unwrap_or(0);
            all.0 += 1;
            all.1 = all.1.saturating_add(size);
            if !receipt {
                work.0 += 1;
                work.1 = work.1.saturating_add(size);
            }
        }
    }

    // Rule 3: the last visible user message. Coupled to Rule 1 so that
    // `preserve_recent_messages = 0` opts out of both. Scanned over the raw
    // array so user intent is protected even when the message that would have
    // matched it was skipped above.
    if preserve_n > 0 {
        for msg in messages.iter().rev() {
            if !user_anchor(msg, state, policy) {
                continue;
            }
            if let Some(r) = state.refs.ref_of(&msg.id) {
                result.insert(r);
            }
            break;
        }
    }

    // Close the tool-pair gap. Monotonic: only ever adds refs.
    if has_calls && !result.is_empty() {
        let mut protected_tools = Vec::new();
        let mut call_ref_by_call_id: HashMap<&str, MsgRef> = HashMap::new();
        let mut result_ref_by_call_id: HashMap<&str, MsgRef> = HashMap::new();
        for m in messages {
            let Some(call_id) = tool_call_id(m) else {
                continue;
            };
            if is_summary_carrier(m) || state.is_covered(&m.id) {
                continue;
            }
            let Some(r) = state.refs.ref_of(&m.id) else {
                continue;
            };
            if result.contains(&r) {
                protected_tools.push((m, call_id));
            }
            if is_tool_call(m) {
                call_ref_by_call_id.insert(call_id, r);
            } else if is_tool_result(m) {
                result_ref_by_call_id.insert(call_id, r);
            }
        }
        for (m, call_id) in protected_tools {
            if is_tool_call(m) {
                if let Some(other) = result_ref_by_call_id.get(call_id) {
                    result.insert(*other);
                }
            } else if is_tool_result(m) {
                if let Some(other) = call_ref_by_call_id.get(call_id) {
                    result.insert(*other);
                }
            }
        }
    }

    result
}
