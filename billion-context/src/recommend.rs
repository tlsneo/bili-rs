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

fn is_user(m: &Message) -> bool {
    m.role == Role::User
}

/// A message holding a block's summary in place of its originals.
pub(crate) fn is_summary_carrier(m: &Message) -> bool {
    matches!(&m.content, Content::Text(t) if t.starts_with(SUMMARY_HEADER))
}

// ─── Turn groups ──────────────────────────────────────────────────────────────

/// Reasoning runs and their following assistant bursts. The pair pass below
/// also withdraws the results of any calls we leave visible here.
fn turn_groups(messages: &[(MessageId, Shape)]) -> Vec<&[(MessageId, Shape)]> {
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
            groups.push(&messages[start..i]);
        }
    }
    groups
}

// ─── Fold integrity ───────────────────────────────────────────────────────────

/// The ids a fold must leave visible, given the ids it would remove.
///
/// * **INV1** — a surviving assistant tool-call must keep its reasoning run, so
///   a turn whose reasoning folds while one of its calls stays visible is
///   withdrawn whole.
/// * **INV2** — a call and its result are one exchange: a pair the fold would
///   split is withdrawn together.
///
/// The invariants feed each other (withdrawing a call for INV2 can strand a
/// reasoning run for INV1, and vice versa), so this repeats until nothing
/// changes. The reverse stays allowed: reasoning and text may survive while the
/// call and result fold — that leaves a valid stream.
pub(crate) fn integrity_withdrawals(
    messages: &[Message],
    folded: &HashSet<MessageId>,
) -> HashSet<MessageId> {
    // Both invariants require a call. Prose alone needs no grouping or id sets.
    if !messages.iter().any(is_tool_call) {
        return HashSet::new();
    }
    let shapes: Vec<_> = messages
        .iter()
        .map(|m| (m.id.clone(), Shape::of(m)))
        .collect();
    shape_withdrawals(&shapes, folded)
}

// A delayed compress has only the shapes of the last projection, not the bodies.
pub(crate) fn shape_withdrawals(
    messages: &[(MessageId, Shape)],
    folded: &HashSet<MessageId>,
) -> HashSet<MessageId> {
    let mut calls = Vec::new();
    let mut results = HashMap::new();
    for (id, shape) in messages {
        match shape {
            Shape::Call(call) => calls.push((id, call)),
            Shape::Result(call) => {
                results.entry(call).or_insert(id);
            }
            _ => {}
        }
    }
    let groups = turn_groups(messages);
    let mut withdrawn = HashSet::new();
    loop {
        let before = withdrawn.len();

        for &(id, call) in &calls {
            let Some(&result) = results.get(call) else {
                continue;
            };
            let inside = |id: &MessageId| folded.contains(id) && !withdrawn.contains(id);
            if inside(id) != inside(result) {
                withdrawn.insert(id.clone());
                withdrawn.insert(result.clone());
            }
        }
        for group in &groups {
            let inside = |id: &MessageId| folded.contains(id) && !withdrawn.contains(id);
            if group
                .iter()
                .any(|(id, s)| matches!(s, Shape::Reasoning) && inside(id))
                && group
                    .iter()
                    .any(|(id, s)| matches!(s, Shape::Call(_)) && !inside(id))
            {
                withdrawn.extend(group.iter().map(|(id, _)| id.clone()));
            }
        }
        if before == withdrawn.len() {
            break;
        }
    }

    withdrawn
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
) -> HashSet<MsgRef> {
    let preserve_n = cfg.preserve_recent_messages;
    let preserve_tokens = cfg.preserve_recent_tokens;

    let mut result: HashSet<MsgRef> = HashSet::new();
    let mut recent = 0;
    let mut tokens = 0u32;
    let mut has_calls = false;

    // Both budgets start at the tail. Beyond them only kernel tools can add protection.
    for msg in messages.iter().rev() {
        has_calls |= is_tool_call(msg);
        let in_tail = recent < preserve_n || tokens < preserve_tokens;
        let always = msg
            .content
            .tool_name()
            .is_some_and(|name| crate::config::ALWAYS_PROTECTED_TOOLS.contains(&name));
        if !in_tail && !always {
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
            recent += 1;
            tokens = tokens.saturating_add(state.token_snapshot.get(&r).copied().unwrap_or(0));
        }
    }

    // Rule 3: the last visible user message. Coupled to Rule 1 so that
    // `preserve_recent_messages = 0` opts out of both. Scanned over the raw
    // array so user intent is protected even when the message that would have
    // matched it was skipped above.
    if preserve_n > 0 {
        for msg in messages.iter().rev() {
            if !is_user(msg) || is_summary_carrier(msg) || state.is_covered(&msg.id) {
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

// ─── Foldability screening ────────────────────────────────────────────────────

/// True when the span still owns at least one message a fold may take.
///
/// A unit that only spans already-covered or blocked refs would be refused by
/// `apply_compression` ("holds no foldable message"), so advertising it starts
/// an advertise/reject loop that never terminates. Screen with the same test
/// the apply side uses.
pub(crate) fn span_owns_foldable(
    state: &State,
    start: MsgRef,
    end: MsgRef,
) -> bool {
    for index in start.index()..=end.index() {
        let Some(r) = MsgRef::new(index) else {
            continue;
        };
        let Some(id) = state.refs.raw_of(r) else {
            continue;
        };
        if state.refs.is_blocked(id) || state.is_covered(id) {
            continue;
        }
        return true;
    }
    false
}
