//! Completed compress exchanges are working history, not the block ledger.
use crate::{BlockId, Content, Message, Policy, State, strip_ref_tag};
use std::collections::{HashMap, HashSet};

// The permanent token snapshot measures the archive. A later fold must only
// take credit for the pointer still in the prompt, not the original draft.
pub(crate) fn pointer_body(m: &Message) -> Option<&str> {
    if m.content.tool_name() != Some("compress") {
        return None;
    }
    let body = strip_ref_tag(m.content.payload());
    (body.starts_with(r#"{"content":"[stale compress — "#)
        || body.starts_with("[Compressed — stale receipt; archived in "))
    .then_some(body)
}

fn failed(text: &str) -> bool {
    // Original TS, native Rust, and the short breaker receipt all commit zero blocks.
    [
        "[Compression FAILED",
        "[Compression refused",
        "[Compression no-op",
        "[compress refused:",
        "[compress busy:",
        "No range was folded.",
        "No new block;",
    ]
    .iter()
    .any(|prefix| text.starts_with(prefix))
}

// Keep call order even when parallel tools finish out of order. Pending or
// ambiguous ids have no safe pair to remove, shorten or unprotect.
fn exchanges(messages: &[Message], policy: &dyn Policy) -> Vec<(usize, Option<usize>)> {
    let mut calls = HashMap::new();
    let mut pairs = Vec::new();
    for (i, m) in messages.iter().enumerate() {
        match &m.content {
            Content::ToolCall { name, call_id, .. }
                if !call_id.is_empty()
                    && (name.as_ref() == "compress" || policy.is_compress_tool(name)) =>
            {
                let index = pairs.len();
                pairs.push((i, None));
                calls
                    .entry(call_id)
                    .and_modify(|slot: &mut Option<usize>| {
                        if let Some(old) = slot.take() {
                            pairs[old].1 = None;
                        }
                    })
                    .or_insert(Some(index));
            }
            Content::ToolResult { call_id, name, .. } => {
                let Some(slot) = calls.get_mut(call_id) else {
                    continue;
                };
                let Some(index) = *slot else { continue };
                let (call, result) = &mut pairs[index];
                if result.is_some()
                    || (!name.is_empty() && messages[*call].content.tool_name() != Some(name))
                {
                    *result = None;
                    *slot = None;
                } else {
                    *result = Some(i);
                }
            }
            _ => {}
        }
    }
    pairs
}

pub(crate) fn foldable(messages: &[Message], policy: &dyn Policy) -> HashSet<usize> {
    let mut released = HashSet::new();
    for (age, (call, result)) in exchanges(messages, policy).into_iter().rev().enumerate() {
        let Some(result) = result else { continue };
        let text = strip_ref_tag(messages[result].content.payload());
        if (age >= 3 || failed(text))
            && !messages[call].has_unrecoverable_payload()
            && !messages[result].has_unrecoverable_payload()
        {
            released.extend([call, result]);
        }
    }
    released
}

pub(crate) fn project(messages: &mut Vec<Message>, state: &mut State, policy: &dyn Policy) {
    let sweep = state.pending_orphan_sweep_min_ref.take();
    let pairs = exchanges(messages, policy);
    if pairs.is_empty() {
        return;
    }
    // An empty entry means the call's blocks were all retired. A host-created
    // block without a call id must not pin unrelated failures forever.
    let mut by_call: HashMap<&str, Vec<BlockId>> = HashMap::new();
    let mut by_span = HashMap::new();
    for block in &state.blocks {
        if let Some(id) = block.compress_call_id.as_deref() {
            let live = by_call.entry(id).or_default();
            if block.active {
                live.push(block.id);
            }
        }
        if block.active
            && let Some(span) = block.span
        {
            by_span.entry(span).or_insert_with(Vec::new).push(block.id);
        }
    }

    let mut hide = HashSet::new();
    let mut successes = Vec::new();
    let mut claims = HashMap::new();
    for (call, result) in pairs {
        let Some(result) = result else { continue };
        let msg = &messages[call];
        let Content::ToolCall {
            name,
            call_id,
            arguments,
        } = &msg.content
        else {
            unreachable!()
        };
        let opaque =
            msg.has_unrecoverable_payload() || messages[result].has_unrecoverable_payload();
        let direct = by_call.get(call_id.as_ref());
        if direct.is_some_and(Vec::is_empty)
            || (direct.is_none() && state.swept_orphan_call_ids.contains(call_id.as_ref()))
        {
            if !opaque {
                hide.extend([call, result]);
            }
            continue;
        }
        let receipt = strip_ref_tag(messages[result].content.payload());
        let success = name.as_ref() == "compress"
            && (receipt.starts_with("[Compressed ") || receipt.starts_with("Folded "));
        let in_sweep = direct.is_none()
            && sweep
                .zip(state.refs.ref_of(&msg.id))
                .is_some_and(|(from, r)| r.index() >= from);
        if !success && !in_sweep {
            continue;
        }
        let (spans, line) = policy.compress_spans(strip_ref_tag(arguments));
        let mut blocks = direct.cloned().unwrap_or_default();
        for span in spans {
            if let Some(ids) = by_span.get(&span) {
                blocks.extend_from_slice(ids);
            }
        }
        if in_sweep && blocks.is_empty() && !opaque && !success {
            state.swept_orphan_call_ids.insert(call_id.to_string());
            hide.extend([call, result]);
        } else if success && line {
            blocks.sort_unstable();
            blocks.dedup();
            for &id in &blocks {
                *claims.entry(id).or_insert(0usize) += 1;
            }
            successes.push((call, result, blocks, direct, opaque));
        }
    }

    // #8153: the latest confirmation stays verbatim. Count even signed or
    // re-sent claimants before replacing either half of an older exchange.
    successes.pop();
    for (call, result, blocks, direct, opaque) in successes {
        if opaque || blocks.is_empty() || blocks.iter().any(|id| claims[id] != 1) {
            continue;
        }
        let blocks = direct.unwrap_or(&blocks);
        let ids = blocks
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let args = format!(
            r#"{{"content":"[stale compress — {ids}; restore with decompress({{blockId: \"{}\"}})]"}}"#,
            blocks[0]
        );
        let receipt =
            format!("[Compressed — stale receipt; archived in {ids}; restore with decompress.]");
        if args.len() + receipt.len()
            < messages[call].content.payload().len() + messages[result].content.payload().len()
        {
            messages[call].content = messages[call].content.clone().with_body(&args);
            messages[result].content = messages[result].content.clone().with_body(&receipt);
        }
    }
    if !hide.is_empty() {
        let kept = std::mem::take(messages)
            .into_iter()
            .enumerate()
            .filter_map(|(i, message)| (!hide.contains(&i)).then_some(message))
            .collect();
        *messages = crate::orphans::strip_orphaned_reasoning(kept);
    }
}
