//! Offline only. Python owns the legacy format; this side owns the redb layout.
use super::*;
use crate::storage::{Op, Result};
use billion_context::{MessageId, Stats};
use std::collections::{BTreeMap, HashSet};
use std::io::{self, BufRead};

#[derive(Deserialize)]
struct Import {
    session: String,
    messages: Vec<Message>,
    // Position in Pi's projection for m00001, m00002, ...; null reserves a dead ref.
    refs: Vec<Option<usize>>,
    #[serde(default)]
    aliases: HashMap<MsgRef, MsgRef>,
    blocks: Vec<Block>,
    next_block: u32,
    next_run: u32,
    stats: Stats,
    last_seen: u64,
    requests: u64,
    input_tokens: u64,
    cached_tokens: u64,
    output_tokens: u64,
    cache_samples: u64,
}

impl Import {
    fn entry(mut self, store: &Store) -> Result<Entry> {
        let mut slot = None;
        // Pi supplies the actual model window on the first full resend.
        store.initialize(&mut slot, 200_000, "pi");
        let mut entry = slot.unwrap();
        entry.last_seen = self.last_seen;
        entry.requests = self.requests;
        entry.input_tokens = self.input_tokens;
        entry.cached_tokens = self.cached_tokens;
        entry.output_tokens = self.output_tokens;
        entry.cache_samples = self.cache_samples;
        // TS stores the latest prompt, not the cumulative cache denominator.
        entry.context_tokens_total_complete = self.cache_samples == 0 && self.cached_tokens == 0;
        entry.history.replace = true;
        entry.last_messages = self.messages;
        let state = entry.session.state_mut();
        let mut ids = HashSet::new();
        if self.session.trim().is_empty()
            || entry.last_messages.is_empty()
            || matches!(self.next_block, 0 | u32::MAX)
            || matches!(self.next_run, 0 | u32::MAX)
            || entry.last_messages.iter().any(|m| {
                m.id.as_str().is_empty()
                    || m.id.as_str().contains('#')
                    || m.id.as_str().starts_with("legacy:")
                    || m.summary_of_block.is_some()
                    || !ids.insert(&m.id)
            })
        {
            return Err("invalid Pi transcript".into());
        }
        // Require both ledger entries to prove the same Pi position. Never
        // accept chains, aliases for missing messages or duplicates by default.
        for (&alias, &target) in &self.aliases {
            let position = |r: MsgRef| self.refs.get(r.index() as usize - 1).copied().flatten();
            let pos = position(target).ok_or("missing Pi alias target")?;
            if position(alias) != Some(pos)
                || self.aliases.contains_key(&target)
                || !matches!(
                    entry.last_messages.get(pos).map(|m| &m.content),
                    Some(Content::ToolResult { .. })
                )
            {
                return Err("invalid Pi tool result alias".into());
            }
            self.refs[alias.index() as usize - 1] = None;
        }
        entry.pi_aliases = self.aliases;
        for (i, position) in self.refs.into_iter().enumerate() {
            let r = MsgRef::new(i as u32 + 1).ok_or("invalid ref")?;
            let Some(pos) = position else {
                state.refs.restore(MessageId::new(format!("legacy:{r}")), r);
                state.dead_refs.insert(r);
                continue;
            };
            let m = entry.last_messages.get(pos).ok_or("missing Pi message")?;
            if state.refs.ref_of(&m.id).is_some() {
                return Err("duplicate Pi ref".into());
            }
            state.refs.restore(m.id.clone(), r);
            let body = m.content.body().or_else(|| m.content.tool_arguments());
            state
                .token_snapshot
                .insert(r, body.map_or(0, crate::prune::estimate_tokens));
        }
        state.stats = self.stats;
        state.next_block = self.next_block;
        state.next_run = self.next_run;
        state.blocks = self.blocks;
        let mut covered = HashSet::new();
        let mut known = HashSet::new();
        // Report all failing fields in one pass, without logging transcript text.
        let mut errors = BTreeMap::new();
        let mut record = |field, example| errors.entry(field).or_insert((0usize, example)).0 += 1;
        for b in &state.blocks {
            if let Some((start, end)) = b.span {
                for (field, edge) in [("startRef", start), ("endRef", end)] {
                    let valid = match edge {
                        Boundary::Message(r) => {
                            state.refs.raw_of(r).is_some() && !state.dead_refs.contains(&r)
                        }
                        Boundary::Block(id) => b.direct_blocks.contains(&id),
                    };
                    if !valid {
                        record(field, format!("{}={edge}", b.id));
                    }
                }
            } else {
                record("missing span", b.id.to_string());
            }
            if b.id.number() >= state.next_block {
                record("next_block", format!("{} >= {}", b.id, state.next_block));
            }
            if b.run == 0 || b.run >= state.next_run {
                record(
                    "next_run",
                    format!("{}=r{}, next={}", b.id, b.run, state.next_run),
                );
            }
            if b.direct_blocks.iter().any(|id| !known.contains(id)) {
                record("unknown child", b.id.to_string());
            }
            if !known.insert(b.id) {
                record("duplicate block", b.id.to_string());
            }
            for (field, invalid) in [
                ("survivedCount", b.survived == u32::MAX),
                ("expanded", b.expanded),
                ("restored_inline", b.restored_inline),
                ("empty summary", b.summary.trim().is_empty()),
                ("empty coverage", b.effective.is_empty()),
                ("direct != effective", b.direct != b.effective),
            ] {
                if invalid {
                    record(field, b.id.to_string());
                }
            }
            for id in &b.effective {
                if !ids.contains(id) {
                    record("missing original", b.id.to_string());
                } else if b.active && !covered.insert(id) {
                    record("overlapping coverage", b.id.to_string());
                }
            }
        }
        if !errors.is_empty() {
            let details = errors
                .into_iter()
                .map(|(field, (count, first))| format!("{field}: {count} (first {first})"))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(format!("invalid Pi block: {details}"));
        }
        let active = state.active_blocks().count();
        let turn = entry.session.fork().process_turn(TurnInput {
            messages: &entry.last_messages,
            token_count: 0,
            render: RenderStrategy::TextOnly,
            now: entry.last_seen,
        });
        if turn
            .messages
            .iter()
            .filter(|m| m.summary_of_block.is_some())
            .count()
            != active
        {
            return Err("summary missing from Pi view".into());
        }
        entry.tokens = estimate_messages_tokens(&turn.messages);
        Ok(entry)
    }
}

// Read through the normal cold path, including the folded bodies omitted from the view.
fn verify(store: &Store, db: &dyn Storage, key: &str, expected: &Entry) -> Result<()> {
    let loaded = store.read_entry(db, key)?;
    let actual = loaded.session.state();
    let wanted = expected.session.state();
    if loaded.history.rows.len() != expected.last_messages.len()
        || loaded.requests != expected.requests
        || loaded.input_tokens != expected.input_tokens
        || loaded.cached_tokens != expected.cached_tokens
        || loaded.output_tokens != expected.output_tokens
        || actual.next_run != wanted.next_run
        || actual.next_block != wanted.next_block
        || actual.stats.compression_count != wanted.stats.compression_count
        || actual.stats.tokens_compressed != wanted.stats.tokens_compressed
        || loaded.pi_aliases != expected.pi_aliases
        || actual.dead_refs != wanted.dead_refs
        || actual.refs.len() != wanted.refs.len()
        || wanted
            .refs
            .iter_assigned()
            .any(|(id, r)| actual.refs.raw_of(r) != Some(id))
        || serde_json::to_vec(&actual.blocks).map_err(|e| e.to_string())?
            != serde_json::to_vec(&wanted.blocks).map_err(|e| e.to_string())?
    {
        return Err("imported session failed verification".into());
    }
    for (rows, originals) in loaded
        .history
        .rows
        .chunks(records::PAGE_ROWS)
        .zip(expected.last_messages.chunks(records::PAGE_ROWS))
    {
        let hashes: Vec<_> = rows.iter().map(|r| r.hash).collect();
        for ((row, blob), message) in rows.iter().zip(db.blobs(&hashes)?).zip(originals) {
            if !row.matches(message) || row.decode(&blob)? != *message {
                return Err("imported original failed verification".into());
            }
        }
    }
    Ok(())
}

pub async fn run() -> Result<()> {
    let dir = std::env::args_os()
        .nth(2)
        .ok_or("missing import directory")?;
    let store = if dir == "--dry-run" {
        Store::new()
    } else {
        Store::open(std::path::Path::new(&dir), PrunePolicy::default())?
    };
    println!("ready");
    for line in io::stdin().lock().lines() {
        let line = line.map_err(|e| e.to_string())?;
        let Ok(input) = serde_json::from_str::<Import>(&line) else {
            println!("invalid");
            continue;
        };
        let key = input.session.clone();
        let mut entry = match input.entry(&store) {
            Ok(entry) => entry,
            Err(reason) => {
                println!("{reason}");
                continue;
            }
        };
        let Some(db) = store.db.as_deref() else {
            println!("valid");
            continue;
        };
        let op = Op {
            id: "pi-import:1".into(),
            fingerprint: Sha256::digest(line.as_bytes()).into(),
            result: vec![],
        };
        let existing = store.index.read().await.get(&key).map(|m| m.version);
        if let Some(version) = existing {
            if version != 1
                || db
                    .receipt(&key, &op.id)?
                    .is_none_or(|(hash, _)| hash != op.fingerprint)
            {
                println!("conflict");
                continue;
            }
        } else {
            let meta = Store::meta_from_entry(&key, &entry);
            let mut change = entry.change(&key, &meta)?;
            change.op = Some(op);
            db.commit(change).await?;
            store.index.write().await.insert(key.clone(), meta);
        }
        verify(&store, db, &key, &entry)?;
        println!(
            "{}",
            if existing.is_some() {
                "existing"
            } else {
                "imported"
            }
        );
    }
    Ok(())
}
