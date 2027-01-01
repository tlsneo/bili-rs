//! Storage layout. Message positions and assigned refs are separate: after an
//! edit, a position may change but a previously issued ref must never move.
use super::*;
use crate::message_record::{self, MessageRecord};
use crate::storage::{Change, REFERENCE, Result, Storage};
use billion_context::{Generation, MessageId, MsgRef};
use rayon::prelude::*;
use std::collections::HashSet;

const CONTROL: u8 = 0;
const MESSAGE: u8 = 1;
const BLOCK: u8 = 3;
const FLAGS: u8 = 4;
const FOLDS: u8 = 5;
pub(super) const PI_VIEW: u8 = 6;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}
fn put(change: &mut Change, kind: u8, seq: u64, value: &impl Serialize) -> Result<()> {
    change
        .records
        .push((kind, seq, serde_json::to_vec(value).map_err(err)?));
    Ok(())
}

// Page keys are first ordinals, not page numbers. A delta always starts a new
// page, even if the previous one wasn't full. Old single-row JSON stays valid.
// On Pi histories, 192 compressed refs fit a 4 KiB leaf with little slack.
pub(super) const PAGE_ROWS: usize = 192;

fn put_page(change: &mut Change, kind: u8, start: u64, rows: &[impl Serialize]) -> Result<()> {
    if let [row] = rows {
        return put(change, kind, start, row);
    }
    let json = serde_json::to_vec(rows).map_err(err)?;
    let packed = zstd::bulk::compress(&json, 1).map_err(err)?;
    change.records.push((kind, start, packed));
    Ok(())
}

// Original records and Pi replay views were plain JSON, never Zstd frames.
pub(super) fn unpack(bytes: &[u8]) -> Result<Option<Vec<u8>>> {
    if bytes.starts_with(&zstd::zstd_safe::MAGICNUMBER.to_le_bytes()) {
        zstd::decode_all(bytes).map(Some).map_err(err)
    } else {
        Ok(None)
    }
}

pub(super) fn pi_view(db: &dyn Storage, key: &str) -> Result<Option<Vec<u8>>> {
    let Some((_, bytes)) = db.read(key, PI_VIEW, 0, 0)?.pop() else {
        return Ok(None);
    };
    Ok(Some(unpack(&bytes)?.unwrap_or(bytes)))
}

fn decode_page<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<Vec<T>> {
    if let Some(json) = unpack(bytes)? {
        serde_json::from_slice(&json).map_err(err)
    } else {
        Ok(vec![serde_json::from_slice(bytes).map_err(err)?])
    }
}

// Ordinary turns only change these five fields. Refolding also rewrites BLOCK.
type Flags = (bool, bool, bool, u32, Generation);
fn flags(b: &Block) -> Flags {
    (
        b.active,
        b.expanded,
        b.restored_inline,
        b.survived,
        b.generation,
    )
}

#[derive(Default, PartialEq)]
pub(super) enum ViewSource {
    #[default]
    Cold,
    Wire,
    Cursor,
}

#[derive(Default)]
pub(super) struct History {
    pub replace: bool,
    append_from: Option<usize>,
    pub rows: Vec<MessageRecord>,
    pub message_pages: Vec<usize>,
    pub ref_pages: Vec<u32>,
    // Full resends supply their own bodies. Keep only the positions of visible
    // originals and summary anchors; an unfolded transcript needs no map.
    pub source: ViewSource,
    pub visible: Option<Vec<(usize, Option<BlockId>)>>,
    cursor: u32,
    blocks: Vec<Flags>,
    pub pending: Change,
    pub reset: bool,
}

impl History {
    // Only fresh multi-page histories are independent. Edits need the old page
    // boundaries, and a normal append shouldn't wake the worker pool.
    fn import(&mut self, messages: &[Message]) -> Result<()> {
        // Match Vec::push growth on cold reload, not an exact fill that doubles on the next append.
        self.rows.reserve(messages.len().next_power_of_two());
        messages
            .par_iter()
            .map(MessageRecord::new)
            .collect_into_vec(&mut self.rows);
        let pages = self
            .rows
            .par_chunks(PAGE_ROWS)
            .zip(messages.par_chunks(PAGE_ROWS))
            .enumerate()
            .map(|(i, (rows, inputs))| {
                let mut page = Change::default();
                put_page(&mut page, MESSAGE, (i * PAGE_ROWS) as u64, rows)?;
                let mut encoder = zstd::bulk::Compressor::new(1).map_err(err)?;
                for (row, message) in rows.iter().zip(inputs) {
                    page.blobs
                        .push((row.hash, message_record::encode(message, &mut encoder)?));
                }
                Ok(page)
            })
            .collect::<Result<Vec<_>>>()?;
        // Indexed collection preserves transcript order and a single commit.
        self.message_pages
            .extend((0..messages.len()).step_by(PAGE_ROWS));
        self.pending.blobs.reserve(messages.len());
        for page in pages {
            self.pending.records.extend(page.records);
            self.pending.blobs.extend(page.blobs);
        }
        Ok(())
    }

    fn messages(&mut self, messages: &[Message], append: bool) -> Result<()> {
        if !append && self.rows.is_empty() && messages.len() > PAGE_ROWS {
            return self.import(messages);
        }
        let mut encoder = zstd::bulk::Compressor::new(1).map_err(err)?;
        let old_len = self.rows.len();
        let start = if append { old_len } else { 0 };
        let len = start + messages.len();
        let first_page = if append { self.message_pages.len() } else { 0 };
        self.message_pages.extend((old_len..len).step_by(PAGE_ROWS));
        while self.message_pages.last().is_some_and(|&i| i >= len) {
            let i = self.message_pages.pop().unwrap();
            self.pending.records.push((MESSAGE, i as u64, vec![]));
        }
        for page in first_page..self.message_pages.len() {
            let first = self.message_pages[page];
            let end = self.message_pages.get(page + 1).copied().unwrap_or(len);
            // A shorter branch can cut a page without editing any surviving row.
            let mut dirty = end == len && len < old_len;
            for pos in first..end {
                let message = &messages[pos - start];
                let row = MessageRecord::new(message);
                if self.rows.get(pos) == Some(&row) {
                    continue;
                }
                dirty = true;
                self.pending
                    .blobs
                    .push((row.hash, message_record::encode(message, &mut encoder)?));
                if pos < old_len {
                    self.rows[pos] = row;
                } else {
                    self.rows.push(row);
                }
            }
            if dirty {
                put_page(
                    &mut self.pending,
                    MESSAGE,
                    first as u64,
                    &self.rows[first..end],
                )?;
            }
        }
        if append && let Some(visible) = &mut self.visible {
            visible.extend((start..len).map(|i| (i, None)));
        }
        self.rows.truncate(len);
        Ok(())
    }

    pub fn coverage_changed(&self, state: &State) -> bool {
        self.reset
            || self.blocks.len() != state.blocks.len()
            || self
                .blocks
                .iter()
                .zip(&state.blocks)
                .any(|(old, b)| old.0 != b.active)
    }

    fn kernel(&mut self, state: &State) -> Result<bool> {
        let mut folds_changed = self.reset || self.blocks.len() != state.blocks.len();
        let cursor = state.refs.cursor_hint();
        if std::mem::take(&mut self.reset) {
            for i in self.ref_pages.drain(..) {
                self.pending.records.push((REFERENCE, i as u64, vec![]));
            }
            for i in 0..self.blocks.len() {
                for kind in [BLOCK, FLAGS] {
                    self.pending.records.push((kind, i as u64, vec![]));
                }
            }
            self.cursor = 0;
            self.blocks.clear();
        }
        for first in (self.cursor.max(1)..cursor).step_by(PAGE_ROWS) {
            let end = (first + PAGE_ROWS as u32).min(cursor);
            let rows: Vec<_> = (first..end)
                .map(|i| {
                    let r = MsgRef::new(i).unwrap();
                    (state.refs.raw_of(r).unwrap(), state.token_snapshot.get(&r))
                })
                .collect();
            self.ref_pages.push(first);
            put_page(&mut self.pending, REFERENCE, first as u64, &rows)?;
        }
        self.cursor = cursor;
        for (i, block) in state.blocks.iter().enumerate() {
            let f = flags(block);
            if i == self.blocks.len() {
                put(&mut self.pending, BLOCK, i as u64, block)?;
                self.blocks.push(f);
            } else if self.blocks[i] != f {
                folds_changed |= self.blocks[i].0 != f.0;
                if self.blocks[i].2 && !block.restored_inline && block.active {
                    put(&mut self.pending, BLOCK, i as u64, block)?;
                }
                put(&mut self.pending, FLAGS, i as u64, &f)?;
                self.blocks[i] = f;
            }
        }
        Ok(folds_changed)
    }
}

impl Entry {
    pub(super) fn reconcile_history<'a>(
        &mut self,
        messages: &'a [Message],
    ) -> std::borrow::Cow<'a, [Message]> {
        let rows = &self.history.rows;
        if !rows.is_empty()
            && !self.history.reset
            && messages.len() >= rows.len()
            && rows
                .iter()
                .zip(messages)
                .all(|(row, message)| row.matches(message))
        {
            return self.verified_wire(messages);
        }
        self.invalidate_edited_blocks(messages);
        self.history.replace = true;
        messages.into()
    }

    fn verified_wire<'a>(&mut self, messages: &'a [Message]) -> std::borrow::Cow<'a, [Message]> {
        let prefix = self.history.rows.len();
        let Some(visible) = &self.history.visible else {
            self.history.append_from = Some(prefix);
            return messages.into();
        };
        self.history.append_from = Some(visible.len());
        let mut active = self.project_visible(messages, visible);
        active.extend_from_slice(&messages[prefix..]);
        active.into()
    }

    pub(super) fn extend_active(&mut self, delta: &[Message]) -> Vec<Message> {
        let mut active = std::mem::take(&mut self.last_messages);
        self.history.append_from = Some(active.len());
        active.extend_from_slice(delta);
        active
    }

    pub(super) fn invalidate_edited_blocks(&mut self, messages: &[Message]) {
        self.pi_rewrite_before = 0;
        let live = |b: &Block| b.active || b.restored_inline;
        if self.history.rows.is_empty() || !self.session.state().blocks.iter().any(live) {
            return;
        }
        let changed: HashSet<_> = self
            .history
            .rows
            .iter()
            .enumerate()
            .filter(|(i, row)| messages.get(*i).is_none_or(|message| !row.matches(message)))
            .map(|(_, row)| row.message.id.base())
            .collect();
        if self.pi_folds_replaced(messages) {
            self.pi_rewrite_before = self.session.state().refs.cursor_hint();
        }
        let state = self.session.state_mut();
        for block in state.blocks.iter_mut().filter(|b| live(b)) {
            if block.effective.iter().any(|id| changed.contains(id.base())) {
                block.active = false;
                block.restored_inline = false;
            }
        }
        state
            .content_index
            .retain(|_, id| !changed.contains(id.base()));
    }

    pub(super) fn change(&mut self, key: &str, meta: &SnapshotMeta) -> Result<Change> {
        let replace = std::mem::take(&mut self.history.replace);
        if replace {
            self.history.messages(&self.last_messages, false)?;
        } else if let Some(start) = self.history.append_from.take() {
            self.history.messages(&self.last_messages[start..], true)?;
        }
        let state = self.session.state();
        let changed = self.history.kernel(state)?;
        let mut change = std::mem::take(&mut self.history.pending);
        change.key = key.to_owned();
        change.version = self.version;
        self.version += 1;
        change.meta = serde_json::to_vec(meta).map_err(err)?;
        if changed {
            put(
                &mut change,
                FOLDS,
                0,
                &(&self.fold_archives, &self.fold_events),
            )?;
        }
        let control = (
            &self,
            &state.nudge,
            &state.stats,
            &state.protected_refs,
            &state.dead_refs,
            &state.swept_orphan_call_ids,
            state.pending_orphan_sweep_min_ref,
            state.next_block,
            state.next_run,
        );
        put(&mut change, CONTROL, 0, &control)?;
        Ok(change)
    }

    // Imported Pi spans already have originals in redb. Don't duplicate a whole
    // 14 GB history in the quota-limited artifact store just to serve a page.
    pub(super) fn pi_original(
        &self,
        db: &dyn Storage,
        ids: &[MessageId],
        offset: u64,
        limit: u64,
    ) -> Result<(String, Option<u64>)> {
        let wanted: HashSet<_> = ids.iter().collect();
        let rows: Vec<_> = self
            .history
            .rows
            .iter()
            .filter(|row| wanted.contains(&row.message.id))
            .collect();
        if rows.is_empty() || rows.len() != wanted.len() {
            return Err("originals are no longer on this branch".into());
        }
        let mut page = String::new();
        let mut position = 0u64;
        for row in rows {
            let blob = db.blobs(&[row.hash])?.pop().ok_or("missing original")?;
            let message = row.decode(&blob)?;
            if !row.matches(&message) {
                return Err("original checksum mismatch".into());
            }
            let mut line = render_message(&message);
            line.push('\n');
            let mut start = offset.saturating_sub(position).min(line.len() as u64) as usize;
            while !line.is_char_boundary(start) {
                start += 1;
            }
            let mut end = (start + limit as usize - page.len()).min(line.len());
            while !line.is_char_boundary(end) {
                end -= 1;
            }
            if end == start && start < line.len() && page.is_empty() {
                return Err("limit too small for UTF-8 character".into());
            }
            page.push_str(&line[start..end]);
            if end < line.len() {
                return Ok((page, Some(position + end as u64)));
            }
            position += line.len() as u64;
        }
        Ok((page, None))
    }

    // A reset keeps verbatim originals, even if its tail starts inside a fold.
    pub(super) async fn original_tail(
        &self,
        db: Option<Arc<dyn Storage>>,
        keep: usize,
    ) -> Result<Vec<Message>> {
        let tail = &self.last_messages[self.last_messages.len().saturating_sub(keep)..];
        if !tail.iter().any(|m| m.summary_of_block.is_some()) {
            return Ok(tail.to_vec());
        }
        let rows = &self.history.rows;
        let rows = rows[rows.len().saturating_sub(keep)..].to_vec();
        tokio::task::spawn_blocking(move || {
            let hashes: Vec<_> = rows.iter().map(|row| row.hash).collect();
            let blobs = db.ok_or("missing session storage")?.blobs(&hashes)?;
            rows.iter()
                .zip(blobs)
                .map(|(row, blob)| row.decode(&blob))
                .collect()
        })
        .await
        .map_err(err)?
    }

    fn project_visible(
        &self,
        messages: &[Message],
        positions: &[(usize, Option<BlockId>)],
    ) -> Vec<Message> {
        positions
            .iter()
            .map(|&(i, block)| match block {
                Some(id) => self.anchor(i, id),
                None => messages[i].clone(),
            })
            .collect()
    }

    pub(super) fn compact(&mut self, store: &Store, key: &str) -> Result<()> {
        self.index_visible();
        // Validate restored originals before acknowledging even a one-message unfold.
        if self
            .last_messages
            .iter()
            .any(|m| m.summary_of_block.is_some())
        {
            return self.load_active(store, key);
        }
        if self.history.source == ViewSource::Cursor
            && let Some(positions) = &self.history.visible
        {
            self.last_messages = self.project_visible(&self.last_messages, positions);
        }
        Ok(())
    }
}

impl Store {
    pub(super) fn read_entry(&self, db: &dyn Storage, key: &str) -> Result<Entry> {
        let read = |kind| db.read(key, kind, 0, u64::MAX);
        let (_, bytes) = read(CONTROL)?.pop().ok_or("missing session control")?;
        let mut state = State::new();
        let mut entry: Entry;
        (
            entry,
            state.nudge,
            state.stats,
            state.protected_refs,
            state.dead_refs,
            state.swept_orphan_call_ids,
            state.pending_orphan_sweep_min_ref,
            state.next_block,
            state.next_run,
        ) = serde_json::from_slice(&bytes).map_err(err)?;
        if let Some((_, bytes)) = read(FOLDS)?.pop() {
            (entry.fold_archives, entry.fold_events) =
                serde_json::from_slice(&bytes).map_err(err)?;
        }
        for (index, bytes) in read(REFERENCE)? {
            let first = u32::try_from(index).map_err(err)?;
            entry.history.ref_pages.push(first);
            let refs = decode_page::<(MessageId, Option<u32>)>(&bytes)?;
            for (offset, (id, tokens)) in refs.into_iter().enumerate() {
                let r = MsgRef::new(first + offset as u32).ok_or("invalid stored reference")?;
                state.refs.restore(id, r);
                if let Some(n) = tokens {
                    state.token_snapshot.insert(r, n);
                }
            }
        }
        for (_, bytes) in read(BLOCK)? {
            state
                .blocks
                .push(serde_json::from_slice(&bytes).map_err(err)?);
        }
        for (index, bytes) in read(FLAGS)? {
            let b = state
                .blocks
                .get_mut(index as usize)
                .ok_or("missing block")?;
            (
                b.active,
                b.expanded,
                b.restored_inline,
                b.survived,
                b.generation,
            ) = serde_json::from_slice(&bytes).map_err(err)?;
        }
        entry.history.cursor = state.refs.cursor_hint();
        entry.history.blocks = state.blocks.iter().map(flags).collect();
        for (index, bytes) in read(MESSAGE)? {
            if index != entry.history.rows.len() as u64 {
                return Err("missing message page".into());
            }
            entry.history.message_pages.push(index as usize);
            // Match live appends: growing by whole pages nearly doubles capacity at 100k.
            for row in decode_page::<MessageRecord>(&bytes)? {
                // Reference pages only contain numbered ids. Blocked ids still reject duplicate deltas.
                if state.refs.get(&row.message.id).is_none() {
                    state.refs.mark_blocked(row.message.id.clone());
                }
                entry.history.rows.push(row);
            }
        }
        if entry.protocol != "pi" && state.active_blocks().next().is_some() {
            let covered: HashSet<_> = state
                .blocks
                .iter()
                .filter(|b| b.active)
                .flat_map(|b| b.effective.iter().map(MessageId::base))
                .collect();
            for row in &entry.history.rows {
                if covered.contains(row.message.id.base()) {
                    state
                        .content_index
                        .insert(row.fingerprint, row.message.id.clone());
                }
            }
        }
        entry.session = self.new_session(entry.context_limit, &entry.protocol);
        *entry.session.state_mut() = state;
        entry.index_visible();
        if entry.fold_journal.iter().any(|j| j.phase != "end") {
            entry.metrics.fold_journal_recovered += 1;
        }
        Ok(entry)
    }
}

impl Entry {
    // Keep the opening user and one anchor per block in transcript order. The
    // kernel replaces each anchor with the same carrier as on a full resend.
    fn index_visible(&mut self) {
        if self.session.state().active_blocks().next().is_none() {
            self.history.visible = None;
            return;
        }
        let mut owners = HashMap::new();
        for b in self.session.state().active_blocks() {
            for id in &b.effective {
                owners.entry(id.base()).or_insert(b.id);
            }
        }
        let first = self
            .history
            .rows
            .iter()
            .position(|r| r.message.role == Role::User);
        let mut seen = HashSet::new();
        self.history.visible = Some(
            self.history
                .rows
                .iter()
                .enumerate()
                .filter_map(|(i, r)| {
                    let owner = owners
                        .get(r.message.id.base())
                        .copied()
                        .filter(|_| Some(i) != first);
                    owner.is_none_or(|id| seen.insert(id)).then_some((i, owner))
                })
                .collect(),
        );
    }

    // SyncBlocks needs an original id; the budget must charge the carrier, not its original.
    fn anchor(&self, position: usize, id: BlockId) -> Message {
        let mut message =
            billion_context::pipeline::nodes::summary_message(self.session.block(id).unwrap());
        message.id = self.history.rows[position].message.id.clone();
        message
    }

    pub(super) fn load_active(&mut self, store: &Store, key: &str) -> Result<()> {
        let db = store.db.as_deref().ok_or("missing session storage")?;
        let all;
        let positions = match &self.history.visible {
            Some(visible) => visible,
            None => {
                all = (0..self.history.rows.len())
                    .map(|i| (i, None))
                    .collect::<Vec<_>>();
                &all
            }
        };
        let mut messages = Vec::with_capacity(positions.len());
        for chunk in positions.chunks(256) {
            let hashes: Vec<_> = chunk
                .iter()
                .filter(|(_, id)| id.is_none())
                .map(|&(i, _)| self.history.rows[i].hash)
                .collect();
            let mut blobs = db.blobs(&hashes)?.into_iter();
            for &(i, block) in chunk {
                messages.push(match block {
                    Some(id) => self.anchor(i, id),
                    None => self.history.rows[i]
                        .decode(&blobs.next().ok_or("missing active payload")?)?,
                });
            }
        }
        // Warm turns already captured the exact shapes and fingerprints the model saw.
        if self.history.source == ViewSource::Cold {
            // Active rows still include filtered text and hidden tool exchanges.
            // Even before the first fold, Pi's last reply may omit some rows.
            if self.protocol == "pi"
                && let Some(bytes) = pi_view(db, key)?
            {
                #[derive(Deserialize)]
                struct Patch {
                    id: String,
                    text: Option<String>,
                }
                #[derive(Deserialize)]
                struct Reply {
                    view: Vec<Patch>,
                }
                let reply: Reply = serde_json::from_slice(&bytes).map_err(err)?;
                let visible: HashMap<_, _> =
                    reply.view.into_iter().map(|p| (p.id, p.text)).collect();
                let view: Vec<_> = messages
                    .iter()
                    .filter_map(|m| {
                        if m.summary_of_block.is_some() {
                            return Some(m.clone());
                        }
                        Some(match visible.get(m.id.as_str())? {
                            Some(body) => m.clone().with_body(body),
                            None => m.clone(),
                        })
                    })
                    .collect();
                self.session.restore_view(&view);
            } else if self.metrics.artifact_writes > 0 || self.metrics.stub_reapply_items > 0 {
                // The wire archive contains originals, not the smaller previews sent to the model.
                let mut view = messages.clone();
                store.replay_artifacts(&self.session, &mut view);
                self.session.restore_view(&view);
            } else {
                self.session.restore_view(&messages);
            }
            self.history.source = ViewSource::Wire;
        }
        self.last_messages = messages;
        Ok(())
    }
}
