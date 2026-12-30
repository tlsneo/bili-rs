//! Only committed, idle sessions can be dropped. A waiter owns the same Arc as
//! the current worker, so retiring a slot cannot create a second session lock.
use super::*;
use std::mem::{size_of, size_of_val};
use std::time::Instant;

pub(super) const BUDGET: usize = 512 * 1024 * 1024;

pub(super) struct Cached {
    pub slot: Slot,
    touched: Instant,
    bytes: usize,
}

#[derive(Default)]
pub(super) struct Cache {
    pub slots: HashMap<String, Cached>,
    pub bytes: usize,
}

impl Cache {
    pub fn acquire(&mut self, key: &str) -> Slot {
        let now = Instant::now();
        let item = self.slots.entry(key.to_owned()).or_insert_with(|| Cached {
            slot: Slot::default(),
            touched: now,
            bytes: 0,
        });
        item.touched = now;
        item.slot.clone()
    }

    pub fn loaded_count(&self) -> usize {
        // A billing-only update can acquire a slot without loading an entry.
        self.slots.values().filter(|item| item.bytes != 0).count()
    }

    fn resize(&mut self, key: &str, bytes: usize) {
        let item = self.slots.get_mut(key).unwrap();
        self.bytes = self.bytes - item.bytes + bytes;
        item.bytes = bytes;
    }

    // Move evicted entries out before dropping potentially large allocations.
    fn trim(&mut self, budget: usize) -> Vec<Cached> {
        if self.bytes <= budget {
            return Vec::new();
        }
        let mut idle = Vec::new();
        for (key, item) in &self.slots {
            if Arc::strong_count(&item.slot) == 1
                && item.slot.try_lock().is_ok_and(|slot| {
                    slot.as_ref()
                        .is_none_or(|e| !e.fallback_in_flight && !e.speculation_in_flight)
                })
            {
                idle.push((item.touched, key.clone()));
            }
        }
        idle.sort_unstable();
        let mut evicted = Vec::new();
        for (_, key) in idle {
            let item = self.slots.remove(&key).unwrap();
            self.bytes -= item.bytes;
            evicted.push(item);
            if self.bytes <= budget {
                break;
            }
        }
        evicted
    }
}

impl Entry {
    // Budget resident payloads and index allocations, not compressed disk bytes.
    // Never walk the folded message ids on a warm append.
    pub(super) fn cache_bytes(&self) -> usize {
        let state = self.session.state();
        let bodies: usize = self
            .last_messages
            .iter()
            .map(|m| {
                m.content
                    .body()
                    .or_else(|| m.content.tool_arguments())
                    .map_or(0, str::len)
            })
            .sum();
        let blocks: usize = state
            .blocks
            .iter()
            .map(|b| {
                size_of::<Block>()
                    + b.summary.len()
                    + size_of_val(b.direct.as_slice())
                    + size_of_val(b.effective.as_slice())
            })
            .sum();
        // Approximate per-ref heap cost: both lookup directions, token count,
        // shared id, fingerprint and coverage indexes, including table slack.
        size_of::<Self>()
            + bodies
            + blocks
            + size_of_val(self.last_messages.as_slice())
            + self.history.visible.as_deref().map_or(0, size_of_val)
            + self.history.rows.capacity() * size_of::<crate::message_record::MessageRecord>()
            + self.history.message_pages.capacity() * size_of::<usize>()
            + self.history.ref_pages.capacity() * size_of::<u32>()
            + state.refs.len() * 256
    }
}

impl Store {
    pub(super) async fn account(
        &self,
        key: &str,
        bytes: usize,
        release: Option<OwnedMutexGuard<Option<Entry>>>,
    ) {
        let mut cache = self.inner.lock().await;
        cache.resize(key, bytes);
        drop(release);
        let evicted = cache.trim(self.cache_budget);
        drop(cache);
        drop(evicted);
    }
}
