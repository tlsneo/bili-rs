//! A verified delta has an explicit parent, committed version and operation id.
//! Full provider resends take the prefix-check path in prepare_inner instead.
use super::*;
use crate::storage::{Op, Result};

impl Store {
    pub(super) async fn replay(&self, key: &str, op: &Op) -> Result<Option<Vec<u8>>> {
        let Some(db) = self.db.clone() else {
            return Ok(None);
        };
        let key = key.to_owned();
        let id = op.id.clone();
        let receipt = tokio::task::spawn_blocking(move || db.receipt(&key, &id))
            .await
            .map_err(|e| e.to_string())??;
        match receipt {
            Some((hash, _)) if hash != op.fingerprint => {
                Err("operation fingerprint conflict".into())
            }
            Some((_, result)) => Ok(Some(result)),
            None => Ok(None),
        }
    }

    /// The durable ACK is the committed version. Only a new turn produces a
    /// projection: a retry must neither run the kernel nor resend a model call.
    #[allow(
        dead_code,
        reason = "Rust delta entry point; provider requests still carry full transcripts"
    )]
    pub async fn append(
        &self,
        key: &str,
        version: u64,
        parent: &str,
        id: &str,
        delta: &[Message],
    ) -> Result<(u64, Option<Prepared>)> {
        let guard = self.lock_entry(key).await?;
        let mut op = Op::new(format!("append:{id}"), &(version, parent, delta))?;
        if let Some(bytes) = self.replay(key, &op).await? {
            let ack = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
            return Ok((ack, None));
        }
        let entry = guard.as_ref().ok_or("missing session; send full history")?;
        let tail = entry.history.rows.last().map(|r| r.message.id.as_str());
        if version != entry.version || tail != Some(parent) {
            return Err("append cursor changed; reconcile history".into());
        }
        let mut ids = std::collections::HashSet::new();
        if delta
            .iter()
            .any(|m| !ids.insert(&m.id) || entry.session.state().refs.get(&m.id).is_some())
        {
            return Err("existing message id; reconcile history".into());
        }
        let next = version + 1;
        op.result = next.to_string().into_bytes();
        let mut guard = self.with_messages(key, guard).await?;
        let entry = guard.as_mut().unwrap();
        entry.history.pending.op = Some(op);
        entry.history.source = ViewSource::Cursor;
        let messages = entry.extend_active(delta);
        let raw = entry
            .raw_input_estimate
            .unwrap_or_default()
            .saturating_add(estimate_messages_tokens(delta));
        let overhead = entry.fixed_overhead_estimate.unwrap_or_default();
        let prepared = self.project(key, entry, &messages, raw, overhead, None, false);
        self.persist(key, guard).await?;
        Ok((next, Some(prepared)))
    }
}
