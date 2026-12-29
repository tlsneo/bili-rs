//! Pi keeps the original messages. Send back their order, tags and replacements,
//! never a second copy of unchanged text, tool arguments, signatures or images.
use super::*;
use crate::storage::{Op, Result};
use billion_context::strip_ref_tag;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Turn {
    pub conversation_id: String,
    pub operation_id: String,
    pub context_limit: u32,
    model: String,
    cursor: Option<Cursor>,
    messages: Vec<Message>,
}

#[derive(Deserialize, Serialize)]
struct Cursor {
    // Usage and fold commits advance the storage version, not Pi's message tree.
    turn: u64,
    parent: String,
}

#[derive(Serialize)]
struct Patch<'a> {
    id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    tag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<&'a str>,
}

fn projection(entry: &Entry, prepared: &Prepared, parent: &str) -> Vec<u8> {
    let originals: HashMap<_, _> = entry
        .last_messages
        .iter()
        .map(|m| (&m.id, m.content.body()))
        .collect();
    let mut view = Vec::with_capacity(prepared.messages.len());
    for m in &prepared.messages {
        let mut patch = Patch {
            id: m.id.as_str(),
            tag: None,
            text: None,
        };
        let body = match &m.content {
            Content::Text(text) if m.summary_of_block.is_some() => Some(text.as_ref()),
            Content::Text(text) => {
                let raw = strip_ref_tag(text);
                if raw.len() != text.len() {
                    patch.tag = Some(text[..text.len() - raw.len()].to_string());
                }
                Some(raw)
            }
            Content::ToolResult { content, .. } => {
                if let Some(r) = entry.session.state().refs.ref_of(&m.id) {
                    patch.tag = Some(format!("<acp type=\"tool-result\">{r}</acp>\n"));
                }
                Some(content.as_ref())
            }
            _ => None,
        };
        if body.is_some() && originals.get(&m.id) != Some(&body) {
            patch.text = body;
        }
        view.push(patch);
    }
    #[derive(Serialize)]
    struct Reply<'a> {
        cursor: Cursor,
        view: Vec<Patch<'a>>,
        nudge: &'a Option<String>,
    }
    serde_json::to_vec(&Reply {
        cursor: Cursor {
            turn: entry.requests,
            parent: parent.to_owned(),
        },
        view,
        nudge: &prepared.nudge,
    })
    .expect("Pi projection contains only strings and a turn number")
}

impl Store {
    /// None asks Pi to resend its current branch. Never append to an unknown prefix.
    pub async fn pi_turn(&self, turn: Turn) -> Result<Option<Vec<u8>>> {
        let key = &turn.conversation_id;
        let mut op = Op::new(format!("pi:{}", turn.operation_id), &turn)?;
        let mut guard = self.lock_entry(key).await?;
        if let Some(ack) = self.replay(key, &op).await? {
            let entry = guard.as_ref().ok_or("missing Pi session")?;
            if ack != entry.requests.to_string().as_bytes() {
                return Ok(None);
            }
            let db = self.db.clone().unwrap();
            let key = key.clone();
            return tokio::task::spawn_blocking(move || {
                Ok(db
                    .read(&key, records::PI_VIEW, 0, 0)?
                    .pop()
                    .map(|(_, bytes)| bytes))
            })
            .await
            .map_err(|e| e.to_string())?;
        }
        let messages = &turn.messages;
        let parent = messages
            .last()
            .map(|m| m.id.as_str())
            .or_else(|| turn.cursor.as_ref().map(|c| c.parent.as_str()))
            .unwrap_or_default();
        let prepared = if let Some(cursor) = turn.cursor.as_ref() {
            let Some(entry) = guard.as_ref() else {
                return Ok(None);
            };
            if entry.requests != cursor.turn
                || entry.context_limit != turn.context_limit
                || entry.model.as_deref() != Some(&turn.model)
                || entry
                    .history
                    .rows
                    .last()
                    .map(|r| r.message.id.as_str())
                    .unwrap_or_default()
                    != cursor.parent
                || !entry.fresh_delta(messages)
            {
                return Ok(None);
            }
            guard = self.with_messages(key, guard).await?;
            self.project_delta(key, guard.as_mut().unwrap(), messages)
        } else {
            self.initialize(&mut guard, turn.context_limit);
            let entry = guard.as_mut().unwrap();
            entry.protocol = "pi".into();
            entry.history.source = ViewSource::Cursor;
            let input = entry.reconcile_history(messages);
            self.project(
                key,
                entry,
                &input,
                estimate_messages_tokens(messages),
                0,
                Some(turn.model),
                false,
            )
        };
        let entry = guard.as_mut().unwrap();
        let bytes = projection(entry, &prepared, parent);
        // Only the latest projection is replayable. Keep one replaceable record,
        // not a copy of every active window in the operation ledger.
        op.result = entry.requests.to_string().into_bytes();
        entry.history.pending.op = Some(op);
        entry
            .history
            .pending
            .records
            .push((records::PI_VIEW, 0, bytes.clone()));
        self.persist(key, guard).await?;
        Ok(Some(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn latest_prompt_calibrates_pi_status_and_the_next_turn() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let turn = |id: &str, cursor, messages| Turn {
            conversation_id: "s".into(),
            operation_id: id.into(),
            context_limit: 272_000,
            model: "local".into(),
            cursor,
            messages,
        };
        let first = vec![Message::text("a", Role::User, "x".repeat(40))];
        let second = vec![
            Message::text("b", Role::Assistant, "x".repeat(80)),
            Message::text("c", Role::User, "x".repeat(52)),
        ];
        let cursor = |turn, parent: &str| {
            Some(Cursor {
                turn,
                parent: parent.into(),
            })
        };
        for (request, input, cached) in [
            (turn("1", None, first), 13_619, 0),
            (turn("2", cursor(1, "a"), second), 77, 13_619),
        ] {
            let usage = Usage {
                input,
                cached,
                output: 100,
                context: (input + cached) as u32,
            };
            store.pi_turn(request).await.unwrap().unwrap();
            store
                .record_usage("s", Some("local"), usage, None)
                .await
                .unwrap();
        }
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let status = store.tool("s", 272_000, "acp_status", &json!({})).await.0;
        assert!(
            status.contains("13,696 / 272,000 tokens (5% used)"),
            "{status}"
        );
        let totals = store.tool("s", 272_000, "acp_cache", &json!({})).await.0;
        assert!(totals.contains("27315 input tokens (including 13619 cached)"));

        let more = vec![Message::text("d", Role::Assistant, "x".repeat(4_000))];
        store
            .pi_turn(turn("3", cursor(2, "c"), more))
            .await
            .unwrap()
            .unwrap();
        let status = store.tool("s", 272_000, "acp_status", &json!({})).await.0;
        assert!(status.contains("Estimated · Context: 14,696 / 272,000"));
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn restart_replays_only_the_last_view_and_rejects_a_stale_parent() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let request = |id: &str, cursor| Turn {
            conversation_id: "s".into(),
            operation_id: id.into(),
            context_limit: 200_000,
            model: "local".into(),
            cursor,
            messages: vec![Message::text(id, Role::User, "same text")],
        };
        let store = Store::with_dir(dir.clone()).await;
        let first = store.pi_turn(request("a", None)).await.unwrap().unwrap();
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        assert_eq!(
            store.pi_turn(request("a", None)).await.unwrap().unwrap(),
            first
        );
        let cursor = || {
            Some(Cursor {
                turn: 1,
                parent: "a".into(),
            })
        };
        let next = store
            .pi_turn(request("b", cursor()))
            .await
            .unwrap()
            .unwrap();
        let view: Value = serde_json::from_slice(&next).unwrap();
        assert_eq!(view["cursor"]["turn"], 2);
        assert!(view["view"][1]["tag"].as_str().unwrap().contains("m00002"));
        assert!(!String::from_utf8(next).unwrap().contains("same text"));
        assert!(
            store
                .pi_turn(request("c", cursor()))
                .await
                .unwrap()
                .is_none()
        );
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }
}
