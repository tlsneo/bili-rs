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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    preflight: Option<Preflight>,
}

#[derive(Deserialize, Serialize)]
struct Preflight {
    version: u64,
    digest: String,
    summary: String,
}

// The footer never needs the transcript, summary text or artifact inventory.
#[derive(Default, Serialize)]
pub struct Footer {
    compressed: u64,
    decompressed: usize,
    retrieved: u64,
    tiers: [usize; 3],
    tokens: u64,
}

impl Entry {
    fn footer(&self) -> Footer {
        let status = self.session.status();
        let state = self.session.state();
        Footer {
            compressed: status.compression_count,
            decompressed: state.blocks.iter().filter(|b| b.restored_inline).count(),
            retrieved: state.stats.retrieval_count,
            tiers: status.tiers,
            tokens: status.tokens_compressed,
        }
    }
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
        .map(|m| {
            (
                &m.id,
                m.content.body().or_else(|| m.content.tool_arguments()),
            )
        })
        .collect();
    // Charge the final view, not the untruncated archive. Pi adds its own
    // system message, tool declarations and image costs outside this view.
    let mut tokens = estimate_messages_tokens(&prepared.messages);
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
            Content::ToolCall { arguments, .. } => Some(arguments.as_ref()),
            Content::ToolResult { content, .. } => {
                if let Some(r) = entry.session.state().refs.ref_of(&m.id) {
                    let tag = format!("<acp type=\"tool-result\">{r}</acp>\n");
                    tokens = tokens.saturating_add(crate::prune::estimate_tokens(&tag));
                    patch.tag = Some(tag);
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
        version: u64,
        tokens: u32,
        cursor: Cursor,
        view: Vec<Patch<'a>>,
        nudge: &'a Option<String>,
        footer: Footer,
    }
    if let Some(nudge) = &prepared.nudge {
        tokens = tokens.saturating_add(crate::prune::estimate_tokens(nudge));
    }
    serde_json::to_vec(&Reply {
        version: entry.version + 1,
        tokens,
        cursor: Cursor {
            turn: entry.requests,
            parent: parent.to_owned(),
            preflight: None,
        },
        view,
        nudge: &prepared.nudge,
        footer: entry.footer(),
    })
    .expect("Pi projection contains only strings and a turn number")
}

impl Store {
    pub async fn pi_footer(&self, key: &str) -> Option<Footer> {
        self.existing(key)
            .await
            .as_ref()
            .filter(|entry| entry.protocol == "pi")
            .map(Entry::footer)
    }

    async fn last_pi_view(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let db = self.db.clone().ok_or("missing Pi storage")?;
        let key = key.to_owned();
        tokio::task::spawn_blocking(move || records::pi_view(db.as_ref(), &key))
            .await
            .map_err(|e| e.to_string())?
    }

    // The lock ends here, before Pi makes a potentially slow model call.
    pub async fn pi_preflight(&self, key: &str, version: u64) -> Result<Value> {
        let guard = self.lock_session(key).await?;
        let entry = guard.as_ref().ok_or("missing Pi session")?;
        let Some(plan) = self.preflight_plan(key, entry, version).await? else {
            return Ok(Value::Null);
        };
        let distill = matches!(plan.range.start, Boundary::Block(_));
        Ok(json!({"digest": plan.digest, "text": plan.text, "distill": distill}))
    }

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
            return self.last_pi_view(key).await;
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
            let entry = guard.as_mut().unwrap();
            if let Some(fold) = &cursor.preflight {
                if !messages.is_empty() {
                    return Err("preflight requires an unchanged Pi cursor".into());
                }
                let plan = self
                    .preflight_plan(key, entry, fold.version)
                    .await?
                    .ok_or("preflight range no longer available")?;
                entry.apply_preflight(plan, fold)?;
            }
            self.project_delta(key, entry, messages)
        } else {
            self.initialize(&mut guard, turn.context_limit, "pi");
            let entry = guard.as_mut().unwrap();
            entry.history.source = ViewSource::Cursor;
            let input = entry.reconcile_history(messages);
            let raw = matches!(input, std::borrow::Cow::Owned(_))
                .then(|| estimate_messages_tokens(messages));
            self.project(key, entry, &input, raw, 0, Some(turn.model), false)
        };
        let entry = guard.as_mut().unwrap();
        let bytes = projection(entry, &prepared, parent);
        // Only the latest projection is replayable. Keep one replaceable record,
        // not a copy of every active window in the operation ledger.
        op.result = entry.requests.to_string().into_bytes();
        entry.history.pending.op = Some(op);
        let replay = zstd::bulk::compress(&bytes, 1).unwrap_or_else(|_| bytes.clone());
        entry
            .history
            .pending
            .records
            .push((records::PI_VIEW, 0, replay));
        self.persist(key, guard).await?;
        Ok(Some(bytes))
    }
}

struct Plan {
    session: Session,
    range: RequestedRange,
    source: Vec<Message>,
    digest: String,
    text: String,
}

impl Store {
    async fn preflight_plan(&self, key: &str, entry: &Entry, version: u64) -> Result<Option<Plan>> {
        if entry.protocol != "pi" || entry.version != version {
            return Err("Pi session changed during preflight; retry on the current branch".into());
        }
        // Never re-expand clipped messages or archived tool outputs for the summary call.
        #[derive(Deserialize)]
        struct Visible {
            id: String,
            text: Option<String>,
        }
        #[derive(Deserialize)]
        struct Reply {
            view: Vec<Visible>,
        }
        let bytes = self
            .last_pi_view(key)
            .await?
            .ok_or("missing Pi projection")?;
        let reply: Reply = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        let originals: HashMap<_, _> = entry
            .last_messages
            .iter()
            .map(|m| (m.id.as_str(), m))
            .collect();
        let mut messages = Vec::with_capacity(reply.view.len());
        for patch in reply.view {
            let message = if let Some(id) = patch
                .id
                .strip_prefix(billion_context::pipeline::nodes::SUMMARY_ID_PREFIX)
            {
                let mut m = Message::text(
                    &patch.id,
                    Role::System,
                    patch.text.ok_or("missing Pi summary")?,
                );
                m.summary_of_block = Some(BlockId::parse(id).ok_or("invalid Pi summary id")?);
                m
            } else {
                let &m = originals
                    .get(patch.id.as_str())
                    .ok_or("missing Pi message")?;
                match patch.text {
                    Some(body) => m.clone().with_body(&body),
                    None => m.clone(),
                }
            };
            messages.push(message);
        }
        let mut session = entry.session.fork();
        let Some((range, source)) = session.preflight_range(messages) else {
            return Ok(None);
        };
        let mut text = String::new();
        for message in &source {
            let reference = match message.summary_of_block {
                Some(id) => Boundary::Block(id),
                None => Boundary::Message(
                    session
                        .state()
                        .refs
                        .ref_of(&message.id)
                        .ok_or("missing preflight ref")?,
                ),
            };
            text.push_str(&format!("{reference} {}\n", render_message(message)));
        }
        let digest = hex_prefix(&Sha256::digest(text.as_bytes()), 32);
        Ok(Some(Plan {
            session,
            range,
            source,
            digest,
            text,
        }))
    }
}

impl Entry {
    fn apply_preflight(&mut self, plan: Plan, fold: &Preflight) -> Result<()> {
        let Plan {
            mut session,
            mut range,
            source,
            digest,
            ..
        } = plan;
        if fold.digest != digest {
            return Err("preflight source changed".into());
        }
        let summary = fold.summary.trim();
        if let Some(reason) = summary_carry::summary_defect(summary) {
            return Err(format!("preflight summary {reason}"));
        }
        let limits = &session.config().compress;
        if !(limits.min_summary_length..=limits.max_summary_length)
            .contains(&summary.chars().count())
        {
            return Err("preflight summary outside configured length limits".into());
        }
        let anchors = summary_carry::user_anchors(&source, (0, u32::MAX), |id| {
            session.state().refs.ref_of(id).map(|r| r.to_string())
        });
        let carry = summary_carry::render_carried(&anchors, summary, Default::default());
        range.summary =
            summary_carry::augment(summary, carry.as_deref(), limits.max_summary_length)
                .unwrap_or_else(|| summary.to_owned());
        let applied = session.apply_compression(CompressRequest {
            ranges: vec![range],
            now: now_ms(),
            call_id: None,
        });
        if applied.blocks.is_empty() {
            return Err("preflight fold refused".into());
        }
        // One source range can restore several sibling carriers.
        let mut tokens = 0u32;
        for &id in &applied.blocks {
            let carrier =
                billion_context::pipeline::nodes::summary_message(session.block(id).unwrap());
            tokens = tokens.saturating_add(estimate_messages_tokens(&[carrier]));
        }
        if tokens >= estimate_messages_tokens(&source) {
            return Err("preflight summary would not shrink the range".into());
        }
        self.session = session;
        self.credit_fold(&applied, Some("auto:preflight"));
        self.metrics.fallback_applied_blocks += applied.blocks.len() as u64;
        self.metrics.fold_applied += applied.blocks.len() as u64;
        self.last_nudge = None;
        self.nudge_pending = false;
        self.nudge_ignored_counted = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn recent_tool_overrides_survive_a_cold_fold() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let settings = json!({"preserveRecentTools": [" Re* "]});
        let store = Store::with_dir(dir.clone())
            .await
            .with_compress_settings(&settings);
        let turn = Turn {
            conversation_id: "s".into(),
            operation_id: "first".into(),
            context_limit: 48_000,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("ask", Role::User, "check this file"),
                Message::tool_call("c1", "Read", "1", "{}"),
                Message::tool_result("r1", "Read", "1", "file content ".repeat(500)),
                Message::tool_call("c2", "bash", "2", "{}"),
                Message::tool_result("r2", "bash", "2", "test output ".repeat(500)),
            ],
        };
        store.pi_turn(turn).await.unwrap().unwrap();
        drop(store);
        let store = Store::with_dir(dir.clone())
            .await
            .with_compress_settings(&settings);
        let args = json!({"content": "m00002–m00005 checks\nThe command finished successfully. The failing test was not reproduced."});
        let (text, outcome, _) = store.tool("s", 48_000, "compress", &args).await;
        assert_eq!(outcome, Some("applied"), "{text}");
        let (raw, ..) = store
            .tool("s", 48_000, "retrieve_raw", &json!({"block":"b1"}))
            .await;
        assert!(raw.contains("test output") && !raw.contains("file content"));
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn latest_tool_pair_survives_restart_then_becomes_foldable() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let settings = json!({
            "preserveRecentMessages": 0, "preserveRecentTokens": 0,
            "protectedLatestTools": [" Todo_* "], "protectedTools": ["LOCKED"]
        });
        let request = |op: &str, cursor, messages| Turn {
            conversation_id: "s".into(),
            operation_id: op.into(),
            context_limit: 48_000,
            model: "local".into(),
            cursor,
            messages,
        };
        let store = Store::with_dir(dir.clone())
            .await
            .with_compress_settings(&settings);
        let first = request(
            "first",
            None,
            vec![
                Message::text("start", Role::User, "begin"),
                Message::tool_call("a", "todo_list", "1", "{}"),
                Message::tool_result("b", "", "1", "old snapshot ".repeat(600)),
                Message::tool_call("c", "locked", "2", "{}"),
                Message::tool_result("d", "locked", "2", "always visible ".repeat(600)),
            ],
        );
        let reply: Value =
            serde_json::from_slice(&store.pi_turn(first).await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["view"].as_array().unwrap().len(), 5);
        for i in [2, 4] {
            assert!(
                reply["view"][i]["tag"].is_null(),
                "protected result {i} received a ref"
            );
        }
        drop(store);
        let store = Store::with_dir(dir.clone())
            .await
            .with_compress_settings(&settings);
        let cursor = || serde_json::from_value(reply["cursor"].clone()).unwrap();
        let duplicate = request(
            "duplicate",
            Some(cursor()),
            vec![Message::text("b", Role::User, "collision")],
        );
        assert!(store.pi_turn(duplicate).await.unwrap().is_none());
        assert!(
            store
                .pi_preflight("s", reply["version"].as_u64().unwrap())
                .await
                .unwrap()
                .is_null()
        );
        let next = request(
            "next",
            Some(cursor()),
            vec![
                Message::tool_call("e", "todo_update", "3", "{}"),
                Message::tool_result("f", "todo_update", "3", "new snapshot ".repeat(600)),
            ],
        );
        let view: Value =
            serde_json::from_slice(&store.pi_turn(next).await.unwrap().unwrap()).unwrap();
        assert!(view["view"][2]["tag"].as_str().unwrap().contains("m00003"));
        for i in [4, 6] {
            assert!(view["view"][i]["tag"].is_null());
        }
        let plan = store
            .pi_preflight("s", view["version"].as_u64().unwrap())
            .await
            .unwrap();
        let source = plan["text"].as_str().unwrap();
        assert!(source.contains("old snapshot") && source.contains("[tool call todo_list]"));
        assert!(!source.contains("new snapshot") && !source.contains("always visible"));
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn preflight_revalidates_the_source_and_commits_once_even_across_restart() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let request = |op: &str, cursor, messages| Turn {
            conversation_id: "s".into(),
            operation_id: op.into(),
            context_limit: 48_000,
            model: "local".into(),
            cursor,
            messages,
        };
        let mut media = Message::text("image", Role::User, "image data ".repeat(600));
        media.unrecoverable_payload = true;
        let first = request(
            "first",
            None,
            vec![
                Message::text("a", Role::User, "opening ".repeat(800)),
                media,
                Message::tool_call("call", "read", "tool", "{}"),
                Message::tool_result("result", "read", "tool", "source code ".repeat(700)),
                Message::text("z", Role::User, "live task ".repeat(600)),
            ],
        );
        let reply: Value =
            serde_json::from_slice(&store.pi_turn(first).await.unwrap().unwrap()).unwrap();
        let version = reply["version"].as_u64().unwrap();
        let plan = store.pi_preflight("s", version).await.unwrap();
        let text = plan["text"].as_str().unwrap();
        assert!(text.contains("[tool call read]") && text.contains("source code"));
        for protected in ["opening", "image data", "live task"] {
            assert!(!text.contains(protected));
        }
        let digest = plan["digest"].as_str().unwrap();
        let submit = |version, digest: &str, summary: &str| {
            let mut cursor: Cursor = serde_json::from_value(reply["cursor"].clone()).unwrap();
            cursor.preflight = Some(Preflight {
                version,
                digest: digest.into(),
                summary: summary.into(),
            });
            request("commit", Some(cursor), vec![])
        };
        let summary = "The read tool returned source code. Continue with the latest user task.";
        assert!(
            store
                .pi_turn(submit(version, "wrong", summary))
                .await
                .is_err()
        );
        assert!(
            store
                .pi_turn(submit(version, digest, &"x".repeat(9000)))
                .await
                .is_err()
        );
        // A concurrent tool call changes the durable version without advancing the cursor.
        store.tool("s", 48_000, "compress", &json!({})).await;
        assert!(
            store
                .pi_turn(submit(version, digest, summary))
                .await
                .is_err()
        );
        assert_eq!(store.pi_footer("s").await.unwrap().compressed, 0);
        let current = store
            .lock_session("s")
            .await
            .unwrap()
            .as_ref()
            .unwrap()
            .version;
        let commit = || submit(current, digest, summary);
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let bytes = store.pi_turn(commit()).await.unwrap().unwrap();
        let folded: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(folded["footer"]["compressed"], 1);
        assert!(folded["tokens"].as_u64() < reply["tokens"].as_u64());
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        assert_eq!(store.pi_turn(commit()).await.unwrap().unwrap(), bytes);
        let (raw, ..) = store
            .tool("s", 48_000, "retrieve_raw", &json!({"block":"b1"}))
            .await;
        assert!(raw.contains("source code") && !raw.contains("live task"));
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn repeated_compress_failure_survives_restart_but_not_a_real_fold() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let turn = Turn {
            conversation_id: "s".into(),
            operation_id: "first".into(),
            context_limit: 200_000,
            model: "local".into(),
            cursor: None,
            messages: (1..=8)
                .map(|i| {
                    let len = if i <= 2 { 800 } else { 5000 };
                    Message::text(format!("raw_{i}"), Role::Assistant, "x".repeat(len))
                })
                .collect(),
        };
        store.pi_turn(turn).await.unwrap().unwrap();
        let args =
            |span: &str| json!({"content": format!("{span} notes\n{}", "summary ".repeat(20))});
        let small = args("m00001–m00002");
        let first = store
            .dispatch("s", 200_000, "compress", &small, Some("a"), None)
            .await;
        assert_eq!(first.1, Some("refused"));
        assert!(first.0.contains("1600 chars") && !first.0.contains("Repeat-failure guard"));
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let status = store.status_json("s").await.unwrap();
        assert_eq!(
            status["foldTxn"]["recentFailures"],
            json!([{"spec":"m00001..m00002", "reason":"too_small"}])
        );
        // Re-delivery is not a new model attempt.
        assert_eq!(
            store
                .dispatch("s", 200_000, "compress", &small, Some("a"), None)
                .await,
            first
        );
        let reverse = args("m00002–m00001");
        let (text, outcome, _) = store
            .dispatch("s", 200_000, "compress", &reverse, Some("b"), None)
            .await;
        assert_eq!(outcome, Some("refused"));
        for expected in [
            "1600 chars",
            "reversed",
            "Repeat-failure guard",
            "2 time(s)",
            "do NOT re-issue",
            "acp_status",
        ] {
            assert!(text.contains(expected), "{text}");
        }
        let fold = args("m00003–m00004");
        let applied = store.tool("s", 200_000, "compress", &fold).await;
        assert_eq!(applied.1, Some("applied"), "{}", applied.0);
        assert_eq!(store.tool("s", 200_000, "compress", &small).await, first);
        let (_, outcome, blocks) = store.tool("s", 200_000, "compress", &fold).await;
        assert_eq!((outcome, blocks), (Some("success"), Some(0)));
        let (again, ..) = store.tool("s", 200_000, "compress", &small).await;
        assert!(
            again.contains("2 time(s)"),
            "a no-op must not clear failures: {again}"
        );
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    fn breaker_turn(key: &str) -> Turn {
        Turn {
            conversation_id: key.into(),
            operation_id: "first".into(),
            context_limit: 200_000,
            model: "local".into(),
            cursor: None,
            messages: (1..=8)
                .map(|i| Message::text(format!("a{i}"), Role::Assistant, "x".repeat(5000)))
                .collect(),
        }
    }

    #[tokio::test]
    async fn batch_refusal_survives_restart_and_protected_siblings_are_skipped() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        store.pi_turn(breaker_turn("s")).await.unwrap().unwrap();
        let batch = |middle: &str| {
            let first = "a".repeat(50);
            json!({
                "content": format!("m00001–m00001\n{first}\nm00008–m00008\n{middle}\nm00002–m00002\nSecond."),
                "summaryMaxChars": 60,
            })
        };
        let bad = batch(&"b".repeat(61));
        let refused = store
            .dispatch("s", 200_000, "compress", &bad, Some("bad"), None)
            .await;
        assert_eq!(
            (refused.1, refused.2),
            (Some("refused"), Some(0)),
            "{}",
            refused.0
        );
        assert!(refused.0.contains("m00008") && refused.0.contains("summaryMaxChars"));
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let replay = store
            .dispatch("s", 200_000, "compress", &bad, Some("bad"), None)
            .await;
        assert_eq!(replay, refused);
        assert_eq!(store.pi_footer("s").await.unwrap().tokens, 0);
        let (text, outcome, count) = store.tool("s", 200_000, "compress", &batch("")).await;
        assert_eq!((outcome, count), (Some("refused"), Some(0)), "{text}");
        let (text, outcome, count) = store
            .tool("s", 200_000, "compress", &batch("Latest."))
            .await;
        assert_eq!((outcome, count), (Some("applied"), Some(2)), "{text}");
        assert!(
            text.contains("b1, b2") && text.contains("do not resend"),
            "{text}"
        );
        assert_eq!(store.pi_footer("s").await.unwrap().tokens, 2500);
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn net_shrink_checks_the_whole_batch_without_arming_the_breaker() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        store.pi_turn(breaker_turn("s")).await.unwrap().unwrap();
        // Each source costs 1250 tokens. The first summary grows by 250.
        let batch = |n| {
            json!({"ranges": [
                {"start":"m00001", "end":"m00001", "summary":"甲".repeat(1500)},
                {"start":"m00002", "end":"m00002", "summary":"乙".repeat(n)}
            ]})
        };
        let neutral = batch(1000);
        let first = store
            .dispatch("s", 200_000, "compress", &neutral, Some("one"), None)
            .await;
        assert_eq!((first.1, first.2), (Some("refused"), Some(0)));
        assert!(first.0.contains("unchanged") && first.0.contains("shorter summary"));
        assert_eq!(first.0.matches("Nothing was folded").count(), 1);
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let replay = store
            .dispatch("s", 200_000, "compress", &neutral, Some("one"), None)
            .await;
        assert_eq!(replay, first);
        for n in [2, 3] {
            let (text, outcome, count) = store.tool("s", 200_000, "compress", &batch(1001)).await;
            assert_eq!((outcome, count), (Some("refused"), Some(0)), "{text}");
            assert!(text.contains("grow the context by 1 "), "{text}");
            assert!(text.contains(&format!("{n} time(s)")), "{text}");
            assert!(!text.contains("CIRCUIT BREAKER"), "{text}");
        }
        let status = store.status_json("s").await.unwrap();
        assert_eq!(
            status["foldTxn"]["recentFailures"][0]["reason"],
            "gate:no-net-shrink"
        );
        assert_eq!(status["blocks"], json!([]));
        assert_eq!(store.pi_footer("s").await.unwrap().tokens, 0);

        // Even one token of aggregate savings is enough. The rejected attempts used no IDs.
        let (text, outcome, count) = store.tool("s", 200_000, "compress", &batch(999)).await;
        assert_eq!((outcome, count), (Some("applied"), Some(2)), "{text}");
        assert!(text.contains("b1, b2"), "{text}");
        // Replacing b2 removes its 999-token summary, not the 1250-token original again.
        let merge = |n| json!({"ranges":[{"start":"b2", "end":"b2", "summary":"丙".repeat(n)}]});
        let (text, outcome, _) = store.tool("s", 200_000, "compress", &merge(1000)).await;
        assert_eq!(outcome, Some("refused"), "{text}");
        assert!(text.contains("no net shrink"), "{text}");
        assert_eq!(store.pi_footer("s").await.unwrap().tiers, [2, 0, 0]);
        let (text, outcome, _) = store.tool("s", 200_000, "compress", &merge(998)).await;
        assert_eq!(outcome, Some("applied"), "{text}");
        assert_eq!(store.pi_footer("s").await.unwrap().tiers, [1, 1, 0]);
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn breaker_counts_failed_calls_per_session_and_discharges_on_net_savings() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        for key in ["a", "b"] {
            store.pi_turn(breaker_turn(key)).await.unwrap();
        }
        let bad = json!({"content":"no range"});
        let first = store
            .dispatch("a", 200_000, "compress", &bad, Some("id"), None)
            .await;
        assert_eq!(first.1, Some("refused"));
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        assert_eq!(
            store
                .dispatch("a", 200_000, "compress", &bad, Some("id"), None)
                .await,
            first
        );
        let summary = "notes ".repeat(20);
        let batch = json!({"content":format!("b11–b12\n{summary}\nb13–b14\n{summary}")});
        let (text, ..) = store.tool("a", 200_000, "compress", &batch).await;
        assert!(!text.contains("CIRCUIT BREAKER"), "{text}");
        let fold = |start: &str, chars| json!({"ranges":[{"start":start,"end":start,"summary":"x".repeat(chars)}]});
        // 1250 gross minus 751 summary tokens: one token short of clearing the strikes.
        let small = fold("m00001", 3004);
        assert_eq!(
            store.tool("a", 200_000, "compress", &small).await.1,
            Some("applied")
        );
        let (text, ..) = store.tool("b", 200_000, "compress", &bad).await;
        assert!(!text.contains("CIRCUIT BREAKER"));
        let (text, ..) = store.tool("a", 200_000, "compress", &batch).await;
        assert!(
            text.contains("COMPRESS CIRCUIT BREAKER: 3 consecutive"),
            "{text}"
        );
        assert!(text.contains("do not poll acp_status") && !text.contains("Fix:"));
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let (status, ..) = store.tool("a", 200_000, "acp_status", &json!({})).await;
        assert!(
            status.contains("ARMED") && status.contains("3 / 3"),
            "{status}"
        );
        let (text, outcome, count) = store.tool("a", 200_000, "compress", &small).await;
        assert_eq!((outcome, count), (Some("success"), Some(0)));
        assert!(!text.contains("acp_status"), "{text}");
        let (text, ..) = store.tool("a", 200_000, "compress", &batch).await;
        assert!(
            text.contains("4 consecutive") && !text.contains("b11") && !text.contains("acp_status"),
            "{text}"
        );
        let (text, ..) = store.tool("a", 200_000, "compress", &bad).await;
        assert!(
            text.contains("5 consecutive") && text.contains("content"),
            "{text}"
        );
        // Session B has only one strike. Its fourth call must still execute after three failures.
        for expected in [false, true] {
            let (text, ..) = store.tool("b", 200_000, "compress", &batch).await;
            assert_eq!(text.contains("CIRCUIT BREAKER"), expected, "{text}");
        }
        let big = fold("m00002", 3000);
        for key in ["b", "a"] {
            let (_, outcome, count) = store.tool(key, 200_000, "compress", &big).await;
            assert_eq!((outcome, count), (Some("applied"), Some(1)));
            let (status, ..) = store.tool(key, 200_000, "acp_status", &json!({})).await;
            assert!(!status.contains("ARMED"), "{status}");
        }
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn breaker_allows_one_kernel_rescue_but_reanchors_after_a_history_rewrite() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = Store::with_dir(dir.clone()).await;
        let turn = |key: &str, id: &str| Turn {
            conversation_id: key.into(),
            operation_id: id.into(),
            context_limit: 40_000,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("user", Role::User, "Measure"),
                Message::text("a", Role::Assistant, "a".repeat(48_000)),
                Message::text("b", Role::Assistant, "b".repeat(56_000)),
                Message::text("tail", Role::User, "c".repeat(24_000)),
                Message::text("reply", Role::Assistant, "Ok"),
                Message::text("last", Role::User, "Continue"),
            ],
        };
        let args = json!({"content":format!("m00001–m00010 history\n{}", "summary ".repeat(20))});
        let mut original = turn("rewrite", "old");
        original.messages = (1..=16)
            .map(|i| Message::text(format!("old{i}"), Role::Assistant, "old ".repeat(1000)))
            .collect();
        store.pi_turn(original).await.unwrap();
        assert_eq!(
            store.tool("rewrite", 40_000, "compress", &args).await.1,
            Some("applied")
        );
        // A surviving original with a reminted ID is not evidence of wholesale loss.
        let shifted = [Message::text("moved", Role::Assistant, "old ".repeat(1000))];
        let guard = store.lock_session("rewrite").await.unwrap();
        assert!(!guard.as_ref().unwrap().pi_folds_replaced(&shifted));
        drop(guard);
        for key in ["normal", "rewrite"] {
            store.pi_turn(turn(key, "1")).await.unwrap();
            for _ in 0..4 {
                let (text, result, ..) = store.tool(key, 40_000, "compress", &args).await;
                assert_eq!(result, Some("refused"), "{key}: {text}");
                if key == "rewrite" {
                    assert!(text.contains("substrate-destruction"), "{text}");
                    if text.contains("CIRCUIT BREAKER") {
                        assert!(
                            text.contains("run acp_status once") && !text.contains("do not poll")
                        );
                    }
                }
            }
            for id in ["2", "3", "4"] {
                if id == "4" {
                    drop(store);
                    store = Store::with_dir(dir.clone()).await;
                    let usage = Usage {
                        input: 34_000,
                        cached: 0,
                        output: 20,
                        context: 34_000,
                    };
                    store
                        .record_usage(key, Some("local"), usage, None)
                        .await
                        .unwrap();
                }
                let bytes = store.pi_turn(turn(key, id)).await.unwrap().unwrap();
                let reply: Value = serde_json::from_slice(&bytes).unwrap();
                if key == "normal" && id == "3" {
                    assert!(reply["nudge"].as_str().unwrap().contains("BREAKER RESCUE"));
                    assert_eq!(store.pi_turn(turn(key, id)).await.unwrap().unwrap(), bytes);
                } else {
                    assert!(reply["nudge"].is_null(), "{key}: {id}");
                }
            }
            let (status, ..) = store.tool(key, 40_000, "acp_status", &json!({})).await;
            assert!(
                status.contains("4 / 3") && status.contains("m000"),
                "{status}"
            );
            assert_eq!(status.contains("substrate-destruction"), key == "rewrite");
        }
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn refold_does_not_subsidize_fresh_ranges_or_survive_a_branch_edit() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let turn = |op: &str| {
            let mut turn = breaker_turn("s");
            turn.operation_id = op.into();
            turn.messages[1] = Message::text("a2", Role::Assistant, "short");
            turn
        };
        store.pi_turn(turn("first")).await.unwrap().unwrap();
        let fold = json!({"content": format!("m00001–m00001\n{}", "initial details ".repeat(24))});
        let result = store.tool("s", 200_000, "compress", &fold).await;
        assert_eq!(result.1, Some("applied"), "{}", result.0);
        store
            .tool("s", 200_000, "decompress", &json!({"blockId":"b1"}))
            .await;
        store.pi_turn(turn("expanded")).await.unwrap().unwrap();
        let mixed = json!({"content":"m00001–m00001\nThe initial configuration is ready for testing.\nm00002–m00002\nThe second check reported a short response."});
        let result = store.tool("s", 200_000, "compress", &mixed).await;
        assert!(result.0.contains("too small"), "{}", result.0);
        assert_eq!(store.pi_footer("s").await.unwrap().decompressed, 1);
        let mut edited = turn("edited");
        edited.messages[0] = Message::text("a1", Role::Assistant, "new branch ".repeat(600));
        store.pi_turn(edited).await.unwrap().unwrap();
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        assert_eq!(store.pi_footer("s").await.unwrap().decompressed, 0);
        let retry = json!({"content":"b1–b1\nThe old configuration is ready for testing."});
        let result = store.tool("s", 200_000, "compress", &retry).await;
        assert_eq!(result.2, Some(0), "{}", result.0);
        let result = store.tool("s", 200_000, "compress", &fold).await;
        assert_eq!(result.1, Some("applied"), "{}", result.0);
        assert!(result.0.contains("b2"), "{}", result.0);
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn footer_keeps_totals_when_a_block_is_unfolded() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = Store::with_dir(dir.clone()).await;
        let turn = |id: &str, context_limit| Turn {
            conversation_id: "s".into(),
            operation_id: id.into(),
            context_limit,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("a", Role::User, "Check the config"),
                Message::text("b", Role::Assistant, "Config details. ".repeat(400)),
                Message::text("log", Role::Assistant, "Log entry. ".repeat(2000)),
                Message::text("reply", Role::Assistant, "Checked"),
                Message::text("c", Role::User, "Continue"),
            ],
        };
        store
            .pi_turn(turn("first", 200_000))
            .await
            .unwrap()
            .unwrap();
        let fold = json!({"content": "m00002–m00002 config\nThe user chose a local configuration file and verified it works across restarts."});
        store.tool("s", 200_000, "compress", &fold).await;
        store
            .tool("s", 200_000, "retrieve_raw", &json!({"block":"b1"}))
            .await;
        let folded = store.pi_footer("s").await.unwrap();
        assert_eq!(folded.tiers, [1, 0, 0]);
        assert!(folded.tokens > 0);
        for restart in [false, true] {
            if restart {
                drop(store);
                store = Store::with_dir(dir.clone()).await;
            }
            let guard = store.lock_session("s").await.unwrap();
            let state = guard.as_ref().unwrap().session.state();
            assert!(state.content_index.is_empty(), "Pi uses stable message ids");
        }
        // A migrated session learns its real window only on the first resend.
        store
            .pi_turn(turn("resend", 272_000))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(store.pi_footer("s").await.unwrap().tiers, [1, 0, 0]);
        let args = json!({"refs":["m00002"], "limit":48});
        let (original, ..) = store.tool("s", 272_000, "retrieve_raw", &args).await;
        assert!(original.contains("Config details") && original.contains("nextOffset=48"));
        store
            .tool("s", 272_000, "decompress", &json!({"blockId":"b1"}))
            .await;
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let f = store.pi_footer("s").await.unwrap();
        assert_eq!((f.compressed, f.decompressed, f.retrieved), (1, 1, 2));
        assert_eq!(f.tiers, [0; 3]);
        assert_eq!(f.tokens, folded.tokens);
        store
            .pi_turn(turn("unfolded", 272_000))
            .await
            .unwrap()
            .unwrap();
        let shorter = "Local configuration was verified with a successful restart.";
        let args = json!({"content":format!("m00002–m00002\n{shorter}")});
        let result = store
            .dispatch("s", 272_000, "compress", &args, Some("refold"), None)
            .await;
        assert_eq!(result.1, Some("applied"), "{}", result.0);
        assert!(result.0.contains("b1"), "{}", result.0);
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        assert_eq!(
            store
                .dispatch("s", 272_000, "compress", &args, Some("refold"), None)
                .await,
            result
        );
        let f = store.pi_footer("s").await.unwrap();
        assert_eq!(
            (f.compressed, f.decompressed, f.tokens),
            (2, 0, folded.tokens)
        );
        assert_eq!(f.tiers, [1, 0, 0]);
        let bytes = store
            .pi_turn(turn("refolded", 272_000))
            .await
            .unwrap()
            .unwrap();
        let view: Value = serde_json::from_slice(&bytes).unwrap();
        let carrier = view["view"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["id"] == "acp_summary_b1")
            .unwrap();
        let body = carrier["text"].as_str().unwrap();
        assert!(body.contains("config") && body.ends_with(shorter), "{body}");
        let (raw, ..) = store
            .tool(
                "s",
                272_000,
                "retrieve_raw",
                &json!({"block":"b1", "limit":64}),
            )
            .await;
        assert!(raw.contains("Config details"), "{raw}");
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn preflight_distills_visible_summaries_and_the_gap_in_wire_order() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let turn = |op: &str| Turn {
            conversation_id: "s".into(),
            operation_id: op.into(),
            context_limit: 48_000,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("u", Role::User, "Begin"),
                Message::text("a", Role::Assistant, "raw A ".repeat(1000)),
                Message::text("g", Role::Assistant, "Important gap"),
                Message::text("b", Role::Assistant, "raw B ".repeat(1000)),
                Message::text("ask", Role::User, "Ready?"),
                Message::text("answer", Role::Assistant, "Yes"),
                Message::text("end", Role::User, "Continue ".repeat(2500)),
            ],
        };
        store.pi_turn(turn("first")).await.unwrap().unwrap();
        let summary = "The assistant checked the source and recorded the new configuration.";
        let args = json!({"content":format!("m00004–m00004 second\n{summary}\nm00002–m00002 first\n{summary}")});
        let (_, outcome, _) = store.tool("s", 48_000, "compress", &args).await;
        assert_eq!(outcome, Some("applied"));
        let view = store.pi_turn(turn("second")).await.unwrap().unwrap();
        let view: Value = serde_json::from_slice(&view).unwrap();
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let version = view["version"].as_u64().unwrap();
        let plan = store.pi_preflight("s", version).await.unwrap();
        assert_eq!(plan["distill"], true);
        let text = plan["text"].as_str().unwrap();
        assert!(text.find("second").unwrap() > text.find("Important gap").unwrap());
        assert!(text.find("first").unwrap() < text.find("Important gap").unwrap());
        assert!(!text.contains("raw A") && !text.contains("Continue"));
        let mut cursor: Cursor = serde_json::from_value(view["cursor"].clone()).unwrap();
        cursor.preflight = Some(Preflight {
            version,
            digest: plan["digest"].as_str().unwrap().into(),
            summary: summary.into(),
        });
        let commit = Turn {
            cursor: Some(cursor),
            messages: vec![],
            ..turn("merge")
        };
        let merged = store.pi_turn(commit).await.unwrap().unwrap();
        let merged: Value = serde_json::from_slice(&merged).unwrap();
        assert_eq!(merged["footer"]["tiers"], json!([0, 1, 0]));
        let (raw, ..) = store
            .tool("s", 48_000, "retrieve_raw", &json!({"block":"b3"}))
            .await;
        assert!(raw.contains("raw A") && raw.contains("raw B") && raw.contains("Important gap"));
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn restarted_merge_only_folds_originals_in_the_last_pi_view() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let turn = |op: &str| Turn {
            conversation_id: "s".into(),
            operation_id: op.into(),
            context_limit: 200_000,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("user", Role::User, "Read the chart"),
                Message::text("a", Role::Assistant, "First section. ".repeat(400)),
                Message::text("blank", Role::Assistant, "   "),
                Message::text("middle", Role::Assistant, "The chart shows the baseline"),
                Message::text("z", Role::Assistant, "Last section. ".repeat(400)),
                Message::text("tail", Role::User, "x".repeat(24_000)),
                Message::text("answer", Role::Assistant, "Fine"),
                Message::text("end", Role::User, "Continue"),
            ],
        };
        store.pi_turn(turn("first")).await.unwrap().unwrap();
        let summary = "The assistant examined the chart and reported the baseline measurements.";
        let fold = json!({"content":format!("m00002–m00002 first\n{summary}\nm00005–m00005 last\n{summary}")});
        let (receipt, outcome, _) = store.tool("s", 200_000, "compress", &fold).await;
        assert_eq!(outcome, Some("applied"), "{receipt}");
        let view = store.pi_turn(turn("second")).await.unwrap().unwrap();
        let view: Value = serde_json::from_slice(&view).unwrap();
        assert!(
            !view["view"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["id"] == "blank")
        );
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let merge = json!({"content":format!("b1–b2 chart\n{summary}")});
        let (receipt, outcome, _) = store.tool("s", 200_000, "compress", &merge).await;
        assert_eq!(outcome, Some("applied"), "{receipt}");
        let guard = store.lock_session("s").await.unwrap();
        let merged = guard
            .as_ref()
            .unwrap()
            .session
            .state()
            .active_blocks()
            .next()
            .unwrap();
        assert_eq!(merged.direct, [billion_context::MessageId::new("middle")]);
        drop(guard);
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn sparse_message_fold_archives_only_its_visible_originals_after_restart() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let turn = |op: &str| Turn {
            conversation_id: "s".into(),
            operation_id: op.into(),
            context_limit: 200_000,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("user", Role::User, "Inspect the report"),
                Message::text("a", Role::Assistant, "First section. ".repeat(200)),
                Message::text("middle", Role::Assistant, "Separate section. ".repeat(400)),
                Message::text("hidden", Role::Assistant, "   "),
                Message::text("detail", Role::Assistant, "Separate details."),
                Message::text("blank", Role::Assistant, "  "),
                Message::text("z", Role::Assistant, "Last section. ".repeat(200)),
                Message::text("tail", Role::User, "x".repeat(24_000)),
                Message::text("answer", Role::Assistant, "Fine"),
                Message::text("end", Role::User, "Continue"),
            ],
        };
        let summary = "The report covers the research and the corresponding implementation notes.";
        let fold = |span: &str| json!({"content":format!("{span} report\n{summary}")});
        store.pi_turn(turn("first")).await.unwrap().unwrap();
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let (text, outcome, _) = store
            .tool("s", 200_000, "compress", &fold("m00003–m00005"))
            .await;
        assert_eq!(outcome, Some("applied"), "{text}");
        let (raw, ..) = store
            .tool("s", 200_000, "retrieve_raw", &json!({"block":"b1"}))
            .await;
        assert!(raw.contains("Separate details") && !raw.contains("[hidden]"));
        store.pi_turn(turn("second")).await.unwrap().unwrap();
        let merge = json!({"content":"b1–b1 report\nThe report covers both research and implementation notes."});
        let (text, outcome, _) = store.tool("s", 200_000, "compress", &merge).await;
        assert_eq!(outcome, Some("applied"), "{text}");
        store.pi_turn(turn("third")).await.unwrap().unwrap();
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        let request = fold("m00002–m00007");
        let (text, outcome, _) = store.tool("s", 200_000, "compress", &request).await;
        assert_eq!(outcome, Some("applied"), "{text}");
        assert_eq!(store.pi_footer("s").await.unwrap().tiers, [1, 1, 0]);
        let (raw, ..) = store
            .tool("s", 200_000, "retrieve_raw", &json!({"block":"b3"}))
            .await;
        assert!(raw.contains("First section") && raw.contains("Last section"));
        assert!(!raw.contains("Separate section") && !raw.contains("[blank]"));
        store.pi_turn(turn("fourth")).await.unwrap().unwrap();
        let (text, outcome, count) = store.tool("s", 200_000, "compress", &request).await;
        assert_eq!((outcome, count), (Some("success"), Some(0)), "{text}");
        assert!(text.contains("do not resend"));
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn old_receipts_point_to_live_blocks_without_rewriting_pi_history() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir(dir.clone()).await;
        let mut turn = breaker_turn("s");
        turn.messages.extend([
            Message::tool_call("failed", "compress", "failed", "{}"),
            Message::tool_result(
                "error",
                "compress",
                "failed",
                "[Compression FAILED: invalid]",
            ),
        ]);
        let mut history = turn.messages.clone();
        store.pi_turn(turn).await.unwrap().unwrap();
        for (i, id) in [(1, "first"), (2, "second")] {
            let args = json!({"content": format!("m{i:05}–m{i:05} topic\n{}", id.repeat(300))});
            let (receipt, outcome, _) = store
                .dispatch("s", 200_000, "compress", &args, Some(id), None)
                .await;
            assert_eq!(outcome, Some("applied"), "{receipt}");
            history.push(Message::tool_call(
                format!("c{i}"),
                "compress",
                id,
                args.to_string(),
            ));
            history.push(Message::tool_result(
                format!("r{i}"),
                "compress",
                id,
                receipt,
            ));
            turn = breaker_turn("s");
            turn.messages = history.clone();
            turn.operation_id = format!("after-{i}");
            let bytes = store.pi_turn(turn).await.unwrap().unwrap();
            let reply: Value = serde_json::from_slice(&bytes).unwrap();
            let view = reply["view"].as_array().unwrap();
            assert!(view.last().unwrap()["text"].is_null());
            assert!(view[view.len() - 2]["text"].is_null());
        }
        drop(store);
        let store = Store::with_dir(dir.clone()).await;
        // A tool may run immediately after restart, before the next projection.
        let guard = store.lock_session("s").await.unwrap();
        let entry = guard.as_ref().unwrap();
        let old = entry
            .last_messages
            .iter()
            .find(|m| m.id.as_str() == "c1")
            .unwrap();
        assert_eq!(Some(old), history.iter().find(|m| m.id == old.id));
        let cold_bytes = entry.session.visible_bytes(old);
        let original_args = old.content.tool_arguments().unwrap().to_owned();
        drop(guard);
        let mut delta = breaker_turn("s");
        delta.operation_id = "cold".into();
        delta.cursor = Some(Cursor {
            turn: 3,
            parent: "r2".into(),
            preflight: None,
        });
        delta.messages.clear();
        let bytes = store.pi_turn(delta).await.unwrap().unwrap();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        let view = reply["view"].as_array().unwrap();
        assert!(
            !view
                .iter()
                .any(|p| p["id"] == "failed" || p["id"] == "error")
        );
        let patch = |id| &view.iter().find(|p| p["id"] == id).unwrap()["text"];
        let args = patch("c1").as_str().expect("short call patch");
        assert_eq!(cold_bytes, args.len());
        assert!(args.len() < 250 && args.contains("b1") && args.contains("decompress"));
        assert!(patch("r1").as_str().unwrap().starts_with("[Compressed "));
        assert!(patch("c2").is_null() && patch("r2").is_null());
        // A replay under another call id makes the original claim ambiguous.
        let mut replay = breaker_turn("s");
        replay.operation_id = "duplicate".into();
        replay.messages = history;
        replay.messages.extend([
            Message::tool_call("copy", "compress", "copy", original_args),
            Message::tool_result("copied", "compress", "copy", "[Compressed one range]"),
        ]);
        let bytes = store.pi_turn(replay).await.unwrap().unwrap();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        let view = reply["view"].as_array().unwrap();
        assert!(view.iter().any(|p| p["id"] == "c1" && p["text"].is_null()));
        let (text, _, _) = store
            .tool("s", 200_000, "decompress", &json!({"blockId":"b1"}))
            .await;
        assert!(text.contains("b1"), "{text}");
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn absorbed_compress_exchanges_do_not_create_pi_pressure() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir_and_policy(dir.clone(), PrunePolicy::production()).await;
        let turn = |op: &str, cursor, messages| Turn {
            conversation_id: "s".into(),
            operation_id: op.into(),
            context_limit: 100_000,
            model: "local".into(),
            cursor,
            messages,
        };
        let mut messages = vec![
            Message::text("user", Role::User, "Inspect the chart"),
            Message::text("a", Role::Assistant, "First section. ".repeat(400)),
            Message::text("tail", Role::User, "x".repeat(24_000)),
            Message::text("answer", Role::Assistant, "Fine"),
            Message::text("end", Role::User, "Continue"),
        ];
        store
            .pi_turn(turn("first", None, messages.clone()))
            .await
            .unwrap();
        for (id, span, summary) in [
            (
                "old",
                "m00002–m00002",
                "The chart showed the baseline measurements before the second round of changes.",
            ),
            (
                "new",
                "b1–b1",
                "The chart showed baseline measurements before round two.",
            ),
        ] {
            let args = json!({"content": format!("{span} chart\n{summary}")});
            let (receipt, outcome, _) = store
                .dispatch("s", 100_000, "compress", &args, Some(id), None)
                .await;
            assert_eq!(outcome, Some("applied"), "{receipt}");
            if id == "old" {
                store
                    .pi_turn(turn("second", None, messages.clone()))
                    .await
                    .unwrap();
            }
        }
        let delta = vec![
            Message::tool_call("hidden-call", "compress", "old", "c".repeat(240_000)),
            Message::tool_result("hidden-receipt", "compress", "old", "r".repeat(160_000)),
            Message::tool_call("read", "read", "file", "{}"),
            Message::tool_result("file", "read", "file", "f".repeat(40_000)),
            Message::text("recent", Role::User, "y".repeat(24_000)),
            Message::text("reply", Role::Assistant, "Ok"),
            Message::text("last", Role::User, "Continue editing"),
        ];
        messages.extend_from_slice(&delta);
        let cursor = Cursor {
            turn: 2,
            parent: "end".into(),
            preflight: None,
        };
        for request in [
            turn("delta", Some(cursor), delta),
            turn("full", None, messages),
        ] {
            let bytes = store.pi_turn(request).await.unwrap().unwrap();
            let reply: Value = serde_json::from_slice(&bytes).unwrap();
            let view = reply["view"].as_array().unwrap();
            assert!(
                view.iter()
                    .all(|m| !m["id"].as_str().unwrap().starts_with("hidden-"))
            );
            let guard = store.lock_session("s").await.unwrap();
            let entry = guard.as_ref().unwrap();
            assert!(entry.raw_input_estimate.unwrap() > 100_000);
            assert!(!entry.ranges.is_empty());
            assert!(
                reply["nudge"].is_null(),
                "false pressure at {} tokens",
                entry.tokens
            );
            assert!((22_000..23_000).contains(&entry.tokens), "{}", entry.tokens);
            assert_eq!(entry.metrics.prune_runs, 0);
            assert!(
                view.iter()
                    .any(|m| m["id"] == "file" && m["text"].is_null())
            );
        }
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn pi_holds_estimated_pressure_twice_and_credits_folds_against_usage() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut store = Store::with_dir(dir.clone()).await;
        let turn = |id: &str| Turn {
            conversation_id: "s".into(),
            operation_id: id.into(),
            context_limit: 40_000,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("user", Role::User, "Measure"),
                Message::text("a", Role::Assistant, "a".repeat(48_000)),
                Message::text("b", Role::Assistant, "b".repeat(56_000)),
                Message::text("tail", Role::User, "c".repeat(24_000)),
                Message::text("reply", Role::Assistant, "Ok"),
                Message::text("last", Role::User, "Continue"),
            ],
        };
        for (id, expected) in [
            ("1", false),
            ("2", false),
            ("3", true),
            ("measured", true),
            ("reset", false),
            ("folded", false),
            ("burst", false),
            ("no-credit", false),
        ] {
            if id == "measured" || id == "folded" {
                let usage = Usage {
                    input: 34_000,
                    cached: 0,
                    output: 10,
                    context: 34_000,
                };
                store
                    .record_usage("s", Some("local"), usage, None)
                    .await
                    .unwrap();
            }
            if matches!(id, "folded" | "burst") {
                let r = if id == "folded" { "m00002" } else { "m00003" };
                let fold = json!({"content": format!("{r}–{r} chart\nThe chart showed the baseline measurements before the second round of changes.")});
                let (receipt, outcome, _) = store.tool("s", 40_000, "compress", &fold).await;
                assert_eq!(outcome, Some("applied"), "{receipt}");
            }
            if matches!(id, "3" | "folded" | "burst") {
                drop(store);
                store = Store::with_dir(dir.clone()).await;
            }
            let bytes = store.pi_turn(turn(id)).await.unwrap().unwrap();
            let reply: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(reply["nudge"].is_string(), expected, "{id}");
            let guard = store.lock_session("s").await.unwrap();
            let entry = guard.as_ref().unwrap();
            let nudge = &entry.session.state().nudge;
            match id {
                "folded" => assert_eq!(nudge.baseline_tokens, 22_000),
                // No new report: only the second fold's credit is still outstanding.
                "burst" => assert_eq!(nudge.baseline_tokens, 8_000),
                "no-credit" => {
                    assert_eq!(nudge.estimate_hold_streak, 1);
                    assert_eq!(entry.context_tokens_total, 68_000);
                }
                _ => {}
            }
        }
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn fold_preflight_prices_only_the_view_it_will_replace() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let open = || Store::with_dir_and_policy(dir.clone(), PrunePolicy::default());
        let store = open().await;
        let mut turn = breaker_turn("s");
        turn.context_limit = 40_000;
        turn.messages[0] = Message::text("opening", Role::User, "a".repeat(24_000));
        turn.messages[1] = Message::tool_call("call", "read", "file", "{}");
        turn.messages[2] = Message::tool_result("result", "read", "file", "x".repeat(160_000));
        let mut next = breaker_turn("s");
        next.operation_id = "resend".into();
        next.messages = turn.messages.clone();
        let reply = store.pi_turn(turn).await.unwrap().unwrap();
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        let preview = reply["view"][2]["text"].as_str().unwrap();
        assert!(preview.contains("[truncated for context space]"));
        drop(store);

        let store = open().await;
        let summary = "The local measurements confirm the chart is consistent with the source data.";
        let big_topic = "t".repeat(6_000);
        for (start, end, topic, body) in [
            (2, 3, "chart", "x".repeat(8_000)),
            (1, 3, "chart", "x".repeat(8_000)),
            (4, 4, big_topic.as_str(), summary.to_owned()),
            // The body saves one token, but the header and Pi's [b1] cost more than the old tag.
            (4, 4, "measure", "x".repeat(4_996)),
        ] {
            let args = json!({"ranges":[{
                "start":format!("m{start:05}"), "end":format!("m{end:05}"),
                "topic":topic, "summary":body
            }]});
            let (text, outcome, count) = store.tool("s", 40_000, "compress", &args).await;
            assert_eq!((outcome, count), (Some("refused"), Some(0)), "{start}: {text}");
            assert!(text.contains("no net shrink"), "{text}");
        }
        assert_eq!(store.pi_footer("s").await.unwrap().tokens, 0);
        let args = json!({"content":format!("m00004–m00004 notes\n{summary}")});
        let (text, outcome, _) = store.tool("s", 40_000, "compress", &args).await;
        assert_eq!(outcome, Some("applied"), "{text}");
        assert!(text.contains("b1"), "{text}");
        drop(store);

        // A successful fold elsewhere must not put the 160k original back in a larger window.
        let store = open().await;
        let bytes = store.pi_turn(next).await.unwrap().unwrap();
        let after: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(after["view"][2]["text"].as_str(), Some(preview));
        let args = json!({"content":format!("m00002–m00003 chart\n{summary}")});
        let (text, outcome, _) = store.tool("s", 200_000, "compress", &args).await;
        assert_eq!(outcome, Some("applied"), "{text}");
        assert_eq!(
            store.pi_footer("s").await.unwrap().tokens,
            1250 + 1 + u64::from(crate::prune::estimate_tokens(preview))
        );
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn pi_replays_emergency_previews_before_measuring_a_resend() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = Store::with_dir_and_policy(dir.clone(), PrunePolicy::default())
            .await
            .with_compress_settings(&json!({"maxEstimateHoldRounds": 0}));
        let turn = |id: &str| Turn {
            conversation_id: "s".into(),
            operation_id: id.into(),
            context_limit: 40_000,
            model: "local".into(),
            cursor: None,
            messages: vec![
                Message::text("user", Role::User, "Check measurements"),
                Message::tool_call("call", "read", "file", "{}"),
                Message::tool_result("result", "read", "file", "a".repeat(160_000)),
                Message::text("tail", Role::User, "b".repeat(24_000)),
                Message::text("reply", Role::Assistant, "Ok"),
                Message::text("last", Role::User, "Continue"),
            ],
        };
        // A fresh small bill governs nudges, but cannot make a new oversized file fit.
        let mut tiny = turn("tiny");
        tiny.conversation_id = "spike".into();
        tiny.messages.truncate(1);
        store.pi_turn(tiny).await.unwrap().unwrap();
        let usage = Usage {
            input: 1000,
            cached: 0,
            output: 20,
            context: 1000,
        };
        store
            .record_usage("spike", Some("local"), usage, None)
            .await
            .unwrap();
        let mut large = turn("large");
        large.conversation_id = "spike".into();
        let bytes = store.pi_turn(large).await.unwrap().unwrap();
        let reply: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(reply["nudge"].is_null());
        assert!(
            reply["view"][2]["text"]
                .as_str()
                .is_some_and(|t| t.contains("[truncated for context space]"))
        );

        let plan = store
            .pi_preflight("spike", reply["version"].as_u64().unwrap())
            .await
            .unwrap();
        assert!(!plan["text"].as_str().unwrap().contains(&"a".repeat(10_000)));

        let mut preview = None;
        for op in ["first", "second", "third"] {
            let bytes = store.pi_turn(turn(op)).await.unwrap().unwrap();
            let reply: Value = serde_json::from_slice(&bytes).unwrap();
            let text = reply["view"][2]["text"].as_str().unwrap();
            let guard = store.lock_session("s").await.unwrap();
            let entry = guard.as_ref().unwrap();
            if let Some(previous) = &preview {
                assert_eq!(previous, text);
                assert!((7_000..7_100).contains(&entry.tokens), "{}", entry.tokens);
                assert!(reply["nudge"].is_null());
                let stamps = &entry.session.state().nudge;
                assert_eq!(stamps.last_shown_tokens, entry.tokens);
                assert_eq!(stamps.shown_by_tier[&1], entry.tokens);
            } else {
                assert!(text.contains("[truncated for context space]"));
                assert!(entry.nudge_pending && reply["nudge"].is_string());
                preview = Some(text.to_owned());
            }
        }
        let fold = json!({"content": "m00002–m00003 measurements\nThe measurements were collected using the local read tool and checked against the original chart."});
        let (receipt, outcome, _) = store.tool("s", 40_000, "compress", &fold).await;
        assert_eq!(outcome, Some("applied"), "{receipt}");
        let guard = store.lock_session("s").await.unwrap();
        let nudge = &guard.as_ref().unwrap().session.state().nudge;
        assert!(nudge.truncate_latch.is_empty());
        drop(guard);
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }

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
                preflight: None,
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
                preflight: None,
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
