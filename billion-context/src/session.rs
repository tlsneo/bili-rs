//! `Session` — the exclusive, serializable unit of conversation state.
//!
//! Everything here is synchronous and pure. The model call, the clock, the
//! tokenizer and the content store all live outside; a session only ever needs
//! what the host hands it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::config::{
    CharsPerToken4, Config, ConfigError, DefaultPolicy, Policy, TokenEstimator,
};
use crate::error::{RangeError, RangeErrorKind};
use crate::ids::{BlockId, Boundary, MessageId, MsgRef, Timestamp};
use crate::message::{Content, Message, Role};
use crate::pipeline::{
    self, Effects, Node, NodeIo, PipelineContext, Range, RenderStrategy, ViewMode,
};
use crate::state::{Block, Generation, NudgeState, State, Tier};

mod refold;

// ---------------------------------------------------------------------------
// Turn
// ---------------------------------------------------------------------------

pub struct TurnInput<'a> {
    /// The conversation as the host currently holds it. Borrowed, not consumed:
    /// a host that keeps its own `Vec<Message>` pays no clone on the way in.
    pub messages: &'a [Message],
    /// The occupancy the host learned from the previous response's usage block.
    /// The kernel never re-counts the whole conversation to find this.
    pub token_count: u32,
    pub render: RenderStrategy,
    pub now: Timestamp,
}

/// A stable-id turn paused after filtering. The host may replace tool bodies
/// with stored previews before measuring the payload and finishing the turn.
#[must_use]
pub struct ProjectedTurn {
    pub messages: Vec<Message>,
    effects: Effects,
    next: usize,
    render: RenderStrategy,
    now: Timestamp,
}

impl ProjectedTurn {
    fn new(messages: Vec<Message>, render: RenderStrategy, now: Timestamp) -> Self {
        Self {
            messages,
            effects: Effects::default(),
            next: 0,
            render,
            now,
        }
    }
}

#[derive(Debug)]
pub struct Turn {
    /// The projection to send. Length differs from the input: folded messages
    /// are gone, and ref tags have been added.
    pub messages: Vec<Message>,
    pub ranges: Vec<Range>,
    pub nudge: Option<pipeline::Nudge>,
    pub terminal: Option<pipeline::TerminalEscape>,
    pub truncation_skipped: Option<String>,
    pub warnings: Vec<String>,
}

// ---------------------------------------------------------------------------
// Compression
// ---------------------------------------------------------------------------

/// One range the model asked to fold. `start`/`end` may name a message ref or a
/// whole block, which is how tier-3 folding absorbs tier-2 summaries.
#[derive(Clone, Debug)]
pub struct RequestedRange {
    pub start: Boundary,
    pub end: Boundary,
    pub topic: Option<String>,
    pub summary: String,
}

/// One fold request. Note what is *absent*: the tier.
///
/// The tier a fold produces is a property of what it folds, not a choice the
/// caller makes — folding plain messages yields a tier-1 block, and folding
/// blocks promotes the lowest visible tier in the range (capped at 3). Asking
/// the caller for it invited exactly one class of bug: a host that guessed,
/// and wrote blocks into the wrong tier.
#[derive(Clone, Debug)]
pub struct CompressRequest {
    pub ranges: Vec<RequestedRange>,
    pub now: Timestamp,
    /// The `tool_call_id` of the call that asked for this fold.
    ///
    /// Optional because a host may fold on its own initiative, but supplying it is
    /// what lets the view tell a live compress exchange (its block is active) from
    /// residue (the block was absorbed or expanded). Without it the kernel can only
    /// count exchanges, and counting is what made the old rotation sweep a failure
    /// off the transcript on every quiet turn.
    pub call_id: Option<String>,
}

#[derive(Debug, Default)]
pub struct Applied {
    pub blocks: Vec<BlockId>,
    /// Replaced summary tokens, not the cost of the originals already counted once.
    pub refolded: HashMap<BlockId, u32>,
    pub errors: Vec<RangeError>,
    pub warnings: Vec<String>,
    pub tokens_compressed: u32,
    /// At least one range landed alongside a reference error. No-op warnings don't count.
    pub partial: bool,
}

impl Applied {
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }

    pub fn source_tokens(&self, block: &Block) -> u32 {
        self.refolded
            .get(&block.id)
            .copied()
            .unwrap_or(block.compressed_tokens)
    }
}

/// What `retrieve` can hand back. Note it returns a **summary**, not the raw
/// messages: the kernel never stores message bodies once they are folded, so
/// expanding to originals is the host's job (it still has them).
#[derive(Clone, Debug)]
pub struct Retrieval {
    pub block: BlockId,
    pub tier: Tier,
    pub topic: Option<String>,
    pub summary: String,
    pub span: Option<(MsgRef, MsgRef)>,
}

#[derive(Debug)]
pub struct DecompressOutcome {
    pub blocks: Vec<BlockId>,
    /// How many messages will reappear in the projection on the next turn.
    pub restored_messages: usize,
}

#[derive(Clone, Debug)]
pub struct Hit {
    pub block: BlockId,
    pub tier: Tier,
    pub topic: Option<String>,
    pub snippet: String,
    /// Weighted relevance in `0.0..=1.0`. Fractional on purpose: the scoring
    /// gives a topic hit more weight than a summary hit, so an integer count
    /// would collapse two very different matches into the same rank.
    pub score: f64,
}

#[derive(Clone, Debug)]
pub struct Status {
    pub blocks: usize,
    pub active_blocks: usize,
    pub refs_allocated: usize,
    pub refs_cursor: u32,
    pub tokens_compressed: u64,
    pub compression_count: u64,
    pub tiers: [usize; 3],
    pub nudge: NudgeState,
    /// The window the session was configured for. Reported rather than assumed
    /// so a host can compute usage without holding a second copy of the config.
    pub model_context_limit: u32,
}

// ---------------------------------------------------------------------------
// Session
// ---------------------------------------------------------------------------

pub struct Session {
    config: Config,
    policy: Arc<dyn Policy>,
    estimator: Arc<dyn TokenEstimator>,
    pipeline: Vec<Box<dyn Node>>,
    state: State,
    /// `id -> content fingerprint` for the view the host last saw. Folding is
    /// the only moment where "which content is now inside a block" is
    /// unambiguous, so this is what lets a resent original be recognised next
    /// turn instead of being re-admitted as fresh context.
    last_view: HashMap<MessageId, u64>,
    /// The view's message order and the shape each message has, captured at the
    /// end of every turn.
    ///
    /// Boundary widening needs it: a range that starts on a `tool_result` has to
    /// reach back to the call that produced it, and a range that ends on a
    /// `tool_call` has to reach forward to its result. Ref numbers alone cannot
    /// answer that — they say nothing about which message answers which, and after
    /// a prune a ref index is not a message index either.
    fold_input: FoldInput,
    /// Who rewrites the transcript when a block covers a span. See [`ViewMode`].
    view: ViewMode,
    /// Whether to re-identify a resent original by content. See
    /// [`PipelineContext::reconcile`].
    reconcile: bool,
}

// Later ranges see earlier folds. Keep the originals for in-place rewrites until commit.
struct FoldBatch {
    first_new: usize,
    next_block: u32,
    next_run: u32,
    owners: Option<HashMap<String, BlockId>>,
    retired: Vec<usize>,
    refolds: Vec<(usize, Block)>,
    applied: Applied,
}

impl FoldBatch {
    fn rejection(&self, session: &Session) -> Option<(RangeErrorKind, String)> {
        let state = &session.state;
        let estimator = &session.estimator;
        let created = &state.blocks[self.first_new..];
        if self.applied.blocks.is_empty() {
            return None;
        }
        let lost = self.lost_coverage(state);
        if lost > 0 {
            return Some((
                RangeErrorKind::CoverageRegression,
                format!(
                    "Nothing was folded: this batch would leave {lost} previously folded message(s) uncovered"
                ),
            ));
        }
        // #2748: count final summaries, including host additions. A summary created and
        // absorbed in this batch cancels against its cost in the consuming block.
        let mut saved: i64 = created
            .iter()
            .map(|b| i64::from(b.compressed_tokens) - i64::from(estimator.count(&b.summary)))
            .sum();
        for (i, old) in &self.refolds {
            saved += i64::from(self.applied.refolded[&old.id])
                - i64::from(estimator.count(&state.blocks[*i].summary));
        }
        if saved > 0 && session.view == ViewMode::Send {
            // The model sees a carrier, including its topic, not just the summary body.
            let overhead = |b: &Block| {
                let text = pipeline::nodes::summary_text(b, session.policy.summary_prefix(b.id));
                i64::from(estimator.count(&text)) - i64::from(estimator.count(&b.summary))
            };
            saved += self
                .retired
                .iter()
                .map(|&i| overhead(&state.blocks[i]))
                .sum::<i64>();
            saved -= created.iter().filter(|b| b.active).map(overhead).sum::<i64>();
            for (i, old) in &self.refolds {
                saved += overhead(old) - overhead(&state.blocks[*i]);
            }
            if saved <= 0 && session.fold_input.render != RenderStrategy::None {
                saved += session.removed_text_tags(created);
            }
        }
        if saved > 0 {
            return None;
        }
        let change = if saved == 0 {
            "leave the context size unchanged".to_owned()
        } else {
            format!("grow the context by {} estimated token(s)", -saved)
        };
        Some((
            RangeErrorKind::NoNetShrink,
            format!(
                "Compression refused: no net shrink — this batch would {change}. Nothing was folded"
            ),
        ))
    }

    // #3322: only previously active blocks retired by this batch can lose coverage.
    fn lost_coverage(&self, state: &State) -> usize {
        if self.retired.is_empty() {
            return 0;
        }
        let previous = || {
            self.retired
                .iter()
                .flat_map(|&i| &state.blocks[i].effective)
        };
        // Normal merges append inherited IDs in retirement order. No archive scan or set needed.
        let inherited = state.blocks[self.first_new..]
            .iter()
            .filter(|b| b.active)
            .flat_map(|b| b.effective.iter().skip(b.direct.len()));
        if previous().eq(inherited) {
            return 0;
        }
        // Reordering, duplicates, or an unchanged sibling can still preserve every ID.
        let mut missing: HashSet<_> = previous().collect();
        for block in state.active_blocks() {
            for id in &block.effective {
                missing.remove(id);
            }
            if missing.is_empty() {
                break;
            }
        }
        missing.len()
    }
}

struct FoldPlan {
    tier: Tier,
    direct: Vec<MessageId>,
    // Indices in state.blocks, in creation order; no repeated block lookups on large merges.
    absorb: Vec<usize>,
    keep: Vec<usize>,
    extended: usize,
    span: (Boundary, Boundary),
}

/// What a message is, for the purpose of keeping pairs whole.
///
/// A range is named by the model, and a model counts messages, not pairs. So a
/// range can legitimately start on the result of a call and end on a call whose
/// result is one message further on — both are requests the provider rejects.
#[derive(Clone, Debug)]
pub(crate) enum Shape {
    Summary(BlockId),
    /// Assistant tool call, carrying the id its result will answer.
    Call(Arc<str>),
    /// Tool result, carrying the id it answers.
    Result(Arc<str>),
    /// A thinking block; travels with the response that follows it.
    Reasoning,
    /// Assistant prose — the companion a reasoning run needs.
    Act,
    Other,
}

impl Shape {
    pub(crate) fn of(message: &Message) -> Self {
        if let Some(id) = message.summary_of_block {
            return Self::Summary(id);
        }
        match &message.content {
            Content::ToolCall { call_id, .. } => Self::Call(call_id.clone()),
            Content::ToolResult { call_id, .. } => Self::Result(call_id.clone()),
            Content::Reasoning(_) => Self::Reasoning,
            Content::Text(_) if message.role == Role::Assistant => Self::Act,
            _ => Self::Other,
        }
    }
}

impl Session {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            policy: Arc::new(DefaultPolicy),
            estimator: Arc::new(CharsPerToken4),
            pipeline: pipeline::default_pipeline(),
            state: State::new(),
            last_view: HashMap::new(),
            fold_input: FoldInput::default(),
            view: ViewMode::default(),
            reconcile: true,
        }
    }

    /// Fails only on a config that would make the engine incoherent (a tier
    /// trigger above the context limit, a nudge band outside 0..=1, ...).
    pub fn try_new(config: Config) -> Result<Self, Vec<ConfigError>> {
        config.validate()?;
        Ok(Self::new(config))
    }

    pub fn with_policy(mut self, policy: impl Policy) -> Self {
        self.policy = Arc::new(policy);
        self
    }

    pub fn with_estimator(mut self, estimator: impl TokenEstimator) -> Self {
        self.estimator = Arc::new(estimator);
        self
    }

    /// Replace the pass list. The default order is the upstream contract; a
    /// custom pipeline is for embedding, not for tuning.
    pub fn with_pipeline(mut self, nodes: Vec<Box<dyn Node>>) -> Self {
        self.pipeline = nodes;
        self
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Use the host's model-specific size gate for batching and nudge estimates.
    pub fn set_min_compress_range(&mut self, min_chars: usize) {
        self.config.compress.min_compress_range = min_chars;
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    pub fn state_mut(&mut self) -> &mut State {
        self.state.owners = None;
        &mut self.state
    }

    /// Cheap: `State` is a handful of maps and a vector of small blocks.
    pub fn fork(&self) -> Self {
        Self {
            config: self.config.clone(),
            policy: Arc::clone(&self.policy),
            estimator: Arc::clone(&self.estimator),
            pipeline: pipeline::default_pipeline(),
            state: self.state.clone(),
            last_view: self.last_view.clone(),
            fold_input: self.fold_input.clone(),
            view: self.view,
            reconcile: self.reconcile,
        }
    }

    /// Choose whether the kernel or the host rewrites the transcript when a
    /// fold lands. Defaults to [`ViewMode::Send`].
    pub fn with_view_mode(mut self, view: ViewMode) -> Self {
        self.view = view;
        self
    }

    pub fn view_mode(&self) -> ViewMode {
        self.view
    }

    /// Turn off content-based reconciliation. Correct for a host that never
    /// resends a folded original — it then cannot have one to reconcile, and
    /// re-identifying by content would only risk conflating two identical live
    /// messages.
    pub fn with_reconcile(mut self, reconcile: bool) -> Self {
        self.reconcile = reconcile;
        self
    }

    // -- the turn ----------------------------------------------------------

    pub fn process_turn(&mut self, input: TurnInput<'_>) -> Turn {
        self.sync_content_index(input.messages);
        self.project(input, self.reconcile && self.view == ViewMode::Send)
    }

    /// For a verified append only: supply all visible messages and one original
    /// anchor per active block. Fresh ids must not be reconciled by content.
    pub fn process_active_turn(&mut self, input: TurnInput<'_>) -> Turn {
        self.project(input, false)
    }

    fn project(&mut self, input: TurnInput<'_>, reconcile: bool) -> Turn {
        let turn = ProjectedTurn::new(input.messages.to_vec(), input.render, input.now);
        self.state.nudge.estimate_hold_streak = 0;
        self.finish(turn, input.token_count, reconcile)
    }

    /// Pause before recommendation so the host budgets only the visible view.
    pub fn project_active_view(
        &mut self,
        messages: Vec<Message>,
        render: RenderStrategy,
        now: Timestamp,
    ) -> ProjectedTurn {
        let mut turn = ProjectedTurn::new(messages, render, now);
        self.run_passes(&mut turn, Some(&pipeline::nodes::Recommend), 0, false);
        if self.config.model_context_limit != 0 {
            pipeline::nodes::replay_truncations(&mut turn.messages, &mut self.state);
        }
        turn
    }

    /// Finish on the same session. A missing provider sample is an estimate,
    /// not a zero-token prompt. A credited usage sample can legitimately be zero.
    pub fn finish_projected_turn(
        &mut self,
        mut turn: ProjectedTurn,
        estimate: u32,
        usage: Option<u32>,
    ) -> Turn {
        let streak = &mut self.state.nudge.estimate_hold_streak;
        *streak = if usage.is_none() {
            streak.saturating_add(1)
        } else {
            0
        };
        let tokens = usage.unwrap_or(estimate);
        // Like TS preflight, check this outgoing view against the hard window
        // independently of the previous bill used for the nudge.
        if estimate >= self.config.model_context_limit && estimate > tokens {
            self.run_passes(
                &mut turn,
                Some(&pipeline::nodes::EmergencyTruncate),
                tokens,
                false,
            );
            return self.finish(turn, estimate, false);
        }
        self.finish(turn, tokens, false)
    }

    fn run_passes(
        &mut self,
        turn: &mut ProjectedTurn,
        stop_before: Option<&dyn Node>,
        token_count: u32,
        reconcile: bool,
    ) {
        let remaining = &self.pipeline[turn.next..];
        let count = stop_before
            .and_then(|stop| remaining.iter().position(|node| node.name() == stop.name()))
            .unwrap_or(remaining.len());
        let ctx = PipelineContext {
            config: &self.config,
            policy: self.policy.as_ref(),
            estimator: self.estimator.as_ref(),
            token_count,
            render: turn.render,
            view: self.view,
            reconcile,
            now: turn.now,
        };
        let mut io = NodeIo {
            messages: &mut turn.messages,
            state: &mut self.state,
            effects: &mut turn.effects,
        };
        pipeline::run(&remaining[..count], &mut io, &ctx);
        turn.next += count;
    }

    fn finish(&mut self, mut turn: ProjectedTurn, tokens: u32, reconcile: bool) -> Turn {
        self.run_passes(&mut turn, None, tokens, reconcile);
        let ProjectedTurn {
            messages, effects, ..
        } = turn;
        self.index_view(&messages, turn.render);
        // The protected zone is a property of the view the model is about to see,
        // not of the recommendation pass: `apply_compression` arrives on a later
        // call with ranges of its own choosing, and has to know which messages it
        // may not touch even when the model named them.
        let protected = crate::recommend::protected_refs(
            &messages,
            &self.state,
            &self.config,
            self.policy.as_ref(),
        );
        self.state.protected_refs = protected;

        Turn {
            messages,
            ranges: effects.ranges,
            nudge: effects.nudge,
            terminal: effects.terminal,
            truncation_skipped: effects.truncation_skipped,
            warnings: effects.warnings,
        }
    }

    /// Hard pins also apply to host-side tool result pruning before the turn runs.
    pub fn hard_protected_ids(&self, messages: &[Message]) -> HashSet<MessageId> {
        crate::protected::hard_ids(messages, &self.config, self.policy.as_ref())
    }

    /// Rebuild the fold-time tool pairing and identity indexes without advancing a turn.
    pub fn restore_view(&mut self, messages: &[Message]) {
        self.state.hard_protected = self.hard_protected_ids(messages);
        self.index_view(messages, RenderStrategy::TextOnly);
    }

    fn index_view(&mut self, messages: &[Message], render: RenderStrategy) {
        if self.reconcile {
            self.last_view = messages
                .iter()
                .map(|m| (m.id.clone(), m.fingerprint()))
                .collect();
        } else {
            self.last_view.clear();
        }
        let mut input = FoldInput::new(messages, self.estimator.as_ref(), self.view);
        input.render = render;
        for latch in &self.state.nudge.truncate_latch {
            if let Some(id) = self.state.refs.raw_of(latch.r) {
                input
                    .previews
                    .insert(id.clone(), self.estimator.count(&latch.text));
            }
        }
        self.fold_input = input;
    }

    // Only needed if the carrier header alone would erase the batch's savings.
    fn removed_text_tags(&self, created: &[Block]) -> i64 {
        let removed: HashSet<_> = created.iter().flat_map(|b| &b.direct).collect();
        self.fold_input
            .shapes
            .iter()
            .filter_map(|(id, shape)| {
                if !matches!(shape, Shape::Act | Shape::Other)
                    || Some(id) == self.fold_input.pinned.as_ref()
                    || !removed.contains(id)
                {
                    return None;
                }
                let r = self.state.refs.ref_of(id)?;
                let tag = pipeline::nodes::ref_tag(r, *self.state.token_snapshot.get(&r)?, "text");
                Some(i64::from(self.estimator.count(&tag)))
            })
            .sum()
    }

    /// Apply host size gates to the same receipt the model saw, not its archived draft.
    pub fn visible_bytes(&self, message: &Message) -> usize {
        self.fold_input
            .pointers
            .get(&message.id)
            .map_or_else(|| message.content.payload().len(), |&(bytes, _)| bytes)
    }

    /// Select an emergency fold from the last projected view, never the raw archive.
    pub fn preflight_range(
        &mut self,
        mut messages: Vec<Message>,
    ) -> Option<(RequestedRange, Vec<Message>)> {
        // Cold Pi anchors use original IDs. Match the exact order and IDs of this projection.
        self.restore_view(&messages);
        // The opening user turn is pinned by Prune. Never summarize away the live request.
        let mut users = messages
            .iter_mut()
            .filter(|m| crate::recommend::user_anchor(m, &self.state, self.policy.as_ref()));
        if let Some(first) = users.next() {
            first.unrecoverable_payload = true;
        }
        if let Some(last) = users.next_back() {
            last.unrecoverable_payload = true;
        }
        let mut config = self.config.clone();
        for relax in [false, true] {
            if relax {
                config.preserve_recent_messages = 0;
                config.preserve_recent_tokens = 0;
            }
            let mut effects = Effects::default();
            pipeline::nodes::Recommend.run(
                &mut NodeIo {
                    messages: &mut messages,
                    state: &mut self.state,
                    effects: &mut effects,
                },
                &PipelineContext {
                    config: &config,
                    policy: self.policy.as_ref(),
                    estimator: self.estimator.as_ref(),
                    token_count: 0,
                    render: RenderStrategy::None,
                    view: self.view,
                    reconcile: false,
                    now: 0,
                },
            );
            // Prefer the largest ordinary range. Only then relax the soft tail, oldest first.
            if !relax {
                effects.ranges.sort_by_key(|r| std::cmp::Reverse(r.tokens));
            }
            let protected = crate::recommend::protected_refs(
                &messages,
                &self.state,
                &config,
                self.policy.as_ref(),
            );
            let view = FoldView::new(&self.state, &self.fold_input, &protected);
            for r in effects.ranges {
                let range = RequestedRange {
                    start: Boundary::Message(r.start),
                    end: Boundary::Message(r.end),
                    topic: None,
                    summary: String::new(),
                };
                let Ok(plan) = view.fold_plan(&range) else {
                    continue;
                };
                let mut ids: HashSet<_> = plan.direct.iter().collect();
                if plan.absorb.iter().any(|&i| self.state.blocks[i].active) {
                    continue;
                }
                for &i in &plan.absorb {
                    ids.extend(&self.state.blocks[i].effective);
                }
                let source: Vec<_> = messages
                    .iter()
                    .filter(|m| ids.contains(&m.id))
                    .cloned()
                    .collect();
                if source.len() == ids.len()
                    && !source.iter().any(Message::has_unrecoverable_payload)
                {
                    // The private preflight fork must apply the same soft-tail rules as its preview.
                    self.state.protected_refs = protected;
                    return Some((range, source));
                }
            }
        }
        if !config.tiers.enabled || self.state.active_blocks().nth(1).is_none() {
            return None;
        }
        let view = FoldView::new(&self.state, &self.fold_input, &self.state.protected_refs);
        view.preflight_distillation(&messages)
    }

    /// Keep the fingerprint index in step with what the host currently holds.
    ///
    /// Entries are kept while the message is either still live or covered by an
    /// active block; anything else is dead weight. That bound matters because a
    /// long-lived session would otherwise remember every message it ever saw.
    fn sync_content_index(&mut self, messages: &[Message]) {
        // Base ids, for the same reason coverage uses them: a `base#c0` index
        // entry is still a live original when the host emits `base#c1`.
        let live: std::collections::HashSet<String> =
            messages.iter().map(|m| m.id.base().to_owned()).collect();
        let covered: std::collections::HashSet<String> = self
            .state
            .covered_ids()
            .into_iter()
            .map(|id| id.base().to_owned())
            .collect();
        // Live messages are never indexed: two of them may legitimately share
        // content, and remapping one onto the other would delete a real message.
        // The `prune` node records fingerprints at the moment it drops a folded
        // message, which is the only time the mapping is unambiguous.
        self.state
            .content_index
            .retain(|_, id| live.contains(id.base()) || covered.contains(id.base()));
    }

    // -- folding -----------------------------------------------------------

    /// Stale refs fail individually. Length or application failures reject the batch.
    pub fn apply_compression(&mut self, req: CompressRequest) -> Applied {
        let errors = self.summary_length_errors(&req.ranges);
        if !errors.is_empty() {
            return Applied {
                errors,
                ..Applied::default()
            };
        }
        let batch = self.stage_compression(req);
        self.commit_compression(batch)
    }

    /// Apply the model's compress request with a one-call summary ceiling.
    ///
    /// `summaryMaxChars` is a host-level escape hatch for a summary the configured
    /// ceiling is too small for. Raising the ceiling only for this call keeps the
    /// default (and every later call) strict, so one accepted over-long summary
    /// cannot silently widen the budget of the whole session.
    pub fn apply_compression_with_summary_limit(
        &mut self,
        req: CompressRequest,
        max_summary_length: usize,
    ) -> Applied {
        let previous = self.config.compress.max_summary_length;
        self.config.compress.max_summary_length = max_summary_length;
        let applied = self.apply_compression(req);
        self.config.compress.max_summary_length = previous;
        applied
    }

    /// A retry with two folded endpoints has no live anchors. Do not charge its
    /// old payload against the batch size gate or create an empty replacement.
    pub fn already_folded(&self, range: &RequestedRange) -> bool {
        [range.start, range.end].into_iter().all(|boundary| {
            let Boundary::Message(r) = boundary else {
                return false;
            };
            self.state
                .refs
                .raw_of(r)
                .is_some_and(|id| self.state.is_covered(id))
        })
    }

    // #3003/#5894: the ceiling and non-empty rule apply per candidate, the floor to their sum.
    fn summary_length_errors(&self, ranges: &[RequestedRange]) -> Vec<RangeError> {
        let min = self.config.compress.min_summary_length;
        let max = self.config.compress.max_summary_length;
        let lengths = ranges.iter().map(|r| r.summary.trim().chars().count());
        if lengths
            .clone()
            .all(|len| len > 0 && (min..=max).contains(&len))
        {
            return Vec::new();
        }
        // Only build a second view when a length is suspect. Stale refs neither help nor hurt.
        let view = FoldView::new(&self.state, &self.fold_input, &self.state.protected_refs);
        let mut errors = Vec::new();
        let mut stale = Vec::new();
        let mut candidates = 0;
        let mut total = 0;
        let mut first = None;
        for (range, len) in ranges.iter().zip(lengths) {
            let error = |kind, detail| RangeError {
                start: boundary_label(range.start),
                end: boundary_label(range.end),
                kind,
                detail,
            };
            // A blocked refold is a no-op: it must neither fund nor veto a sibling.
            let Ok(targets) = view.refold(range.start, range.end) else {
                continue;
            };
            // A full-log host still presents covered originals as candidates (#5894).
            if let Err((kind, detail)) = view
                .position(range.start)
                .and_then(|_| view.position(range.end))
                && !(self.view == ViewMode::Host && self.already_folded(range))
                && targets.is_empty()
            {
                stale.push(error(kind, detail));
                continue;
            }
            first.get_or_insert(range);
            candidates += 1;
            total += len;
            if len == 0 {
                errors.push(error(
                    RangeErrorKind::SummaryTooShort,
                    "summary is empty".into(),
                ));
            } else if len > max {
                errors.push(error(
                    RangeErrorKind::SummaryTooLong,
                    format!("summary is {len} chars, maximum is {max}"),
                ));
            }
        }
        if let Some(range) = first.filter(|_| total < min && (candidates > 1 || total > 0)) {
            errors.push(RangeError {
                start: boundary_label(range.start),
                end: boundary_label(range.end),
                kind: RangeErrorKind::SummaryTooShort,
                detail: format!("combined summaries are {total} chars across {candidates} range(s), minimum is {min}"),
            });
        }
        if !errors.is_empty() {
            errors.extend(stale);
        }
        errors
    }

    fn stage_compression(&mut self, req: CompressRequest) -> FoldBatch {
        let first_new = self.state.blocks.len();
        let next_block = self.state.next_block;
        let next_run = self.state.next_run;
        let mut owners = None;
        let mut retired = Vec::new();
        let mut refolds = Vec::new();
        let mut refolded = HashMap::new();
        let mut blocks = Vec::new();
        let mut errors = Vec::new();
        let mut warnings = Vec::new();
        let mut tokens_compressed = 0u32;

        for range in &req.ranges {
            // A guessed block ID must not become valid halfway through this call.
            if let Some(b) = [range.start, range.end].into_iter().find(
                |boundary| matches!(boundary, Boundary::Block(id) if id.number() >= next_block),
            ) {
                errors.push(RangeError {
                    start: boundary_label(range.start),
                    end: boundary_label(range.end),
                    kind: RangeErrorKind::UnknownRef,
                    detail: format!("{b} is not in this view"),
                });
                continue;
            }
            let view = FoldView::new(&self.state, &self.fold_input, &self.state.protected_refs);
            match view.refold(range.start, range.end) {
                Err(reason) => {
                    warnings.push(format!(
                        "Skipped {}..{}: {reason}; do not resend this range as-is.",
                        range.start, range.end
                    ));
                    continue;
                }
                Ok(targets) if !targets.is_empty() => {
                    if self.state.next_run == u32::MAX {
                        errors.push(RangeError {
                            start: boundary_label(range.start),
                            end: boundary_label(range.end),
                            kind: RangeErrorKind::Capacity,
                            detail: "run id space exhausted".into(),
                        });
                        break;
                    }
                    if blocks.is_empty() {
                        owners = self.state.owners.take();
                    }
                    let run = self.state.allocate_run();
                    for i in targets {
                        let block = &mut self.state.blocks[i];
                        refolds.push((i, block.clone()));
                        refolded.insert(block.id, self.estimator.count(&block.summary));
                        block.summary = refold::summary(&block.summary, &range.summary);
                        if let Some(topic) = &range.topic {
                            block.topic = Some(topic.clone());
                        }
                        block.run = run;
                        block.compress_call_id.clone_from(&req.call_id);
                        block.active = true;
                        block.restored_inline = false;
                        blocks.push(block.id);
                    }
                    continue;
                }
                Ok(_) => {}
            }
            let plan = view.fold_plan(range);
            if let Ok(plan) = &plan
                && plan
                    .absorb
                    .iter()
                    .any(|i| refolded.contains_key(&self.state.blocks[*i].id))
            {
                warnings.push(format!(
                    "Skipped {}..{}: overlaps an earlier refold in this batch.",
                    range.start, range.end
                ));
                continue;
            }
            match plan.and_then(|plan| {
                self.prepare_one(plan, range, req.now, req.call_id.as_deref(), &mut warnings)
            }) {
                Ok((block, absorb)) => {
                    if blocks.is_empty() {
                        owners = self.state.owners.take();
                    }
                    for i in absorb {
                        self.state.blocks[i].active = false;
                        if i < first_new {
                            retired.push(i);
                        }
                    }
                    blocks.push(block.id);
                    tokens_compressed = tokens_compressed.saturating_add(block.compressed_tokens);
                    self.state.blocks.push(block);
                }
                Err((RangeErrorKind::ProtectedZone, reason)) => {
                    warnings.push(format!(
                        "Range {}..{} folded nothing — {reason}; do not resend this range as-is.",
                        range.start, range.end
                    ));
                }
                Err((RangeErrorKind::Consumed, _)) if self.already_folded(range) => {
                    warnings.push(format!(
                        "Skipped {}..{}: both endpoints are already folded; do not resend this range. Use acp_status for current ranges.",
                        range.start, range.end
                    ));
                }
                Err((kind, detail)) => errors.push(RangeError {
                    start: boundary_label(range.start),
                    end: boundary_label(range.end),
                    kind,
                    detail,
                }),
            }
        }

        FoldBatch {
            first_new,
            next_block,
            next_run,
            owners,
            retired,
            refolds,
            applied: Applied {
                partial: !blocks.is_empty() && !errors.is_empty(),
                blocks,
                refolded,
                errors,
                warnings,
                tokens_compressed,
            },
        }
    }

    fn commit_compression(&mut self, mut batch: FoldBatch) -> Applied {
        let created = &self.state.blocks[batch.first_new..];
        // #3939: only reference classification errors can coexist with committed siblings.
        let failed = batch.applied.errors.iter().position(|e| {
            !matches!(
                e.kind,
                RangeErrorKind::UnknownRef | RangeErrorKind::InvalidRef | RangeErrorKind::Consumed
            )
        });
        let rollback = if let Some(i) = failed {
            // The host records the first reason, so lead with the error that stopped the batch.
            batch.applied.errors.swap(0, i);
            true
        } else if let Some((kind, detail)) = batch.rejection(self) {
            batch.applied.errors = created
                .iter()
                .chain(batch.refolds.iter().map(|(_, b)| b))
                .map(|b| {
                    b.span
                        .unwrap_or((Boundary::Block(b.id), Boundary::Block(b.id)))
                })
                .map(|(start, end)| RangeError {
                    start: boundary_label(start),
                    end: boundary_label(end),
                    kind,
                    detail: detail.clone(),
                })
                .collect();
            true
        } else {
            false
        };
        if rollback {
            if batch.applied.blocks.is_empty() {
                return batch.applied;
            }
            self.state.blocks.truncate(batch.first_new);
            for i in batch.retired {
                let block = &mut self.state.blocks[i];
                block.active = !block.restored_inline;
            }
            for (i, old) in batch.refolds {
                self.state.blocks[i] = old;
            }
            self.state.next_block = batch.next_block;
            self.state.next_run = batch.next_run;
            self.state.owners = batch.owners;
            return Applied {
                errors: batch.applied.errors,
                ..Applied::default()
            };
        }
        if !batch.applied.blocks.is_empty() {
            let touched = || {
                created
                    .iter()
                    .chain(batch.refolds.iter().map(|(i, _)| &self.state.blocks[*i]))
            };
            // Don't index a fingerprint until the entire fold has passed validation.
            for id in touched().flat_map(|b| &b.direct) {
                if let Some(fingerprint) = self.last_view.get(id) {
                    self.state.content_index.insert(*fingerprint, id.clone());
                }
            }
            // A fold just invalidated the cache from the lowest ref it touched, so
            // stranded compress exchanges at or after that point can be swept for
            // free — this is the only moment removal does not cost a prefix.
            self.state.pending_orphan_sweep_min_ref = touched()
                .flat_map(|block| &block.effective)
                .filter_map(|id| self.state.refs.ref_of(id).map(MsgRef::index))
                .chain(self.state.pending_orphan_sweep_min_ref)
                .min();
            self.state.stats.compression_count += batch.applied.blocks.len() as u64;
            self.state.stats.tokens_compressed += batch.applied.tokens_compressed as u64;
            // A fold that landed resets the nudge cadence: the next reminder
            // should be measured from the new, smaller baseline.
            self.state.nudge.baseline_tokens = 0;
            self.state.nudge.last_shown_tokens = 0;
            self.state.nudge.shown_by_tier.clear();
            self.state.nudge.terminal_streak = 0;
            // Other previews still occupy the prompt. Clearing them would re-inflate the next turn.
            if !self.state.nudge.truncate_latch.is_empty() {
                let folded: HashSet<_> = touched()
                    .flat_map(|b| &b.effective)
                    .filter_map(|id| self.state.refs.ref_of(id))
                    .collect();
                self.state
                    .nudge
                    .truncate_latch
                    .retain(|l| !folded.contains(&l.r));
            }
            for i in batch.retired {
                self.state.blocks[i].restored_inline = false;
            }
        }

        batch.applied
    }
}

#[derive(Clone, Default)]
pub(crate) struct FoldInput {
    shapes: Vec<(MessageId, Shape)>,
    unrecoverable: HashSet<MessageId>,
    pointers: HashMap<MessageId, (usize, u32)>,
    previews: HashMap<MessageId, u32>,
    pinned: Option<MessageId>,
    render: RenderStrategy,
}

impl FoldInput {
    pub(crate) fn new(messages: &[Message], estimator: &dyn TokenEstimator, view: ViewMode) -> Self {
        let mut unrecoverable = HashSet::new();
        let mut pointers = HashMap::new();
        let mut previews = HashMap::new();
        let shapes = messages
            .iter()
            .map(|m| {
                if let Some(body) = crate::receipts::pointer_body(m) {
                    pointers.insert(m.id.clone(), (body.len(), estimator.count(body)));
                } else if let Content::ToolResult { content, .. } = &m.content {
                    let body = crate::strip_ref_tag(content);
                    if body.starts_with(pipeline::ARTIFACT_STUB_PREFIX) {
                        previews.insert(m.id.clone(), estimator.count(body));
                    }
                }
                if m.has_unrecoverable_payload() {
                    unrecoverable.insert(m.id.clone());
                }
                (m.id.clone(), Shape::of(m))
            })
            .collect();
        // Prune keeps the opening user even when the fold covers it.
        let pinned = if view == ViewMode::Send {
            messages
                .iter()
                .find(|m| m.role == Role::User)
                .map(|m| m.id.clone())
        } else {
            None
        };
        Self {
            shapes,
            unrecoverable,
            pointers,
            previews,
            pinned,
            ..Self::default()
        }
    }
}

/// Read-only inputs for one projection. Recommendations share one index;
/// applying a batch rebuilds it after each range because coverage can change.
pub(crate) struct FoldView<'a> {
    state: &'a State,
    last_shapes: &'a [(MessageId, Shape)],
    pinned: Option<&'a MessageId>,
    protected: &'a HashSet<MsgRef>,
    foldable: Vec<bool>,
    raw: HashMap<&'a MessageId, usize>,
    restored: HashSet<&'a MessageId>,
    summaries: HashMap<BlockId, usize>,
    anchors: HashMap<BlockId, usize>,
    covered: HashSet<usize>,
    pub(crate) integrity: crate::recommend::Integrity<'a>,
}

impl<'a> FoldView<'a> {
    fn is_protected(&self, id: &MessageId) -> bool {
        self.state.hard_protected.contains(id)
            || self
                .state
                .refs
                .ref_of(id)
                .is_some_and(|r| self.protected.contains(&r))
    }

    // Never place an answer before a protected question, or cut a tool exchange in half.
    fn protected_cut(&self, lo: usize, hi: usize) -> Option<usize> {
        let slice = &self.last_shapes[lo..=hi];
        let cut = slice.iter().position(|(id, _)| self.is_protected(id))?;
        let (before, after) = slice.split_at(cut);
        if before.is_empty()
            || !after
                .iter()
                .any(|(id, shape)| !self.is_protected(id) && !matches!(shape, Shape::Summary(_)))
        {
            return None;
        }
        let partners: HashSet<_> = before
            .iter()
            .filter_map(|(_, shape)| match shape {
                Shape::Call(c) | Shape::Result(c) => Some(c),
                _ => None,
            })
            .collect();
        if after.iter().any(
            |(_, shape)| matches!(shape, Shape::Call(c) | Shape::Result(c) if partners.contains(c)),
        ) {
            return None;
        }
        Some(lo + cut - 1)
    }

    pub(crate) fn new(
        state: &'a State,
        input: &'a FoldInput,
        protected: &'a HashSet<MsgRef>,
    ) -> Self {
        let last_shapes = &input.shapes;
        // A cold Pi view can carry summaries under original ids.
        let mut summaries = HashMap::new();
        let mut raw = HashMap::with_capacity(last_shapes.len());
        let mut foldable = vec![false; last_shapes.len()];
        for (i, (id, shape)) in last_shapes.iter().enumerate() {
            if let Shape::Summary(b) = shape {
                summaries.insert(*b, i);
            } else {
                raw.insert(id, i);
                foldable[i] = state.refs.ref_of(id).is_some() && !input.unrecoverable.contains(id);
            }
        }
        let mut anchors = HashMap::new();
        let mut covered = HashSet::new();
        // Prune already indexed ownership. Don't walk the archive on every Pi turn.
        let visible_owners = state.owners.as_ref().map(|owners| {
            raw.keys()
                .filter_map(|id| owners.get(id.base()))
                .collect::<HashSet<_>>()
        });
        for block in state.active_blocks() {
            if visible_owners
                .as_ref()
                .is_some_and(|ids| !ids.contains(&block.id))
            {
                continue;
            }
            // A full-log host (or a second fold before re-projection) may have only originals.
            for id in &block.effective {
                if let Some(i) = raw.remove(id) {
                    foldable[i] = false;
                    if matches!(
                        last_shapes[i].1,
                        Shape::Call(_) | Shape::Result(_) | Shape::Reasoning
                    ) {
                        covered.insert(i);
                    }
                    let anchor = anchors.entry(block.id).or_insert(i);
                    *anchor = (*anchor).min(i);
                }
            }
        }
        Self {
            state,
            last_shapes,
            pinned: input.pinned.as_ref(),
            protected,
            foldable,
            raw,
            restored: state.restored_ids(),
            summaries,
            anchors,
            covered,
            integrity: crate::recommend::Integrity::new(last_shapes),
        }
    }

    pub(crate) fn can_fold(&self, range: &Range) -> bool {
        let (start, end) = (Boundary::Message(range.start), Boundary::Message(range.end));
        self.project(start, end).is_ok() && self.refold(start, end).is_ok()
    }

    fn position(&self, boundary: Boundary) -> Result<usize, (RangeErrorKind, String)> {
        let index = match boundary {
            Boundary::Message(r) => self.state.refs.raw_of(r).map(|id| self.raw.get(id)),
            Boundary::Block(b) => self.state.block(b).map(|block| {
                if block.active {
                    self.summaries.get(&b).or_else(|| self.anchors.get(&b))
                } else {
                    None
                }
            }),
        };
        match index {
            None => Err((
                RangeErrorKind::UnknownRef,
                format!("{boundary} is not in this view"),
            )),
            Some(None) => Err((
                RangeErrorKind::Consumed,
                format!("{boundary} is no longer visible"),
            )),
            Some(Some(i)) => Ok(*i),
        }
    }

    fn project(
        &self,
        start: Boundary,
        end: Boundary,
    ) -> Result<ProjectedSpan, (RangeErrorKind, String)> {
        let a = self.position(start)?;
        let z = self.position(end)?;
        let (mut lo, mut hi) = (a.min(z), a.max(z));
        let mut span = (start, end);
        let plain = matches!(span, (Boundary::Message(_), Boundary::Message(_)));
        // Refs are stable names, not positions: folded and filtered originals can
        // separate two consecutive messages in the last projection.
        for (boundary, i) in [(start, a), (end, z)] {
            if let Boundary::Message(r) = boundary {
                let (start, end) = self.widen(i, r);
                if i == lo && start != r {
                    lo = self.position(Boundary::Message(start))?;
                }
                if i == hi && end != r {
                    hi = self.position(Boundary::Message(end))?;
                }
            }
        }
        if plain {
            hi = self.protected_cut(lo, hi).unwrap_or(hi);
            if (lo, hi) != (a.min(z), a.max(z)) {
                if let (Some(start), Some(end)) = (
                    self.state.refs.ref_of(&self.last_shapes[lo].0),
                    self.state.refs.ref_of(&self.last_shapes[hi].0),
                ) {
                    span = (Boundary::Message(start), Boundary::Message(end));
                }
            }
        }
        let eligible = |i: usize| self.foldable[i] && !self.is_protected(&self.last_shapes[i].0);
        // A full-log host can still have previously folded tool exchanges in view.
        let check = if self.covered.is_empty() {
            lo..hi + 1
        } else {
            0..self.last_shapes.len()
        };
        let withdrawn = self.integrity.withdrawals(check, |i| {
            ((lo..=hi).contains(&i) && eligible(i)) || self.covered.contains(&i)
        });
        let direct: Vec<_> = (lo..=hi)
            .filter(|&i| eligible(i) && !withdrawn.contains(&i))
            .map(|i| self.last_shapes[i].0.clone())
            .collect();
        if plain && direct.len() == 1 && Some(&direct[0]) == self.pinned {
            return Err((
                RangeErrorKind::ProtectedZone,
                "only the pinned opening user remains".into(),
            ));
        }
        if plain && direct.is_empty() {
            let reason = if (lo..=hi).any(eligible) {
                "withdrawn in full instead of splitting a tool turn"
            } else {
                "all messages are protected or filtered"
            };
            return Err((RangeErrorKind::ProtectedZone, reason.into()));
        }
        Ok(ProjectedSpan {
            lo,
            hi,
            span,
            direct,
            plain,
            withdrawn,
        })
    }

    // TS #2952: when raw ranges run out, merge visible summaries in wire order.
    // Count the intervening text too: a block span is not just its two endpoints.
    fn preflight_distillation(
        &self,
        messages: &[Message],
    ) -> Option<(RequestedRange, Vec<Message>)> {
        const SOURCE_CHARS: usize = 60_000;
        let tiers: HashMap<_, _> = self.state.active_blocks().map(|b| (b.id, b.tier)).collect();
        for tier in [Tier::T1, Tier::T2] {
            let mut first = None;
            let mut last = None;
            let mut chars = 0;
            for m in messages {
                let block = m
                    .summary_of_block
                    .and_then(|id| tiers.get(&id).map(|&t| (id, t)));
                let size = m.content.payload().chars().count();
                // A lower tier would change the promotion target. Start a new run instead.
                if m.has_unrecoverable_payload()
                    || block.is_some_and(|(_, t)| t < tier)
                    || chars + size > SOURCE_CHARS
                {
                    if last.is_some() {
                        break;
                    }
                    first = None;
                    chars = 0;
                }
                if let Some((id, t)) = block
                    && t == tier
                    && size <= SOURCE_CHARS
                {
                    if first.is_some() {
                        last = Some(id);
                    } else {
                        first = Some(id);
                    }
                }
                if first.is_some() {
                    chars += size;
                }
            }
            let (Some(start), Some(end)) = (first, last) else {
                continue;
            };
            let range = RequestedRange {
                start: Boundary::Block(start),
                end: Boundary::Block(end),
                topic: None,
                summary: String::new(),
            };
            let Ok(plan) = self.fold_plan(&range) else {
                continue;
            };
            let mut absorbed = HashSet::new();
            let mut direct: HashSet<_> = plan.direct.iter().collect();
            for i in plan.absorb {
                let block = &self.state.blocks[i];
                if block.active {
                    absorbed.insert(block.id);
                } else {
                    direct.extend(&block.effective);
                }
            }
            let source: Vec<_> = messages
                .iter()
                .filter(|m| match m.summary_of_block {
                    Some(id) => absorbed.contains(&id),
                    None => direct.contains(&m.id),
                })
                .cloned()
                .collect();
            if absorbed.len() >= 2 && source.len() == absorbed.len() + direct.len() {
                return Some((range, source));
            }
        }
        None
    }

    fn fold_plan(&self, range: &RequestedRange) -> Result<FoldPlan, (RangeErrorKind, String)> {
        let ProjectedSpan {
            lo,
            hi,
            span,
            mut direct,
            plain,
            withdrawn,
        } = self.project(range.start, range.end)?;
        let mut nested = Vec::new();
        for (i, block) in self
            .state
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, b)| b.active)
        {
            if [self.summaries.get(&block.id), self.anchors.get(&block.id)]
                .into_iter()
                .flatten()
                .any(|p| (lo..=hi).contains(p))
            {
                nested.push(i);
            }
        }
        // #400: a merge or fresh tail consumes a restored sibling, not its raw work again.
        if !self.restored.is_empty()
            && direct.iter().any(|id| self.restored.contains(id))
            && (!plain || direct.iter().any(|id| !self.restored.contains(id)))
        {
            let selected: HashSet<_> = direct.iter().collect();
            for (i, block) in self.state.blocks.iter().enumerate() {
                if block.restored_inline && block.effective.iter().any(|id| selected.contains(id)) {
                    if !block.effective.iter().all(|id| selected.contains(id)) {
                        return Err((
                            RangeErrorKind::ProtectedZone,
                            format!("partially covered {}", block.id),
                        ));
                    }
                    nested.push(i);
                }
            }
            nested.sort_unstable();
            direct.retain(|id| !self.restored.contains(id));
        }
        // Message refs can absorb visible T1 siblings but only explicit block refs promote.
        let (target, tier) = if plain {
            (Tier::T1, Tier::T1)
        } else {
            let target = nested
                .iter()
                .map(|&i| self.state.blocks[i].tier)
                .min()
                .ok_or_else(|| (RangeErrorKind::Consumed, "no visible block in range".into()))?;
            let tier = if target == Tier::T1 { Tier::T2 } else { Tier::T3 };
            (target, tier)
        };
        let (mut absorb, mut keep): (Vec<_>, Vec<_>) = nested
            .into_iter()
            .partition(|&i| self.state.blocks[i].tier == target);
        // A full-log host can expose old coverage ending mid-turn. Never transfer that
        // split to a new owner: merge around it, or close the exchange if it stands alone.
        let mut extended = 0;
        if !withdrawn.is_disjoint(&self.covered) && !absorb.is_empty() {
            let split: HashMap<_, _> = withdrawn
                .intersection(&self.covered)
                .map(|&i| (&self.last_shapes[i].0, i))
                .collect();
            let mut owned = HashSet::new();
            let (broken, clean): (Vec<_>, Vec<_>) = absorb.iter().copied().partition(|&i| {
                let mut broken = false;
                for id in &self.state.blocks[i].effective {
                    if let Some(&pos) = split.get(id) {
                        owned.insert(pos);
                        broken = true;
                    }
                }
                broken
            });
            if !broken.is_empty() && (!clean.is_empty() || !direct.is_empty()) {
                keep.extend(broken);
                absorb = clean;
            } else if !broken.is_empty() {
                let missing = self.integrity.missing_partners(&owned, &self.covered);
                if missing
                    .iter()
                    .any(|&i| !self.foldable[i] || self.is_protected(&self.last_shapes[i].0))
                {
                    return Err((
                        RangeErrorKind::ProtectedZone,
                        "a tool partner is protected".into(),
                    ));
                }
                // #5919 bounds this repair to 16 live partners and requires a clean recheck.
                let added = |i| missing.binary_search(&i).is_ok();
                if missing.is_empty()
                    || missing.len() > 16
                    || self
                        .integrity
                        .withdrawals(0..self.last_shapes.len(), |i| {
                            self.covered.contains(&i) || added(i)
                        })
                        .iter()
                        .any(|&i| owned.contains(&i) || added(i))
                {
                    return Err((
                        RangeErrorKind::WouldSplitTurn,
                        "cannot close this merge safely; fold the visible tool partners first"
                            .into(),
                    ));
                }
                extended = missing.len();
                direct.extend(missing.into_iter().map(|i| self.last_shapes[i].0.clone()));
            }
        }
        Ok(FoldPlan {
            tier,
            direct,
            absorb,
            keep,
            extended,
            span,
        })
    }
}

struct ProjectedSpan {
    lo: usize,
    hi: usize,
    span: (Boundary, Boundary),
    direct: Vec<MessageId>,
    plain: bool,
    withdrawn: HashSet<usize>,
}

impl Session {
    fn prepare_one(
        &mut self,
        plan: FoldPlan,
        range: &RequestedRange,
        now: Timestamp,
        call_id: Option<&str>,
        warnings: &mut Vec<String>,
    ) -> Result<(Block, Vec<usize>), (RangeErrorKind, String)> {
        let FoldPlan {
            tier,
            direct,
            absorb,
            keep,
            extended,
            mut span,
        } = plan;

        let mut tokens = direct
            .iter()
            .filter_map(|id| {
                if Some(id) == self.fold_input.pinned.as_ref() {
                    return None;
                }
                if let Some(&tokens) = self.fold_input.previews.get(id) {
                    return Some(tokens);
                }
                if let Some(&(_, tokens)) = self.fold_input.pointers.get(id) {
                    return Some(tokens);
                }
                let r = self.state.refs.ref_of(id)?;
                self.state.token_snapshot.get(&r).copied()
            })
            .fold(0u32, u32::saturating_add);
        let mut effective = direct.clone();
        let mut direct_blocks = Vec::with_capacity(absorb.len());
        for &i in &absorb {
            let block = &self.state.blocks[i];
            direct_blocks.push(block.id);
            effective.extend_from_slice(&block.effective);
            tokens = tokens.saturating_add(self.estimator.count(&block.summary));
        }
        if self.state.next_run == u32::MAX {
            return Err((RangeErrorKind::Capacity, "run id space exhausted".into()));
        }
        let Some(id) = self.state.allocate_block() else {
            return Err((RangeErrorKind::Capacity, "block id space exhausted".into()));
        };
        let run = self.state.allocate_run();
        if extended > 0 {
            warnings.push(format!(
                "Extended {}..{} to include {extended} tool partner(s) and keep the turn intact.",
                range.start, range.end
            ));
        }
        if !keep.is_empty() {
            let kept = keep
                .iter()
                .map(|&i| {
                    let b = &self.state.blocks[i];
                    format!("{} (tier {})", b.id, b.tier as u8)
                })
                .collect::<Vec<_>>()
                .join(", ");
            warnings.push(format!(
                "Auto-split at tier or tool-turn boundary: {kept} inside {}..{} stayed visible and was not re-covered.",
                range.start, range.end
            ));
            if let Some((first, last)) = self.state.refs.coverage_bounds(&effective) {
                span = (Boundary::Message(first), Boundary::Message(last));
            }
        }

        let block = Block {
            id,
            run,
            tier,
            topic: range.topic.clone(),
            summary: range.summary.clone(),
            direct,
            effective,
            direct_blocks,
            compressed_tokens: tokens,
            created_at: now,
            survived: 0,
            generation: Generation::Young,
            active: true,
            expanded: false,
            restored_inline: false,
            span: Some(span),
            compress_call_id: call_id.map(str::to_owned),
        };
        Ok((block, absorb))
    }
}

impl FoldView<'_> {
    /// Move a span outward until it no longer splits a tool pair or a reasoning
    /// run.
    ///
    /// The model names a range by ref, and refs count messages, not pairs. A range
    /// that starts on a `tool_result` leaves the call that produced it outside the
    /// fold; a range that ends on a `tool_call` leaves its result outside. Both
    /// produce a request the provider rejects outright, and both are the model
    /// being reasonable about refs rather than careless.
    ///
    /// Widening only ever grows a span, never shrinks one, and it reports a failure
    /// by leaving the boundary alone — a call whose result is invisible cannot be
    /// repaired here, and `crate::orphans` cleans up afterwards.
    fn widen(&self, index: usize, requested: MsgRef) -> (MsgRef, MsgRef) {
        let ref_at = |pos: usize| -> Option<MsgRef> {
            self.state.refs.ref_of(&self.last_shapes.get(pos)?.0)
        };

        let mut start = requested;
        let mut end = requested;

        {
            let mut i = index;
            match &self.last_shapes[i].1 {
                Shape::Result(call) => {
                    while i > 0 {
                        i -= 1;
                        if matches!(&self.last_shapes[i].1, Shape::Call(c) if c == call) {
                            if let Some(r) = ref_at(i) {
                                start = r;
                            }
                            break;
                        }
                    }
                }
                Shape::Reasoning => {
                    while i > 0 && matches!(self.last_shapes[i - 1].1, Shape::Reasoning) {
                        i -= 1;
                    }
                    if let Some(r) = ref_at(i) {
                        start = r;
                    }
                }
                _ => {}
            }
        }

        {
            let mut i = index;
            match &self.last_shapes[i].1 {
                Shape::Call(call) => {
                    while i + 1 < self.last_shapes.len() {
                        i += 1;
                        if matches!(&self.last_shapes[i].1, Shape::Result(c) if c == call) {
                            if let Some(r) = ref_at(i) {
                                end = r;
                            }
                            break;
                        }
                    }
                }
                Shape::Reasoning => {
                    while i + 1 < self.last_shapes.len()
                        && matches!(self.last_shapes[i + 1].1, Shape::Reasoning)
                    {
                        i += 1;
                    }
                    if matches!(
                        self.last_shapes.get(i + 1).map(|(_, s)| s),
                        Some(Shape::Act | Shape::Call(_))
                    ) {
                        if let Some(r) = ref_at(i + 1) {
                            end = r;
                        }
                    }
                }
                _ => {}
            }
        }

        (start, end)
    }
}

impl Session {
    /// The outermost original refs. A distillation may have holes owned by other tiers.
    pub fn message_span_of(
        &self,
        block: BlockId,
    ) -> Result<(MsgRef, MsgRef), (RangeErrorKind, String)> {
        let found = self.state.block(block).ok_or_else(|| {
            (
                RangeErrorKind::UnknownRef,
                format!("{block} is not a known block"),
            )
        })?;
        self.state
            .refs
            .coverage_bounds(&found.effective)
            .ok_or_else(|| {
                (
                    RangeErrorKind::UnknownRef,
                    format!("{block} has no ref span to expand"),
                )
            })
    }

    // -- retrieval ---------------------------------------------------------

    /// The summaries covering these refs. Blocks, not raw messages — see
    /// [`Retrieval`].
    pub fn retrieve(&self, refs: &[MsgRef]) -> Vec<Retrieval> {
        let mut out = Vec::new();
        let wanted: HashSet<_> = refs
            .iter()
            .filter_map(|r| self.state.refs.raw_of(*r))
            .collect();
        for block in self.state.active_blocks() {
            if block.effective.iter().any(|id| wanted.contains(id)) {
                out.push(Retrieval {
                    block: block.id,
                    tier: block.tier,
                    topic: block.topic.clone(),
                    summary: block.summary.clone(),
                    span: self.state.refs.coverage_bounds(&block.effective),
                });
            }
        }
        // Deliberately `&self`: a lookup must not mutate. The retrieval counter
        // in `Stats` is bumped by the host, which is the only side that knows
        // whether a retrieval actually reached the model.
        out
    }

    /// Undo a fold: the block goes inactive, so the next projection keeps its
    /// original messages inline again.
    pub fn decompress(&mut self, ids: &[BlockId]) -> DecompressOutcome {
        let mut restored = Vec::new();
        let mut messages = 0usize;
        for block in self.state.blocks.iter_mut() {
            if block.active && ids.contains(&block.id) {
                block.active = false;
                block.restored_inline = true;
                self.state.owners = None;
                messages += block.effective.len();
                restored.push(block.id);
            }
        }
        DecompressOutcome {
            blocks: restored,
            restored_messages: messages,
        }
    }

    /// Keyword search over the summaries of active blocks.
    ///
    /// The query is split on whitespace and every term scores independently, so
    /// `auth token refresh` finds a block that says only "refresh the token" —
    /// a whole-phrase match would return nothing and quietly make the tool
    /// useless. Topic hits weigh more than summary hits, each is capped so one
    /// repeated word cannot dominate, and the total is capped at 1.
    ///
    /// There is deliberately no relevance floor: ranking plus the caller's
    /// `limit` is the precision mechanism, and a floor would drop the weakest
    /// positive signal — a single summary occurrence.
    pub fn search(&self, query: &str, limit: usize) -> Vec<Hit> {
        let terms: Vec<String> = query
            .to_lowercase()
            .split_whitespace()
            .map(str::to_string)
            .collect();
        if terms.is_empty() {
            return Vec::new();
        }

        let mut hits: Vec<Hit> = self
            .state
            .active_blocks()
            .filter_map(|block| {
                let score = score_relevance(block, &terms);
                (score > 0.0).then(|| Hit {
                    block: block.id,
                    tier: block.tier,
                    topic: block.topic.clone(),
                    snippet: snippet(&block.summary, &terms, 160),
                    score,
                })
            })
            .collect();
        // Stable, so equal scores keep block order and the output is
        // reproducible for a given state.
        hits.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        hits.truncate(limit);
        hits
    }

    /// Read one block by id.
    ///
    /// This is the read-only counterpart to [`Session::decompress`]: it returns
    /// the block without expanding it, so a host answering "what does this block
    /// say" does not silently change what the next request sends.
    pub fn block(&self, id: BlockId) -> Option<&Block> {
        self.state.blocks.iter().find(|block| block.id == id)
    }

    pub fn status(&self) -> Status {
        let mut tiers = [0usize; 3];
        for block in self.state.active_blocks() {
            tiers[(block.tier as usize) - 1] += 1;
        }
        Status {
            blocks: self.state.blocks.len(),
            active_blocks: self.state.active_blocks().count(),
            refs_allocated: self.state.refs.len(),
            refs_cursor: self.state.refs.cursor_hint(),
            tokens_compressed: self.state.stats.tokens_compressed,
            compression_count: self.state.stats.compression_count,
            tiers,
            nudge: self.state.nudge.clone(),
            model_context_limit: self.config.model_context_limit,
        }
    }
}

fn boundary_label(boundary: Boundary) -> String {
    match boundary {
        Boundary::Message(r) => r.to_string(),
        Boundary::Block(id) => id.to_string(),
    }
}

/// How well a block answers `terms`, in `0.0..=1.0`.
///
/// A term in the topic is worth up to 0.45 and a term in the summary up to
/// 0.20. The asymmetry is intentional: the topic is the block's label, so a
/// match there says the block is *about* the query, while a summary match may
/// be incidental. Both caps stop one term that happens to repeat from
/// outranking a block that matches every term.
fn score_relevance(block: &Block, terms: &[String]) -> f64 {
    let topic = block.topic.as_deref().unwrap_or_default().to_lowercase();
    let summary = block.summary.to_lowercase();
    let mut score = 0.0f64;
    for term in terms {
        let topic_hits = topic.matches(term.as_str()).count();
        if topic_hits > 0 {
            score += (topic_hits as f64 * 0.15).min(0.45);
        }
        let summary_hits = summary.matches(term.as_str()).count();
        if summary_hits > 0 {
            score += (summary_hits as f64 * 0.04).min(0.2);
        }
    }
    score.min(1.0)
}

fn snippet(text: &str, terms: &[String], width: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    let lower: String = text.to_lowercase();
    // Anchor on the earliest matching term, so a snippet of a block that
    // matches several terms starts at the first thing the query asked for.
    let at = terms
        .iter()
        .filter_map(|term| lower.find(term.as_str()))
        .min()
        .unwrap_or(0);
    // `find` returns a byte offset; walk the chars to convert it.
    let byte_to_char = |byte: usize| lower[..byte].chars().count();
    let centre = byte_to_char(at);
    let start = centre.saturating_sub(width / 3);
    let end = (start + width).min(chars.len());
    chars[start..end].iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CharsAsTokens;
    use crate::message::Role;

    /// The whole point of the pyramid: a fold that names a block absorbs it, so
    /// tier 2 condenses tier-1 summaries and tier 3 condenses tier-2 ones. The
    /// derived tier, the absorption list and the compressed mass all have to
    /// agree, or the pyramid is decoration.
    #[test]
    fn the_tier_ladder_absorbs_blocks_upward() {
        let mut config = Config::new(200_000);
        config.preserve_recent_messages = 0;
        config.preserve_recent_tokens = 0;
        config.tiers.tier2_trigger = 1;
        config.tiers.tier3_trigger = 2;
        config.nudge.tier_growth_tokens = Some(crate::config::TierGrowthTokens {
            t1: Some(1),
            t2: Some(1),
            t3: Some(1),
        });
        let mut s = Session::new(config).with_estimator(CharsAsTokens);
        let msgs = conversation(8, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });

        let fold = |s: &mut Session, start: Boundary, end: Boundary, topic: &str| {
            let applied = s.apply_compression(CompressRequest {
                call_id: None,
                ranges: vec![RequestedRange {
                    start,
                    end,
                    topic: Some(topic.into()),
                    summary: format!(
                        "The user asked about {topic} and the assistant answered in full detail."
                    ),
                }],
                now: 2,
            });
            assert!(applied.is_ok(), "{:?}", applied.errors);
            applied.blocks[0]
        };
        let m = |n: u32| Boundary::Message(MsgRef::new(n).unwrap());
        let b1 = fold(&mut s, m(1), m(4), "the parser");
        let b2 = fold(&mut s, m(5), m(8), "the cache");
        assert_eq!(s.state.block(b1).unwrap().tier, Tier::T1);

        let t2 = fold(&mut s, Boundary::Block(b1), Boundary::Block(b1), "front end");
        let t2b = fold(&mut s, Boundary::Block(b2), Boundary::Block(b2), "back end");
        let tier_two = s.state.block(t2).unwrap();
        assert_eq!(tier_two.tier, Tier::T2);
        assert_eq!(tier_two.direct_blocks, vec![b1]);
        assert!(!s.state.block(b1).unwrap().active, "absorbed blocks retire");
        // The declared span is what the model cited, not what it expands to.
        assert_eq!(
            tier_two.span,
            Some((Boundary::Block(b1), Boundary::Block(b1)))
        );
        // A tier-2 fold saves the summary mass it hides, not the originals the
        // tier-1 block already accounted for.
        assert!(
            tier_two.compressed_tokens < 100,
            "condensing a block must count the summary, got {}",
            tier_two.compressed_tokens
        );

        let t3 = fold(&mut s, Boundary::Block(t2), Boundary::Block(t2b), "pipeline");
        let tier_three = s.state.block(t3).unwrap();
        assert_eq!(tier_three.tier, Tier::T3);
        assert_eq!(tier_three.direct_blocks, vec![t2, t2b]);
        assert_eq!(
            tier_three.span,
            Some((Boundary::Block(t2), Boundary::Block(t2b)))
        );
        // Expanding a tier-3 block still reaches the original messages.
        let (start, end) = s.message_span_of(t3).unwrap();
        assert_eq!((start.index(), end.index()), (1, 8));
    }

    #[test]
    fn distill_visible_siblings_without_recovering_a_higher_tier() {
        let mut cfg = Config::new(200_000);
        cfg.preserve_recent_messages = 0;
        cfg.preserve_recent_tokens = 0;
        let mut s = Session::new(cfg).with_estimator(CharsAsTokens);
        let msgs = conversation(10, 500);
        let turn = |s: &mut Session| {
            s.process_turn(TurnInput {
                messages: &msgs,
                token_count: 500,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        let summary = "The user and assistant agreed on the storage layout and verification steps.";
        let fold = |s: &mut Session, start, end| {
            let summary = match start {
                Boundary::Block(_) => {
                    "The user approved the storage layout and verification steps."
                }
                Boundary::Message(_) => summary,
            };
            let applied = s.apply_compression(CompressRequest {
                call_id: None,
                ranges: vec![RequestedRange {
                    start,
                    end,
                    topic: None,
                    summary: summary.into(),
                }],
                now: 2,
            });
            assert!(applied.is_ok(), "{:?}", applied.errors);
            applied.blocks[0]
        };
        let m = |n| Boundary::Message(MsgRef::new(n).unwrap());
        let b = Boundary::Block;
        turn(&mut s);
        // Creation order differs from the displayed order. m5 is still raw.
        let outside = fold(&mut s, m(9), m(9));
        let middle = fold(&mut s, m(6), m(6));
        let first = fold(&mut s, m(2), m(3));
        let child = fold(&mut s, m(4), m(4));
        let kept = fold(&mut s, b(child), b(child));
        let last = fold(&mut s, m(7), m(8));
        turn(&mut s);
        for (a, z) in [(first, last), (last, first)] {
            let mut s = s.fork();
            let merged = fold(&mut s, b(a), b(z));
            let block = s.block(merged).unwrap();
            assert_eq!(block.tier, Tier::T2);
            assert_eq!(block.direct_blocks, [middle, first, last]);
            assert_eq!(block.compressed_tokens, (3 * summary.len() + 501) as u32);
            assert_eq!(block.effective.len(), 6);
            assert!(block.effective.contains(&msgs[4].id));
            assert!(!block.effective.contains(&msgs[3].id));
            assert_eq!(s.status().tiers, [1, 2, 0]);
            assert_eq!(s.retrieve(&[MsgRef::new(4).unwrap()]).len(), 1);
            let visible = turn(&mut s);
            let carriers: Vec<_> = visible
                .messages
                .iter()
                .filter_map(|m| m.summary_of_block)
                .collect();
            assert_eq!(carriers, [merged, kept, outside]);
            let mut preview = s.fork();
            let (range, source) = preview.preflight_range(visible.messages.clone()).unwrap();
            assert_eq!((range.start, range.end), (b(merged), b(kept)));
            assert_eq!(source.len(), 2);
            preview.config.tiers.enabled = false;
            assert!(preview.preflight_range(visible.messages).is_none());
            let top = fold(&mut s, b(merged), b(kept));
            assert_eq!(s.block(top).unwrap().tier, Tier::T3);
            assert_eq!(s.decompress(&[top]).restored_messages, 7);
            assert_eq!(s.status().tiers, [1, 0, 0]);
        }
    }

    #[test]
    fn message_ranges_follow_the_visible_view_not_the_ref_interval() {
        let mut cfg = Config::new(200_000);
        cfg.preserve_recent_messages = 0;
        cfg.preserve_recent_tokens = 0;
        let mut s = Session::new(cfg).with_reconcile(false);
        let msgs = conversation(5, 6_000);
        let turn = |s: &mut Session| {
            s.process_turn(TurnInput {
                messages: &msgs,
                token_count: 500,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        let m = |n| Boundary::Message(MsgRef::new(n).unwrap());
        let fold = |s: &mut Session, start, end| {
            s.apply_compression(CompressRequest {
                call_id: None,
                ranges: vec![RequestedRange {
                    start,
                    end,
                    topic: None,
                    summary: match start {
                        Boundary::Block(_) => {
                            "The selected parts passed the assistant's inspection."
                        }
                        Boundary::Message(_) => {
                            "The assistant verified the selected parts of the inspection."
                        }
                    }
                    .into(),
                }],
                now: 2,
            })
        };
        turn(&mut s);
        let middle = fold(&mut s, m(4), m(4)).blocks[0];
        for promote in [false, true] {
            let mut branch = s.fork();
            let b = Boundary::Block(middle);
            if promote {
                assert!(fold(&mut branch, b, b).is_ok());
            }
            turn(&mut branch);
            let applied = fold(&mut branch, m(3), m(5));
            assert!(applied.is_ok(), "{applied:?}");
            let block = branch.block(applied.blocks[0]).unwrap();
            assert_eq!(block.tier, Tier::T1);
            assert_eq!(block.direct, [msgs[2].id.clone(), msgs[4].id.clone()]);
            assert_eq!(block.effective.len(), if promote { 2 } else { 3 });
            assert_eq!(block.direct_blocks.contains(&middle), !promote);
            assert_eq!(branch.retrieve(&[MsgRef::new(4).unwrap()]).len(), 1);
        }

        // A split merge owns m2 and m4, but its carrier precedes m3.
        let first = fold(&mut s, m(2), m(2)).blocks[0];
        let child = Boundary::Block(fold(&mut s, m(3), m(3)).blocks[0]);
        let kept = fold(&mut s, child, child).blocks[0];
        turn(&mut s);
        let owner = fold(&mut s, Boundary::Block(first), Boundary::Block(middle)).blocks[0];
        s.decompress(&[kept]);
        let t = turn(&mut s);
        let offer = t.ranges.iter().find(|r| r.start.index() == 3).unwrap();
        assert_eq!((offer.end.index(), offer.count), (5, 2));
        let applied = fold(
            &mut s,
            Boundary::Message(offer.start),
            Boundary::Message(offer.end),
        );
        assert!(applied.is_ok(), "{applied:?}");
        // The restored T2 at m3 stays visible; neither it nor the intervening m4 belongs to T1.
        let tail = s.block(applied.blocks[0]).unwrap();
        assert_eq!(tail.effective, [msgs[4].id.clone()]);
        assert_eq!(tail.span, Some((m(5), m(5))));
        assert!(s.block(kept).unwrap().restored_inline);
        assert_eq!(s.retrieve(&[MsgRef::new(4).unwrap()])[0].block, owner);
        let visible = turn(&mut s);
        assert!(visible.messages.iter().any(|msg| msg.id == msgs[2].id));
        assert!(!visible.messages.iter().any(|msg| msg.id == msgs[4].id));
        let repeated = fold(&mut s, m(3), m(5));
        assert!(repeated.is_ok() && repeated.blocks.is_empty());
        assert_eq!(repeated.tokens_compressed, 0);
        assert!(repeated.warnings[0].contains("do not resend"));
    }

    #[test]
    fn distillation_keeps_unrecoverable_media_and_its_tool_call_visible() {
        let messages = [
            Message::text("user", Role::User, "inspect the chart"),
            Message::text("a", Role::Assistant, "first section ".repeat(10)),
            Message::reasoning("why", Role::Assistant, "check chart"),
            Message::tool_call("c", "read", "chart", "{}"),
            Message::tool_result("r", "read", "chart", "graph").with_unrecoverable_payload(true),
            Message::text("z", Role::Assistant, "second section ".repeat(10)),
        ];
        let mut cfg = Config::new(200_000);
        cfg.preserve_recent_messages = 0;
        cfg.preserve_recent_tokens = 0;
        let mut s = Session::new(cfg);
        let turn = |s: &mut Session| {
            s.process_turn(TurnInput {
                messages: &messages,
                token_count: 100,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        let range = |start, end| RequestedRange {
            start,
            end,
            topic: None,
            summary: "The user asked to inspect a chart. The graph is still visible.".into(),
        };
        turn(&mut s);
        let mut plain = s.fork();
        let m = |n| Boundary::Message(MsgRef::new(n).unwrap());
        let folded = plain.apply_compression(CompressRequest {
            ranges: vec![range(m(2), m(6))],
            call_id: None,
            now: 2,
        });
        assert_eq!(
            plain.block(folded.blocks[0]).unwrap().direct,
            [messages[1].id.clone(), messages[5].id.clone()]
        );
        let parts = s.apply_compression(CompressRequest {
            ranges: [2, 6]
                .map(|n| {
                    let m = Boundary::Message(MsgRef::new(n).unwrap());
                    range(m, m)
                })
                .into(),
            call_id: None,
            now: 2,
        });
        turn(&mut s);
        let merged = s.apply_compression(CompressRequest {
            ranges: vec![range(
                Boundary::Block(parts.blocks[0]),
                Boundary::Block(parts.blocks[1]),
            )],
            call_id: None,
            now: 3,
        });
        assert!(merged.is_ok());
        assert!(s.block(merged.blocks[0]).unwrap().direct.is_empty());
        let visible = turn(&mut s);
        assert_eq!(visible.messages[2..], messages[2..5]);
    }

    fn session() -> Session {
        Session::new(Config::new(200_000)).with_estimator(CharsAsTokens)
    }

    fn conversation(n: usize, len: usize) -> Vec<Message> {
        (0..n)
            .map(|i| {
                let role = if i % 2 == 0 { Role::User } else { Role::Assistant };
                // Distinct bodies on purpose: identical content is deduplicated
                // by fingerprint, which would make these fixtures test the
                // dedupe path instead of the thing each test is named for.
                Message::text(
                    format!("msg-{i}"),
                    role,
                    format!("{}{i}", "x".repeat(len)),
                )
            })
            .collect()
    }

    #[test]
    fn each_recommended_range_applies_even_when_a_result_arrives_in_another_turn() {
        let mut cfg = Config::new(200_000);
        cfg.preserve_recent_messages = 0;
        cfg.preserve_recent_tokens = 0;
        let mut s = Session::new(cfg).with_estimator(CharsAsTokens);
        let messages = [
            Message::reasoning("think", Role::Assistant, "r".repeat(6_000)),
            Message::tool_call("c1", "read", "one", "{}"),
            Message::tool_call("c2", "read", "two", "{}"),
            Message::tool_result("r1", "read", "one", "first"),
            Message::text("u", Role::User, "u".repeat(6_000)),
            Message::tool_result("r2", "read", "two", "late"),
            Message::text("answer", Role::Assistant, "findings".repeat(800)),
        ];
        // After the split exchange withdraws, the opening user alone cannot anchor a carrier.
        let empty = s.fork().process_turn(TurnInput {
            messages: &messages[..6],
            token_count: 160_000,
            render: RenderStrategy::None,
            now: 1,
        });
        assert!(empty.ranges.is_empty());
        let turn = s.process_turn(TurnInput {
            messages: &messages,
            token_count: 160_000,
            render: RenderStrategy::None,
            now: 1,
        });
        let submit = |start, end| {
            s.fork().apply_compression(CompressRequest {
                ranges: vec![RequestedRange {
                    start: Boundary::Message(start),
                    end: Boundary::Message(end),
                    topic: None,
                    summary: "The user asked for the results of two parallel file reads.".into(),
                }],
                call_id: None,
                now: 2,
            })
        };
        // The first unit loses the second call, then the reasoning burst and first pair.
        let skipped = submit(MsgRef::new(1).unwrap(), MsgRef::new(4).unwrap());
        assert!(skipped.is_ok() && skipped.blocks.is_empty(), "{skipped:?}");
        assert!(skipped.warnings[0].contains("do not resend"));
        for r in &turn.ranges {
            let applied = submit(r.start, r.end);
            assert_eq!(applied.blocks.len(), 1, "{r:?}: {applied:?}");
        }
        assert_eq!(turn.ranges.len(), 1);
        assert_eq!(turn.ranges[0].start.index(), 5);
        let nudge = turn.nudge.unwrap();
        assert_eq!(nudge.ranges, turn.ranges);
        assert_eq!(nudge.breakdown.pending_t1, turn.ranges[0].tokens);
        assert_eq!(s.status().blocks, 0);
    }

    #[test]
    fn media_without_bytes_is_a_hole_no_range_can_span() {
        let mut s = session();
        let mut msgs = conversation(8, 6_000);
        // An image the host cannot restore, sitting in the middle of the
        // otherwise foldable span. Folding it would keep the prose and lose the
        // picture, with nothing behind `decompress` to bring it back.
        msgs[3] = msgs[3].clone().with_unrecoverable_payload(true);

        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 100,
            render: RenderStrategy::None,
            now: 1,
        });

        let hole = MsgRef::new(4).expect("ref");
        assert!(
            !turn.ranges.is_empty(),
            "the text around the image is still foldable"
        );
        for range in &turn.ranges {
            assert!(
                !(range.start <= hole && hole <= range.end),
                "range {}-{} spans the un-restorable image",
                range.start.index(),
                range.end.index()
            );
        }
        assert!(
            turn.ranges.iter().any(|r| r.end < hole),
            "content before the image is still offered"
        );
        assert!(
            turn.ranges.iter().any(|r| r.start > hole),
            "content after the image is still offered"
        );
    }

    /// The host's media meter reaches the numbers the kernel reasons with, not
    /// only the rendered tag: a message whose picture costs thousands must be
    /// sized at thousands, or the fold arithmetic underrates it everywhere.
    #[test]
    fn the_snapshot_sizes_a_message_by_text_and_media() {
        let mut s = session();
        let mut msgs = conversation(2, 10);
        msgs[1] = msgs[1].clone().with_media_tokens(4_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 100,
            render: RenderStrategy::None,
            now: 1,
        });
        let sized = s.state.token_snapshot[&MsgRef::new(2).unwrap()];
        assert!(
            sized >= 4_000,
            "message sized at {sized} tokens, less than its media alone"
        );
    }

    /// A range that would take a screenshot away reclaims what the screenshot
    /// costs. Reporting only the caption would make the one fold that matters
    /// look like the least valuable.
    #[test]
    fn a_range_holding_media_reports_its_real_size() {
        let mut s = session();
        let mut msgs = conversation(8, 2_000);
        msgs[1] = msgs[1].clone().with_media_tokens(9_000);
        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 100,
            render: RenderStrategy::None,
            now: 1,
        });
        let r = MsgRef::new(2).expect("ref");
        let range = turn
            .ranges
            .iter()
            .find(|range| range.start <= r && r <= range.end)
            .expect("the metered message sits in a foldable range");
        assert!(
            range.tokens >= 9_000,
            "range reported {} tokens, less than the media it would reclaim",
            range.tokens
        );
    }

    /// The same hole, expressed the way a host holding wire facts expresses it:
    /// no hand-set flag, just the media's own verdict.
    #[test]
    fn unrecoverable_media_facts_block_a_range_the_same_way() {
        let mut s = session();
        let mut msgs = conversation(8, 6_000);
        msgs[3] = msgs[3].clone().with_media(crate::MediaMeta {
            mime: Some("image/png".into()),
            byte_len: Some(1_024),
            dimensions: Some((32, 32)),
            source: crate::MediaSource::Url("https://example.com/a.png".into()),
            recoverable: false,
            handle: None,
        });

        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 100,
            render: RenderStrategy::None,
            now: 1,
        });

        let hole = MsgRef::new(4).expect("ref");
        assert!(!turn.ranges.is_empty());
        for range in &turn.ranges {
            assert!(
                !(range.start <= hole && hole <= range.end),
                "range {}-{} spans un-restorable media",
                range.start.index(),
                range.end.index()
            );
        }
        assert!(turn.messages[3].has_unrecoverable_payload());
    }

    #[test]
    fn refs_are_assigned_and_never_reused() {
        let mut s = session();
        let msgs = conversation(3, 10);
        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 100,
            render: RenderStrategy::All,
            now: 1,
        });
        assert_eq!(s.status().refs_allocated, 3);
        assert!(turn.messages[0].content.text().unwrap().starts_with("<acp tokens="));
    }

    #[test]
    fn folding_hides_the_originals_and_keeps_the_ref() {
        let mut s = session();
        let msgs = conversation(6, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });

        let applied = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(1).unwrap()),
                end: Boundary::Message(MsgRef::new(3).unwrap()),
                topic: Some("opening".into()),
                summary: "The user asked three separate questions about the parser and its \
                          error messages."
                    .into(),
            }],
            now: 2,
        });
        assert!(applied.is_ok(), "{:?}", applied.errors);
        assert_eq!(applied.blocks.len(), 1);

        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 3,
        });
        // The span is replaced by one carrier message, and the session's opening
        // user message survives the fold — a provider rejects a conversation
        // with no user message at all.
        assert_eq!(turn.messages.len(), 5);
        assert_eq!(turn.messages[0].id.as_str(), "msg-0");
        assert_eq!(turn.messages[1].id.as_str(), "acp_summary_b1");
        assert!(turn.messages.iter().all(|m| m.id.as_str() != "msg-1"));
    }

    #[test]
    fn batch_lengths_count_only_candidates_and_application_failures_undo_staged_folds() {
        let mut s = session();
        let messages = conversation(12, 2_000);
        s.process_turn(TurnInput {
            messages: &messages,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let range = |i, len| RequestedRange {
            start: Boundary::Message(MsgRef::new(i).unwrap()),
            end: Boundary::Message(MsgRef::new(i).unwrap()),
            topic: None,
            summary: "字".repeat(len),
        };
        let request = |ranges| CompressRequest {
            ranges,
            call_id: None,
            now: 2,
        };
        for ranges in [
            vec![range(1, 50), range(2, 20_001), range(3, 50)],
            vec![range(1, 50), range(2, 0)],
            vec![range(1, 42), range(2, 7), range(90, 100)],
        ] {
            let result = s.apply_compression(request(ranges));
            assert!(
                !result.is_ok() && !result.partial && result.blocks.is_empty(),
                "{result:?}"
            );
            assert_eq!(s.state.next_block, 1);
            assert_eq!(s.state.stats.compression_count, 0);
        }
        let result =
            s.apply_compression(request(vec![range(2, 43), range(3, 7), range(90, 20_001)]));
        assert!(result.partial && result.blocks.len() == 2, "{result:?}");
        assert_eq!(result.errors[0].kind, RangeErrorKind::UnknownRef);

        // Fail after a tentative promotion has already retired its child.
        let mut promotion = range(1, 50);
        promotion.start = Boundary::Block(result.blocks[0]);
        promotion.end = promotion.start;
        s.state.next_block = u32::MAX - 1;
        let before = s.state.clone();
        let failed = s.apply_compression(request(vec![promotion, range(4, 50)]));
        assert_eq!(failed.errors[0].kind, RangeErrorKind::Capacity);
        assert!(failed.blocks.is_empty() && !failed.partial && failed.tokens_compressed == 0);
        assert_eq!(s.state.covered_ids(), before.covered_ids());
        assert_eq!(s.state.next_block, before.next_block);
        assert_eq!(s.state.next_run, before.next_run);
        assert_eq!(s.state.stats.compression_count, 2);
    }

    #[test]
    fn merging_a_split_archive_preserves_coverage_and_never_takes_a_protected_partner() {
        let mut s = session();
        let mut messages = conversation(8, 2_000);
        messages[2] = Message::tool_call("call", "read", "a", "{}");
        messages[3] = Message::tool_result("result", "read", "a", "data".repeat(500));
        s.process_turn(TurnInput {
            messages: &messages,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let m = |i| Boundary::Message(MsgRef::new(i).unwrap());
        let request = |start, end, len| CompressRequest {
            ranges: vec![RequestedRange {
                start,
                end,
                topic: None,
                summary: "a".repeat(len),
            }],
            call_id: None,
            now: 2,
        };
        let first = Boundary::Block(fold_first_two(&mut s).blocks[0]);
        let split = Boundary::Block(s.apply_compression(request(m(3), m(4), 100)).blocks[0]);
        // #4484: an older full-log host archived the call before its result arrived.
        s.state.blocks[1].direct.pop();
        s.state.blocks[1].effective.pop();
        let mut around = s.fork();
        let merged = around.apply_compression(request(first, split, 50));
        assert_eq!(merged.blocks.len(), 1);
        assert!(!around.state.blocks[0].active && around.state.blocks[1].active);
        assert!(merged.warnings[0].contains("b2"));
        assert!(s.state.covered_ids().is_subset(&around.state.covered_ids()));

        let mut protected = s.fork();
        protected
            .state
            .protected_refs
            .insert(MsgRef::new(4).unwrap());
        let skip = protected.apply_compression(request(split, split, 50));
        assert!(skip.is_ok() && skip.blocks.is_empty() && protected.state.blocks[1].active);
        let closed = s.apply_compression(request(split, split, 50));
        assert_eq!(closed.blocks.len(), 1);
        assert_eq!(s.state.blocks[2].direct, [messages[3].id.clone()]);
        assert!(s.state.is_covered(&messages[2].id));
    }

    #[test]
    fn unrepairable_merge_rolls_back_a_fresh_sibling() {
        let mut s = session();
        let mut messages = conversation(40, 2_000);
        for i in 0..17 {
            let key = format!("{i}");
            messages[i] = Message::tool_call(format!("c{i}"), "read", &key, "{}");
            messages[i + 17] = Message::tool_result(format!("r{i}"), "read", &key, "result");
        }
        s.process_turn(TurnInput {
            messages: &messages,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let m = |i| Boundary::Message(MsgRef::new(i).unwrap());
        let range = |start, end| RequestedRange {
            start,
            end,
            topic: None,
            summary: "a".repeat(50),
        };
        let request = |ranges| CompressRequest {
            ranges,
            call_id: None,
            now: 2,
        };
        let old = s.apply_compression(request(vec![range(m(1), m(34))]));
        let b = Boundary::Block(old.blocks[0]);
        // An old archive missing 17 results exceeds the bounded repair in #5919.
        s.state.blocks[0].effective.truncate(17);
        s.state.blocks[0].direct.truncate(17);
        let result = s.apply_compression(request(vec![range(m(35), m(35)), range(b, b)]));
        assert_eq!(result.errors[0].kind, RangeErrorKind::WouldSplitTurn);
        assert!(result.blocks.is_empty() && !result.partial);
        assert_eq!(s.state.blocks.len(), 1);
        assert!(s.state.blocks[0].active && !s.state.is_covered(&messages[34].id));
    }

    #[test]
    fn partial_success_keeps_the_good_ranges() {
        let mut s = session();
        let msgs = conversation(6, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let applied = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![
                RequestedRange {
                    start: Boundary::Message(MsgRef::new(1).unwrap()),
                    end: Boundary::Message(MsgRef::new(2).unwrap()),
                    topic: None,
                    summary: "A perfectly good summary of the first two messages.".into(),
                },
                RequestedRange {
                    start: Boundary::Message(MsgRef::new(90).unwrap()),
                    end: Boundary::Message(MsgRef::new(91).unwrap()),
                    topic: None,
                    summary: "A range pointing at refs that were never handed out.".into(),
                },
            ],
            now: 2,
        });
        assert_eq!(applied.blocks.len(), 1);
        assert_eq!(applied.errors.len(), 1);
        assert_eq!(applied.errors[0].kind, RangeErrorKind::UnknownRef);
        assert!(applied.partial);
    }

    #[test]
    fn overlapping_ranges_are_refused() {
        let mut s = session();
        let msgs = conversation(6, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let make = |a: u32, b: u32| CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(a).unwrap()),
                end: Boundary::Message(MsgRef::new(b).unwrap()),
                topic: None,
                summary: "A summary that is comfortably long enough to pass.".into(),
            }],
            now: 2,
        };
        assert!(s.apply_compression(make(1, 3)).is_ok());
        let again = s.apply_compression(make(2, 4));
        assert_eq!(again.errors[0].kind, RangeErrorKind::Consumed);
    }

    #[test]
    fn a_per_call_summary_ceiling_is_restored_after_one_apply() {
        let mut config = Config::new(200_000);
        config.preserve_recent_messages = 0;
        config.preserve_recent_tokens = 0;
        config.compress.max_summary_length = 32;
        let mut session = Session::new(config).with_estimator(CharsAsTokens);
        let messages = conversation(6, 2_000);
        let _ = session.process_turn(TurnInput {
            messages: &messages,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });

        let request = CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(1).unwrap()),
                end: Boundary::Message(MsgRef::new(3).unwrap()),
                topic: Some("the parser".into()),
                summary: "x".repeat(200),
            }],
            now: 2,
        };
        let rejected = session.apply_compression(request.clone());
        assert_eq!(rejected.errors[0].kind, RangeErrorKind::SummaryTooLong);

        let applied = session.apply_compression_with_summary_limit(request, 512);
        assert!(applied.is_ok(), "{:?}", applied.errors);
        assert_eq!(session.config().compress.max_summary_length, 32);
    }

    #[test]
    fn decompress_brings_the_originals_back() {
        let mut s = session();
        let msgs = conversation(6, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let applied = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(1).unwrap()),
                end: Boundary::Message(MsgRef::new(2).unwrap()),
                topic: None,
                summary: "A summary that is comfortably long enough to pass.".into(),
            }],
            now: 2,
        });
        let out = s.decompress(&applied.blocks);
        assert_eq!(out.restored_messages, 2);

        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 3,
        });
        assert_eq!(turn.messages.len(), 6);
    }

    #[test]
    fn refold_restored_blocks_in_place_or_leave_the_whole_batch_untouched() {
        let mut s = session();
        let msgs = conversation(14, 2_000);
        let turn = |s: &mut Session| {
            s.process_turn(TurnInput {
                messages: &msgs,
                token_count: 500,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        let m = |i| Boundary::Message(MsgRef::new(i).unwrap());
        let range = |start, end, n| RequestedRange {
            start,
            end,
            topic: None,
            summary: "x".repeat(n),
        };
        let request = |ranges| CompressRequest {
            ranges,
            now: 2,
            call_id: None,
        };
        turn(&mut s);
        let first = s.apply_compression(request(vec![
            range(m(2), m(3), 500),
            range(m(4), m(5), 400),
        ]));
        let [one, two] = first.blocks[..] else {
            panic!("{first:?}")
        };
        let b = Boundary::Block(one);
        let top = s.apply_compression(request(vec![range(b, b, 300)])).blocks[0];
        turn(&mut s);
        s.decompress(&[top]);
        let both = range(m(2), m(5), 100);
        let blocked = s.apply_compression(request(vec![both.clone()]));
        assert!(blocked.blocks.is_empty() && blocked.warnings.join(" ").contains("blocked by b2"));
        s.decompress(&[two]);
        let hidden = s.fork().apply_compression(request(vec![both.clone()]));
        assert_eq!(hidden.blocks, [two, top]);
        turn(&mut s);
        let before = s.state.clone();
        let partial = s.apply_compression(request(vec![range(m(2), m(2), 100)]));
        assert!(partial.blocks.is_empty() && partial.is_ok(), "{partial:?}");
        assert!(partial.warnings.join(" ").contains("partially covered b3"));
        let fresh = range(m(6), m(6), 100);
        let skipped = s
            .fork()
            .apply_compression(request(vec![range(m(2), m(2), 0), fresh.clone()]));
        assert_eq!(skipped.blocks, [BlockId::new(4).unwrap()], "{skipped:?}");
        let mut named = s.fork();
        let top_ref = Boundary::Block(top);
        let mut by_id = range(top_ref, top_ref, 100);
        by_id.topic = Some("revised".into());
        let marker = "MEDIA REFS (verbatim re-access handles — preserve when distilling):";
        named.state.blocks[2]
            .summary
            .push_str(&format!("\n\n{marker}\n- file:original"));
        by_id
            .summary
            .push_str(&format!("\n\n{marker}\n- file:wrong"));
        let result = named.apply_compression(request(vec![by_id]));
        assert_eq!(result.blocks, [top], "{result:?}");
        let updated = named.block(top).unwrap();
        assert_eq!(updated.topic.as_deref(), Some("revised"));
        assert_eq!(
            updated.summary,
            format!("{}\n\n{marker}\n- file:original", "x".repeat(100))
        );
        for rejected in [
            vec![range(m(2), m(5), 350)],
            vec![range(m(2), m(6), 2_500)],
            vec![range(m(2), m(5), 2_000), fresh.clone()],
            vec![fresh.clone(), range(m(2), m(5), 0)],
        ] {
            let result = s.apply_compression(request(rejected));
            assert!(!result.is_ok() && result.blocks.is_empty(), "{result:?}");
            assert_eq!(s.state.next_block, before.next_block);
            assert_eq!(s.state.next_run, before.next_run);
            assert_eq!(s.state.owners, before.owners);
            assert_eq!(s.status().compression_count, before.stats.compression_count);
            for i in [1, 2] {
                let block = &s.state.blocks[i];
                assert!(block.restored_inline && !block.active);
                assert_eq!(block.summary, before.blocks[i].summary);
            }
        }
        let mut mixed = s.fork();
        let new = mixed.apply_compression(request(vec![range(m(2), m(6), 100)]));
        assert_eq!(new.blocks, [BlockId::new(4).unwrap()]);
        let joined = mixed.block(new.blocks[0]).unwrap();
        assert_eq!(joined.direct, [msgs[5].id.clone()]);
        assert_eq!(joined.direct_blocks, [two]);
        assert_eq!(joined.compressed_tokens, 2_001 + 400);
        assert!(!mixed.block(two).unwrap().restored_inline);
        assert_eq!(mixed.block(top).unwrap().summary.len(), 300);
        assert!(
            mixed.block(top).unwrap().restored_inline,
            "T2 must not be demoted into T1"
        );
        let landed = s.apply_compression(request(vec![both, fresh]));
        assert_eq!(landed.blocks, [two, top, BlockId::new(4).unwrap()]);
        assert_eq!(landed.tokens_compressed, 2_001);
        assert_eq!(s.state.next_block, 5);
        assert_eq!(s.block(one).unwrap().summary.len(), 500);
        assert_eq!(s.block(top).unwrap().tier, Tier::T2);
        for i in [1, 2] {
            let block = &s.state.blocks[i];
            assert!(block.active && !block.restored_inline);
            assert_eq!(block.summary.len(), 100);
            assert_ne!(block.run, before.blocks[i].run);
            assert_eq!(block.effective, before.blocks[i].effective);
            assert_eq!(block.direct_blocks, before.blocks[i].direct_blocks);
            assert_eq!(block.compressed_tokens, before.blocks[i].compressed_tokens);
        }
    }

    #[test]
    fn explicit_merge_counts_a_restored_sibling_once() {
        let mut s = session();
        let messages = conversation(10, 2_000);
        let turn = |s: &mut Session| {
            s.process_turn(TurnInput {
                messages: &messages,
                token_count: 500,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        let range = |start, end| RequestedRange {
            start,
            end,
            topic: None,
            summary: "x".repeat(100),
        };
        turn(&mut s);
        let parts = s.apply_compression(CompressRequest {
            ranges: (2..=4)
                .map(|n| {
                    let m = Boundary::Message(MsgRef::new(n).unwrap());
                    range(m, m)
                })
                .collect(),
            now: 2,
            call_id: None,
        });
        let [a, b, c] = parts.blocks[..] else {
            panic!("{parts:?}")
        };
        s.decompress(&[b]);
        turn(&mut s);
        let merged = s.apply_compression(CompressRequest {
            ranges: vec![range(Boundary::Block(a), Boundary::Block(c))],
            now: 3,
            call_id: None,
        });
        assert_eq!(merged.tokens_compressed, 300);
        let parent = s.block(merged.blocks[0]).unwrap();
        assert!(parent.direct.is_empty());
        assert_eq!(parent.direct_blocks, [a, b, c]);
        assert!(!s.block(b).unwrap().restored_inline);
    }

    #[test]
    fn retrieve_returns_the_covering_summary() {
        let mut s = session();
        let msgs = conversation(6, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let _ = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(1).unwrap()),
                end: Boundary::Message(MsgRef::new(3).unwrap()),
                topic: Some("parser".into()),
                summary: "The user asked about the parser and the ref allocator.".into(),
            }],
            now: 2,
        });
        let hits = s.retrieve(&[MsgRef::new(2).unwrap()]);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].topic.as_deref(), Some("parser"));

        let found = s.search("allocator", 5);
        assert_eq!(found.len(), 1);
        assert!(s.search("nothing-like-this", 5).is_empty());
    }

    #[test]
    fn fork_is_independent() {
        let mut s = session();
        let msgs = conversation(4, 100);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 10,
            render: RenderStrategy::None,
            now: 1,
        });
        let forked = s.fork();
        assert_eq!(forked.status().refs_allocated, s.status().refs_allocated);
        let mut forked = forked;
        let _ = forked.process_turn(TurnInput {
            messages: &msgs,
            token_count: 10,
            render: RenderStrategy::None,
            now: 2,
        });
        assert_eq!(s.status().blocks, 0);
        assert_eq!(forked.status().blocks, 0);
    }

    // -- view ownership, stale blocks, derived tier -------------------------

    fn fold_first_two(s: &mut Session) -> Applied {
        s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(1).unwrap()),
                end: Boundary::Message(MsgRef::new(2).unwrap()),
                topic: None,
                summary: "The assistant answered both questions about alpha and beta in detail."
                    .into(),
            }],
            now: 2,
        })
    }

    #[test]
    fn coverage_regression_rolls_back_the_batch_unless_an_active_sibling_covers_the_id() {
        let mut s = session();
        let msgs = conversation(12, 2_000);
        let turn = |s: &mut Session| {
            s.process_turn(TurnInput {
                messages: &msgs,
                token_count: 500,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        turn(&mut s);
        let old = Boundary::Block(fold_first_two(&mut s).blocks[0]);
        let m = |n| Boundary::Message(MsgRef::new(n).unwrap());
        let range = |start, end| RequestedRange {
            start,
            end,
            topic: None,
            summary: "The user chose the storage layout and confirmed the migration plan.".into(),
        };
        let request = |ranges| CompressRequest {
            ranges,
            call_id: None,
            now: 2,
        };
        let second = s.apply_compression(request(vec![range(m(3), m(4))]));
        assert!(second.is_ok(), "{second:?}");
        turn(&mut s);
        s.state.nudge.baseline_tokens = 321;
        let before = s.state.clone();
        let batch = request(vec![range(m(5), m(6)), range(old, old)]);
        let corrupt = |s: &mut Session| {
            let pending = s.stage_compression(batch.clone());
            // TS #3322: lose just one inherited ID, without changing the count.
            assert_eq!(s.state.blocks.len(), 4);
            s.state.blocks[3].effective[1] = msgs[8].id.clone();
            s.commit_compression(pending)
        };
        let refused = corrupt(&mut s);
        assert!(refused.blocks.is_empty() && !refused.partial, "{refused:?}");
        assert_eq!(refused.errors[0].kind.code(), "coverage_regression");
        assert_eq!(refused.tokens_compressed, 0);
        assert_eq!(s.state.blocks.len(), 2);
        assert_eq!(s.state.covered_ids(), before.covered_ids());
        assert_eq!(s.state.owners, before.owners);
        assert_eq!(s.state.content_index, before.content_index);
        assert_eq!(s.state.next_block, before.next_block);
        assert_eq!(s.state.next_run, before.next_run);
        assert_eq!(s.state.nudge.baseline_tokens, 321);
        assert_eq!(s.state.stats.compression_count, 2);
        assert_eq!(
            s.state.pending_orphan_sweep_min_ref,
            before.pending_orphan_sweep_min_ref
        );

        s.state_mut().blocks[1].effective.push(msgs[1].id.clone());
        let accepted = corrupt(&mut s);
        assert!(accepted.is_ok(), "{accepted:?}");
        assert_eq!(accepted.blocks.len(), 2);
        assert!(before.covered_ids().is_subset(&s.state.covered_ids()));
    }

    #[test]
    fn a_block_whose_messages_are_gone_is_retired() {
        let mut s = session();
        let msgs = conversation(5, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        assert_eq!(fold_first_two(&mut s).blocks.len(), 1);

        // The host still carries the originals: the block stands in for them.
        let carried = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 3,
        });
        assert_eq!(s.status().active_blocks, 1);
        // The opening user message is pinned, so only msg-1 is replaced by the carrier.
        assert_eq!(carried.messages.len(), msgs.len(), "one folded, one carrier");

        // Now the host replaces the surface: nothing the block covers is left,
        // so it must not keep standing in for anything.
        let fresh: Vec<Message> = (0..4)
            .map(|i| {
                let role = if i % 2 == 0 { Role::User } else { Role::Assistant };
                Message::text(format!("new-{i}"), role, format!("{}{i}", "y".repeat(2_000)))
            })
            .collect();
        let replaced = s.process_turn(TurnInput {
            messages: &fresh,
            token_count: 500,
            render: RenderStrategy::None,
            now: 4,
        });
        assert_eq!(s.status().active_blocks, 0);
        assert_eq!(replaced.messages.len(), 4, "nothing dropped, no carrier");
    }

    #[test]
    fn compress_receipts_age_as_pairs_and_only_real_folds_sweep_the_suffix() {
        let mut s = session();
        let mut messages = Vec::new();
        for (id, name, result) in [
            ("before", "compress", "[Compression FAILED: bad ref]"),
            ("aged", "compress", "[Compressed one range]"),
            ("alias", "acp_compress", "[compress refused: bad args]"),
            ("noop", "compress", "No range was folded."),
            ("recent", "compress", "Folded 1 range(s): b1."),
            ("partial", "compress", "[Compressed some ranges]"),
            ("refused", "compress", "[Compression refused: bad span]"),
        ] {
            messages.push(Message::tool_call(
                format!("c-{id}"),
                name,
                id,
                "x".repeat(6000),
            ));
            messages.push(Message::tool_result(format!("r-{id}"), name, id, result));
        }
        messages.extend(conversation(6, 2_000));
        let turn = |s: &mut Session, messages: &[Message]| {
            s.process_turn(TurnInput {
                messages,
                token_count: 500,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        let first = turn(&mut s, &messages);
        assert_eq!(first.messages, messages);
        for msg in &messages {
            if let Some(id) = msg.content.tool_call_id() {
                let r = s.state.refs.ref_of(&msg.id).unwrap();
                let keep = matches!(id, "recent" | "partial");
                assert_eq!(s.state.protected_refs.contains(&r), keep, "{id}");
            }
        }
        assert!(first.ranges.iter().any(|r| r.start.index() == 1));
        let m = |i| Boundary::Message(MsgRef::new(i).unwrap());
        let folded = s.apply_compression(CompressRequest {
            ranges: vec![RequestedRange {
                start: m(3),
                end: m(6),
                topic: None,
                summary: "a".repeat(100),
            }],
            now: 2,
            call_id: Some("recent".into()),
        });
        assert_eq!(s.block(folded.blocks[0]).unwrap().direct.len(), 4);
        messages.push(Message::tool_call("pending", "compress", "pending", "{}"));
        let next = turn(&mut s, &messages);
        let visible: Vec<_> = next
            .messages
            .iter()
            .filter_map(|m| m.content.tool_call_id())
            .collect();
        assert_eq!(
            visible,
            ["before", "before", "recent", "recent", "partial", "partial", "pending"]
        );
        assert_eq!(turn(&mut s, &messages).messages, next.messages);
    }

    #[test]
    fn folding_a_block_yields_the_next_tier_up() {
        let mut s = session();
        let msgs = conversation(5, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let first = fold_first_two(&mut s);
        let block = first.blocks[0];
        assert_eq!(s.state().blocks[0].tier, Tier::T1);

        s.state.pending_orphan_sweep_min_ref = None;
        // Folding the block itself is the tier above what it absorbs.
        let applied = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Block(block),
                end: Boundary::Block(block),
                topic: Some("rolling".into()),
                summary: "both questions and both answers, condensed once more.".into(),
            }],
            now: 5,
        });
        assert_eq!(applied.blocks.len(), 1);
        let promoted = s.state().blocks.last().unwrap();
        assert_eq!(promoted.tier, Tier::T2);
        assert_eq!(s.state.pending_orphan_sweep_min_ref, Some(1));
    }

    #[test]
    fn host_view_mode_leaves_the_transcript_to_the_host() {
        let mut s = session().with_view_mode(ViewMode::Host);
        let msgs = conversation(4, 2_000);
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        assert_eq!(fold_first_two(&mut s).blocks.len(), 1);

        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 3,
        });
        assert_eq!(turn.messages.len(), 4, "the host does the surgery, not us");
        assert_eq!(s.status().active_blocks, 1, "but the block is still reported");
    }

    #[test]
    fn existing_refs_stay_stable_but_cannot_fold_the_latest_tool_pair() {
        let mut s = session();
        let messages = [
            Message::tool_call("c1", "todo_list", "1", "{}"),
            Message::tool_result("r1", "", "1", "old snapshot".repeat(600)),
            Message::tool_call("c2", "todo_list", "2", "{}"),
            Message::tool_result("r2", "", "2", "latest snapshot".repeat(600)),
        ];
        let turn = |s: &mut Session| {
            s.process_turn(TurnInput {
                messages: &messages,
                token_count: 20_000,
                render: RenderStrategy::None,
                now: 1,
            })
        };
        turn(&mut s);
        s.config.preserve_recent_messages = 0;
        s.config.preserve_recent_tokens = 0;
        s.config.protected_latest_tools = vec!["todo_*".into()];
        let ranges = turn(&mut s).ranges;
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].end.index(), 2);
        assert_eq!(s.state.refs.ref_of(&messages[3].id).unwrap().index(), 4);
        let applied = s.apply_compression(CompressRequest {
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(1).unwrap()),
                end: Boundary::Message(MsgRef::new(4).unwrap()),
                topic: None,
                summary: "The original task list was superseded by the latest snapshot.".into(),
            }],
            call_id: None,
            now: 2,
        });
        assert_eq!(
            s.block(applied.blocks[0]).unwrap().effective,
            [messages[0].id.clone(), messages[1].id.clone()]
        );
    }

    #[test]
    fn virtual_updates_and_summaries_do_not_replace_the_last_user_anchor() {
        struct Host;
        impl Policy for Host {
            fn message_path<'a>(&self, m: &'a Message) -> Option<&'a str> {
                m.content.body().filter(|s| s.starts_with("durable/"))
            }
        }
        let messages = [
            Message::text("ask", Role::User, "keep this request"),
            Message::text("old", Role::User, "durable/tasks"),
            Message::text("new", Role::User, "durable/tasks"),
            Message::text(
                "summary",
                Role::User,
                "[Compressed conversation section] old work",
            ),
            Message::text("end", Role::Assistant, "latest"),
        ];
        for recent in [0, 1] {
            let mut cfg = Config::new(32_000);
            cfg.protected_latest_tools = vec!["durable/*".into()];
            cfg.preserve_recent_messages = recent;
            cfg.preserve_recent_tokens = 0;
            let mut s = Session::new(cfg).with_policy(Host);
            s.process_turn(TurnInput {
                messages: &messages,
                token_count: 100,
                render: RenderStrategy::None,
                now: 1,
            });
            assert!(s.state.refs.is_blocked(&messages[2].id));
            let protected = |i: usize| {
                s.state.protected_refs.contains(&s.state.refs.ref_of(&messages[i].id).unwrap())
            };
            assert_eq!(protected(0), recent > 0);
            assert!(!protected(1));
            assert_eq!(protected(4), recent > 0);
        }
    }

    #[test]
    fn fresh_tool_exceptions_leave_both_recent_budgets_for_work() {
        for (name, count, tokens) in [
            ("Read", 1, 0),
            ("BASH", 0, 5_000),
            ("decompress", 3, 5_000),
            ("search_context", 3, 5_000),
        ] {
            let mut cfg = Config::new(100_000);
            cfg.preserve_recent_messages = count;
            cfg.preserve_recent_tokens = tokens;
            let mut s = Session::new(cfg).with_estimator(CharsAsTokens);
            let messages = [
                Message::text("ask", Role::User, "investigate this failure"),
                Message::text("work", Role::Assistant, "w".repeat(6_000)),
                Message::tool_call("call", name, "a", "{}"),
                Message::tool_result("result", name, "a", "r".repeat(6_000)),
            ];
            let turn = s.process_turn(TurnInput {
                messages: &messages,
                token_count: 12_100,
                render: RenderStrategy::None,
                now: 1,
            });
            assert_eq!(turn.messages, messages);
            assert_eq!(turn.ranges.len(), 1, "{name}");
            let r = &turn.ranges[0];
            assert_eq!((r.start.index(), r.end.index()), (3, 4));
            let applied = s.apply_compression(CompressRequest {
                ranges: vec![RequestedRange {
                    start: Boundary::Message(r.start),
                    end: Boundary::Message(r.end),
                    topic: None,
                    summary: "The failing test uses an outdated configuration fixture.".into(),
                }],
                call_id: None,
                now: 2,
            });
            assert_eq!(applied.blocks.len(), 1, "{applied:?}");
            assert_eq!(s.block(applied.blocks[0]).unwrap().direct.len(), 2);
        }
    }

    #[test]
    fn protected_tail_skips_kernel_tools_and_includes_paired_calls() {
        let mut cfg = Config::new(200_000);
        cfg.preserve_recent_messages = 1;
        cfg.preserve_recent_tokens = 4;
        cfg.preserve_recent_tools.push("read".into());
        let mut s = Session::new(cfg).with_estimator(CharsAsTokens);
        let messages = [
            Message::text("ask", Role::User, "look up the answer"),
            Message::text("old", Role::Assistant, "earlier"),
            Message::tool_call("call", "read", "a", "{}"),
            Message::tool_result("result", "read", "a", "abc"),
            Message::tool_call("fold", "compress", "b", "{}"),
            Message::tool_result("receipt", "compress", "b", "applied"),
            Message::text("end", Role::Assistant, "x"),
        ];
        s.process_turn(TurnInput {
            messages: &messages, token_count: 100, render: RenderStrategy::None, now: 1,
        });
        let mut refs: Vec<_> = s.state().protected_refs.iter().map(|r| r.index()).collect();
        refs.sort_unstable();
        assert_eq!(refs, [1, 3, 4, 5, 6, 7]);
    }

    // -- boundary widening --------------------------------------------------

    /// A model counts messages, not pairs. Naming the result without the call is
    /// the most natural mistake in the world, and folding it verbatim would emit a
    /// request every provider rejects.
    #[test]
    fn a_range_starting_on_a_result_widens_back_to_its_call() {
        let mut s = session();
        let msgs = tool_conversation();
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });

        // m00003 is the result; m00002 is the call that produced it.
        let applied = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(3).unwrap()),
                end: Boundary::Message(MsgRef::new(3).unwrap()),
                topic: Some("search".into()),
                summary: "The assistant searched the tree and the search returned two files.".into(),
            }],
            now: 2,
        });
        assert!(applied.is_ok(), "{:?}", applied.errors);
        let block = s.block(applied.blocks[0]).expect("the block exists");
        assert_eq!(block.direct.len(), 2, "call and result travel together");
        assert_eq!(block.direct[0].as_str(), "c0");
        assert_eq!(block.direct[1].as_str(), "r0");
        assert_eq!(
            block.span,
            Some((
                Boundary::Message(MsgRef::new(2).unwrap()),
                Boundary::Message(MsgRef::new(3).unwrap())
            )),
            "the block records the span it actually folded, not the one requested"
        );
    }

    #[test]
    fn a_range_ending_on_a_call_widens_forward_to_its_result() {
        let mut s = session();
        let msgs = tool_conversation();
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });

        let applied = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(2).unwrap()),
                end: Boundary::Message(MsgRef::new(2).unwrap()),
                topic: Some("search".into()),
                summary: "The assistant searched the tree and the search returned two files.".into(),
            }],
            now: 2,
        });
        assert!(applied.is_ok(), "{:?}", applied.errors);
        let block = s.block(applied.blocks[0]).expect("the block exists");
        assert_eq!(block.direct.len(), 2);
        assert_eq!(block.direct[1].as_str(), "r0");
    }

    /// The widened view must still be a legal request: neither half is left
    /// dangling.
    #[test]
    fn a_widened_fold_leaves_no_orphan_behind() {
        let mut s = session();
        let msgs = tool_conversation();
        let _ = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 1,
        });
        let _ = s.apply_compression(CompressRequest {
            call_id: None,
            ranges: vec![RequestedRange {
                start: Boundary::Message(MsgRef::new(3).unwrap()),
                end: Boundary::Message(MsgRef::new(3).unwrap()),
                topic: Some("search".into()),
                summary: "The assistant searched the tree and the search returned two files.".into(),
            }],
            now: 2,
        });

        let turn = s.process_turn(TurnInput {
            messages: &msgs,
            token_count: 500,
            render: RenderStrategy::None,
            now: 3,
        });
        let ids: Vec<&str> = turn.messages.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["u0", "acp_summary_b1", "a0", "u1", "a1"]);
        assert!(turn.warnings.is_empty(), "{:?}", turn.warnings);
    }

    fn tool_conversation() -> Vec<Message> {
        vec![
            Message::text("u0", Role::User, "go look for the parser"),
            Message::tool_call("c0", "grep", "call-1", "{\"q\":\"parser\"}"),
            Message::tool_result(
                "r0",
                "grep",
                "call-1",
                "src/parser.rs:1: pub mod parser;\ntests/parser.rs:4: use crate::parser;\ntests/parser.rs:14: let tree = parser::parse(input);",
            ),
            Message::text("a0", Role::Assistant, "found it"),
            Message::text("u1", Role::User, "show the parser"),
            Message::text("a1", Role::Assistant, "parser code. ".repeat(500)),
        ]
    }
}
