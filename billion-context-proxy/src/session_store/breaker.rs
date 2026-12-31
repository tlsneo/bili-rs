//! The breaker changes advice, never permission to execute a fold.
use super::*;

const THRESHOLD: u32 = 3;
const QUIET_MS: u64 = 10 * 60 * 1000;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Breaker {
    failures: u32,
    last_at: Timestamp,
    rescued: bool,
    rewritten: bool,
}

impl Breaker {
    fn active_count(&self, now: Timestamp) -> u32 {
        if now.saturating_sub(self.last_at) > QUIET_MS {
            0
        } else {
            self.failures
        }
    }

    pub(super) fn armed(&self, now: Timestamp) -> bool {
        self.active_count(now) >= THRESHOLD
    }

    pub(super) fn next_failure_arms(&self, now: Timestamp) -> bool {
        self.active_count(now) >= THRESHOLD - 1
    }

    pub(super) fn failed(&mut self, now: Timestamp, reason: Option<&str>, text: &mut String) {
        if self.active_count(now) == 0 {
            *self = Self::default();
        }
        self.last_at = now;
        self.failures = self.failures.saturating_add(1);
        let n = self.failures;
        if reason == Some("substrate-destruction") {
            self.rewritten = true;
            text.push_str(
                " [cause: substrate-destruction — the previous folded history was replaced.]",
            );
        }
        if n < THRESHOLD {
            return;
        }
        if n > THRESHOLD && reason.is_none() {
            *text = format!(
                "[Compression refused: this call carried no usable ranges and the compress circuit breaker is still armed ({n} consecutive failures). Format reminder: 'content' is ONE string holding every range — each block starts with its 'mNNNNN–mNNNNN optional topic' header line followed by its summary markdown. The breaker disarms on one substantial fold (a trivial one that saves almost nothing does not count) or 10 minutes without a failing call. Continue your task without compressing.]"
            );
        } else if self.rewritten {
            text.push_str(&format!(" [COMPRESS CIRCUIT BREAKER: {n} consecutive compress failures in this session — the fold substrate was destroyed by an out-of-band history rewrite. STOP calling compress now: do not try other ranges and do not re-issue any previous ones. There is exactly ONE recovery step: run acp_status once, then compress ONLY a range it currently reports as compressible. If none are listed, continue your task without compressing.]"));
        } else if n == THRESHOLD {
            text.push_str(&format!(" [COMPRESS CIRCUIT BREAKER: {n} consecutive compress failures in this session — every attempt has failed and further attempts will keep failing. STOP calling compress now: do not try other ranges, do not re-issue any previous range, and do not poll acp_status. Continue your actual task without compressing — compression happens again only when there is genuinely new content to fold.]"));
        } else {
            *text = format!(
                "[Compression refused: the compress circuit breaker is still armed ({n} consecutive failures) and this range folded nothing. Do not re-issue any previously refused range. If an emergency nudge has named a larger compressible range, fold that one instead: one substantial fold clears the breaker (a trivial one that saves almost nothing does not count) or 10 minutes without a failing call disarm it. Otherwise continue your task without compressing.]"
            );
        }
    }

    pub(super) fn folded(&mut self, session: &Session, applied: &billion_context::Applied) {
        if self.failures == 0 {
            return;
        }
        // The kernel appends one block per accepted range. Count the final summaries, including carried user turns.
        let summaries = session
            .state()
            .blocks
            .iter()
            .rev()
            .take(applied.blocks.len())
            .map(|block| crate::prune::estimate_tokens(&block.summary))
            .fold(0u32, u32::saturating_add);
        if applied.tokens_compressed.saturating_sub(summaries) >= 500 {
            *self = Self::default();
        }
    }

    // Called only after the kernel and delivery deduplication both picked this nudge.
    pub(super) fn nudge(&mut self, now: Timestamp, mut text: String) -> Option<String> {
        if self.armed(now) {
            if self.rewritten || self.rescued {
                return None;
            }
            self.rescued = true;
            text.push_str(" [BREAKER RESCUE: the compress circuit breaker is still armed from earlier failures. This nudge overrides its STOP order for ONE call: compress one of the ranges it names. One substantial fold clears the breaker (a trivial one that saves almost nothing does not count); if that call fails, stop compressing and continue your task.]");
        }
        Some(text)
    }

    pub(super) fn status(&self, now: Timestamp, text: &mut String) {
        if self.armed(now) {
            text.push_str(&format!("\n\nCOMPRESS CIRCUIT BREAKER: ARMED — consecutiveFailures: {} / {THRESHOLD}. Disarms on one fold saving at least 500 net tokens or 10 min without further failures. ", self.failures));
            text.push_str(if self.rewritten {
                "History rewrite (substrate-destruction): compress ONLY a range listed above. If none are listed, continue the task."
            } else {
                "The ranges above are for reference. Do not retry now; continue the task."
            });
        }
    }
}

impl Entry {
    pub(super) fn missing_fold_view(&self, ranges: &[RequestedRange]) -> bool {
        let state = self.session.state();
        self.last_messages.is_empty() && ranges.iter().any(|range| {
            [range.start, range.end].into_iter().any(|boundary| {
                matches!(boundary, Boundary::Message(r) if state.refs.raw_of(r).is_some_and(|id| !state.is_covered(id)))
            })
        })
    }

    // Pi resends the authoritative branch, but a position shift alone can rekey every ID.
    pub(super) fn pi_folds_replaced(&self, messages: &[Message]) -> bool {
        const MIN_MISSING: usize = 10;
        if self.protocol != "pi" || messages.is_empty() {
            return false;
        }
        let covered = self.session.state().covered_ids();
        if covered.len() < MIN_MISSING || messages.iter().any(|m| covered.contains(&m.id)) {
            return false;
        }
        let mut count = 0;
        let mut originals = HashSet::new();
        for row in &self.history.rows {
            if !matches!(row.message.content, Content::Reasoning(_))
                && covered.contains(&row.message.id)
            {
                originals.insert(row.fingerprint);
                count += 1;
            }
        }
        count >= MIN_MISSING
            && !messages
                .iter()
                .any(|m| originals.contains(&m.fingerprint()))
    }

    pub(super) fn lost_pi_anchor(&self, errors: &[billion_context::RangeError]) -> bool {
        if self.pi_rewrite_before == 0 {
            return false;
        }
        let state = self.session.state();
        errors.iter().any(|error| {
            error.kind == RangeErrorKind::Consumed
                && [&error.start, &error.end]
                    .into_iter()
                    .filter_map(|s| MsgRef::parse(s))
                    .filter(|r| r.index() < self.pi_rewrite_before)
                    .filter_map(|r| state.refs.raw_of(r))
                    .any(|id| {
                        !state.is_covered(id) && !self.last_messages.iter().any(|m| &m.id == id)
                    })
        })
    }
}

#[test]
fn quiet_time_runs_from_the_last_failure_and_renews_the_rescue() {
    let mut breaker = Breaker::default();
    for now in [1, 2, 3] {
        breaker.failed(now, None, &mut String::new());
    }
    assert!(breaker.nudge(3, String::new()).is_some());
    breaker.failed(QUIET_MS + 3, None, &mut String::new());
    assert!(breaker.nudge(QUIET_MS + 4, String::new()).is_none());
    assert!(breaker.armed(2 * QUIET_MS + 3));
    assert!(!breaker.armed(2 * QUIET_MS + 4));
    for now in [4, 5, 6] {
        breaker.failed(2 * QUIET_MS + now, None, &mut String::new());
    }
    assert_eq!(breaker.failures, 3);
    assert!(
        breaker
            .nudge(2 * QUIET_MS + 6, String::new())
            .unwrap()
            .contains("BREAKER RESCUE")
    );
}
