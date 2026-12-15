//! Event recording hooks and the shared pool checkout timing boundary.
use super::*;
use std::future::Future;

/// Records exactly once, including when the acquisition future is cancelled.
/// Its lifetime ends before SQL or BEGIN, so only checkout is measured.
struct PoolAcquireObservation<'a> {
    metrics: &'a Metrics,
    started: tokio::time::Instant,
    outcome: Outcome,
}

impl Drop for PoolAcquireObservation<'_> {
    fn drop(&mut self) {
        self.metrics
            .observe_pool_acquire(self.outcome, self.started.elapsed());
    }
}

/// The shared ledger/collector checkout boundary. Tokio's monotonic clock
/// measures real elapsed time normally and controlled time in a paused runtime.
/// Neither the guard nor its clock is read before first poll or without metrics.
pub(crate) async fn time_pool_acquire<T>(
    metrics: Option<&Metrics>,
    acquire: impl Future<Output = sqlx::Result<T>>,
) -> sqlx::Result<T> {
    let mut observation = metrics.map(|metrics| PoolAcquireObservation {
        metrics,
        started: tokio::time::Instant::now(),
        outcome: Outcome::Failure,
    });
    let result = acquire.await;
    if let Some(observation) = &mut observation {
        observation.outcome = if result.is_ok() {
            Outcome::Success
        } else {
            Outcome::Failure
        };
    }
    result
}

/// At most one log line about failed authorizations per this interval, the
/// interval of the busy refusals' line and of a Stratum listener's failed
/// accepts (#933).
pub const AUTHORIZE_FAILURE_REPORT_INTERVAL: Duration = Duration::from_secs(10);
/// The failed-authorization log line, one text for every line so they can be
/// found and summed together.
pub const AUTHORIZE_FAILURE_LINE: &str = "mining.authorize failed: payout address validation did not complete; failed counts the failures since the previous line, split by reason";

/// Failed authorizations one line reports, indexed by
/// [`AuthorizeFailureReason`].
pub(super) type AuthorizeFailureCounts = [u64; AuthorizeFailureReason::ALL.len()];

/// The log's account of failed authorizations (#933), by the scheme of the
/// busy refusals' (`coordinator::payout_identity::BusyReport`): at most one
/// line per [`AUTHORIZE_FAILURE_REPORT_INTERVAL`], each counting the
/// failures since the previous line, its own included, by reason. A failure
/// writes the line when one is due; otherwise a flush writes it once the
/// interval has passed.
#[derive(Debug, Default)]
pub(super) struct AuthorizeFailureReport {
    /// When the last line was logged.
    reported_at: Option<tokio::time::Instant>,
    /// Failures no line has reported yet.
    unreported: AuthorizeFailureCounts,
    /// Whether a flush is waiting to report them.
    flushing: bool,
}

/// What a failure asks of the log.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum AuthorizeFailureLine {
    /// Write a line now for these failures, this one included.
    Now(AuthorizeFailureCounts),
    /// Not due: start the flush that reports this failure.
    Flush,
    /// Not due, and a flush already waits to report it.
    Pending,
}

/// What a flush does next.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum AuthorizeFailureFlush {
    /// Write a line for these failures; the flush ends.
    Line(AuthorizeFailureCounts),
    /// Nothing left to report; the flush ends.
    Done,
    /// Wait until a line is due.
    Until(tokio::time::Instant),
}

impl AuthorizeFailureReport {
    /// One failure at `now`.
    pub(super) fn failed(
        &mut self,
        reason: AuthorizeFailureReason,
        now: tokio::time::Instant,
    ) -> AuthorizeFailureLine {
        self.unreported[reason as usize] += 1;
        if self.due(now) {
            AuthorizeFailureLine::Now(self.reported(now))
        } else if std::mem::replace(&mut self.flushing, true) {
            AuthorizeFailureLine::Pending
        } else {
            AuthorizeFailureLine::Flush
        }
    }

    /// The flush's next step at `now`. It ends only when nothing is left
    /// unreported, so every failure is reported at most one interval after
    /// the line before it.
    pub(super) fn flush(&mut self, now: tokio::time::Instant) -> AuthorizeFailureFlush {
        if self.unreported.iter().all(|count| *count == 0) {
            self.flushing = false;
            return AuthorizeFailureFlush::Done;
        }
        match self
            .reported_at
            .map(|at| at + AUTHORIZE_FAILURE_REPORT_INTERVAL)
        {
            Some(due) if now < due => AuthorizeFailureFlush::Until(due),
            _ => {
                self.flushing = false;
                AuthorizeFailureFlush::Line(self.reported(now))
            }
        }
    }

    /// No flush could be started: the next failure that finds a line due
    /// reports these with it.
    fn flush_abandoned(&mut self) {
        self.flushing = false;
    }

    fn due(&self, now: tokio::time::Instant) -> bool {
        self.reported_at
            .is_none_or(|at| now.saturating_duration_since(at) >= AUTHORIZE_FAILURE_REPORT_INTERVAL)
    }

    fn reported(&mut self, now: tokio::time::Instant) -> AuthorizeFailureCounts {
        self.reported_at = Some(now);
        std::mem::take(&mut self.unreported)
    }
}

fn authorize_failure_report(
    report: &Mutex<AuthorizeFailureReport>,
) -> std::sync::MutexGuard<'_, AuthorizeFailureReport> {
    report.lock().unwrap_or_else(|e| e.into_inner())
}

/// One line for `failed`; neither a username nor an address is in it.
fn log_authorize_failures(failed: AuthorizeFailureCounts) {
    let count = |reason: AuthorizeFailureReason| failed[reason as usize];
    tracing::warn!(
        failed = failed.iter().sum::<u64>(),
        node_unavailable = count(AuthorizeFailureReason::NodeUnavailable),
        node_answer_invalid = count(AuthorizeFailureReason::NodeAnswerInvalid),
        session_deadline = count(AuthorizeFailureReason::SessionDeadline),
        "{AUTHORIZE_FAILURE_LINE}"
    );
}

#[cfg(test)]
mod tests;

impl Metrics {
    pub(crate) fn record_ctv_tip_refresh_yield(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(Family::CtvTipRefreshYields, Labels::Empty);
    }

    pub(crate) fn observe_ctv_chunk(&self, elapsed: Duration) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        registry.observe(Family::CtvChunkRows, Labels::Empty, 1.);
        registry.observe(
            Family::CtvChunkSeconds,
            Labels::Empty,
            elapsed.as_secs_f64(),
        );
    }
    pub fn observe_share_ack(&self, result: AckResult, elapsed: Duration) {
        self.record_share_ack(result, elapsed, None);
    }
    /// [`Self::observe_share_ack`] for a submission whose complete frame
    /// arrived at `received_at`, which also records it in the landing-window
    /// family when it arrived within one (#602). Outside a window that costs
    /// one atomic load; the clock is read once, for the elapsed time.
    pub fn observe_share_ack_received(&self, result: AckResult, received_at: tokio::time::Instant) {
        self.record_share_ack(result, received_at.elapsed(), Some(received_at));
    }
    /// The one share-ACK recording path: every ACK in `share_ack_seconds`,
    /// and an ACK whose arrival a landing window admits in that family too.
    fn record_share_ack(
        &self,
        result: AckResult,
        elapsed: Duration,
        received_at: Option<tokio::time::Instant>,
    ) {
        let landing = received_at.filter(|at| self.landing_acks.admits(*at));
        {
            let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let labels = Labels::One(("result", result.as_str()));
            if landing.is_some() {
                registry.observe(
                    Family::ShareAckLandingWindow,
                    labels.clone(),
                    elapsed.as_secs_f64(),
                );
            }
            registry.observe(Family::ShareAck, labels, elapsed.as_secs_f64());
        }
        if let Some(received_at) = landing {
            self.landing_acks.record(received_at, elapsed);
        }
    }
    /// #621: a Stratum request waited `elapsed`, from its complete frame, for
    /// its session's own job delivery in flight to end.
    pub fn observe_request_delivery_wait(&self, elapsed: Duration) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(
                Family::RequestDeliveryWait,
                Labels::Empty,
                elapsed.as_secs_f64(),
            );
    }
    /// Record stale-grace credit only after durable acceptance.
    pub fn record_grace_credit(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(Family::Grace, Labels::Empty);
    }
    /// Record a share accepted after its commit deadline, once the ledger
    /// confirmed the in-flight commit.
    pub fn record_late_confirmation(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(Family::LateConfirmed, vec![]);
    }
    /// Record one offered candidate settled as a proven orphan (#415), once
    /// the ledger committed the terminal disposition. Attributed to the
    /// settlement event, never to an observation that failed to settle.
    /// #478: one offer decision for a pending block on the current tip whose
    /// payout revision was superseded.
    pub fn record_capture_decision(&self, decision: CaptureDecision) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::CaptureOfferDecisions,
                Labels::One(("decision", decision.as_str())),
            );
    }
    /// #574: one block-bearing submission answered at its acknowledgement cap.
    pub fn record_block_ack_capped(&self, path: BlockAckPath) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(Family::BlockAckCapped, Labels::One(("path", path.as_str())));
    }
    /// #932: one found block that ended with nothing recorded, so that
    /// nothing will offer it, by why it stopped.
    pub fn record_found_block_not_recorded(&self, stopped: FoundBlockStop) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::FoundBlocksNotRecorded,
                Labels::One(("stopped", stopped.as_str())),
            );
    }
    /// #529: one found block's standby flush wait, ended just before its offer.
    /// #630: a post-offer write's payout-revision race, retried in place or
    /// with its retry budget spent.
    pub fn record_post_offer_revision_race(
        &self,
        phase: RevisionRacePhase,
        outcome: RevisionRaceOutcome,
    ) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::PostOfferRevisionRaces,
                Labels::Two(("phase", phase.as_str()), ("outcome", outcome.as_str())),
            );
    }
    pub fn record_offer_standby_wait(&self, outcome: StandbyWaitOutcome) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::OfferStandbyWaits,
                Labels::One(("outcome", outcome.as_str())),
            );
    }
    /// #478: one committed divergent confirmation (a landed block's rows
    /// started to count on balances other than its as-issued ones) and the
    /// debt it created.
    pub fn record_divergent_landing(&self, overpay_sats: u64) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        registry.increment(Family::DivergentLandings, vec![]);
        registry.add(Family::DivergentOverpay, vec![], overpay_sats as f64);
    }
    /// The pool's total carry-forward debt, read from the canonical balances
    /// after a balance change or a full refresh this process committed.
    pub fn record_carry_forward_debt(&self, pool_debt_sats: u64) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).set(
            Family::CarryForwardDebt,
            vec![],
            pool_debt_sats as f64,
        );
    }
    /// Dual writer: the carry owner guard's current state, every state's
    /// sample at once, and whether it needs an operator.
    pub fn record_carry_owner_state(&self, current: CarryOwnerState, alert: bool) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for state in CarryOwnerState::ALL {
            registry.set(
                Family::CarryOwnerState,
                Labels::One(("state", state.as_str())),
                f64::from(u8::from(*state == current)),
            );
        }
        registry.set(
            Family::CarryOwnerAlert,
            Labels::Empty,
            f64::from(u8::from(alert)),
        );
    }
    /// Dual writer: one live read of the peer's node-role journal.
    pub fn record_carry_owner_peer_check(&self, result: PeerCheckResult) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::CarryOwnerPeerChecks,
                Labels::One(("result", result.as_str())),
            );
    }
    pub fn record_candidate_orphaned(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(Family::CandidatesOrphaned, vec![]);
    }
    pub fn record_rejection(&self, reason: RejectReason) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        registry.increment(
            Family::Rejections,
            Labels::One(("reason_id", reason.as_str())),
        );
        let aggregate = match reason {
            RejectReason::StaleJob | RejectReason::UnknownJob => Some(Family::Stale),
            RejectReason::DuplicateShare => Some(Family::Duplicate),
            RejectReason::LowDifficulty => Some(Family::LowDifficulty),
            _ => None,
        };
        if let Some(family) = aggregate {
            registry.increment(family, Labels::Empty);
        }
    }
    /// Exactly once, at the branch that refused admission under a configured
    /// limit or the payout address validation bound (#933), or ended a
    /// session for exceeding a per-session budget.
    pub fn record_connection_refusal(&self, reason: ConnectionRefusalReason) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::ConnectionRefusals,
                Labels::One(("reason", reason.as_str())),
            );
    }
    /// Exactly once per `accept()` failure a Stratum listener rides out
    /// (#933), whether or not a log line reports it; never one that stops it.
    pub fn record_stratum_accept_failure(&self, kind: AcceptFailureKind) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(Family::AcceptFailures, Labels::One(("kind", kind.as_str())));
    }
    /// Exactly once per `mining.authorize` answered because its payout
    /// address validation did not complete (#933), at the branch that makes
    /// that answer, which this neither changes nor delays. A WARN reports
    /// these at most once per [`AUTHORIZE_FAILURE_REPORT_INTERVAL`], each line
    /// counting the failures since the previous one, by reason, so the lines
    /// add up to the counter. A failure that finds no line due leaves a task
    /// to write it once one is, so the last of a run is not left unlogged
    /// until another failure comes.
    pub fn record_stratum_authorize_failure(&self, reason: AuthorizeFailureReason) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::AuthorizeFailures,
                Labels::One(("reason", reason.as_str())),
            );
        let line = authorize_failure_report(&self.authorize_failures)
            .failed(reason, tokio::time::Instant::now());
        match line {
            AuthorizeFailureLine::Now(failed) => log_authorize_failures(failed),
            AuthorizeFailureLine::Flush => {
                let report = self.authorize_failures.clone();
                let flush = async move {
                    loop {
                        let step =
                            authorize_failure_report(&report).flush(tokio::time::Instant::now());
                        match step {
                            AuthorizeFailureFlush::Line(failed) => {
                                return log_authorize_failures(failed)
                            }
                            AuthorizeFailureFlush::Done => return,
                            AuthorizeFailureFlush::Until(due) => {
                                tokio::time::sleep_until(due).await
                            }
                        }
                    }
                };
                match tokio::runtime::Handle::try_current() {
                    Ok(runtime) => {
                        runtime.spawn(
                            tracing::instrument::WithSubscriber::with_current_subscriber(flush),
                        );
                    }
                    // No runtime to wait in: the next failure due writes the
                    // line, these failures included.
                    Err(_) => authorize_failure_report(&self.authorize_failures).flush_abandoned(),
                }
            }
            AuthorizeFailureLine::Pending => {}
        }
    }
    /// Exactly once per difficulty hint a session offered its listener's
    /// writer, when the hint's fate is known (#856); `count` hints at once
    /// when a stopping writer abandons its queue.
    pub fn record_difficulty_hints(&self, outcome: DifficultyHintOutcome, count: u64) {
        if count == 0 {
            return;
        }
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).add(
            Family::DifficultyHints,
            Labels::One(("outcome", outcome.as_str())),
            count as f64,
        );
    }
    /// The configured global ceiling, never the permits left after admissions.
    pub fn set_stratum_connection_limit(&self, limit: usize) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).set(
            Family::ConnectionLimit,
            Labels::Empty,
            limit as f64,
        );
    }
    /// Exactly once per readiness attempt, whatever its outcome, recording only
    /// values that attempt fetched: observation adds no RPC call. Peers and the
    /// IBD flag go to -1 when this attempt did not learn them, so a failed or
    /// short-circuited observation never leaves a stale reading in place.
    pub fn record_node_observation(&self, observation: NodeObservation) {
        // Registry first, then the observation state: `render` takes them in
        // that order, and taking them the other way here deadlocks a scrape
        // that races an observation. The ordering check below still runs
        // under the observation guard, and the publish happens before either
        // lock is released, so two attempts cannot pass the check and then
        // write out of order.
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut node = self.node.lock().unwrap_or_else(|e| e.into_inner());
        // The age asks when the node last answered, not which attempt owns the
        // published pair, so a superseded attempt still contributes its answer.
        if let Some((_, answered)) = observation.chain {
            node.answered = node.answered.max(Some(answered));
        }
        // A slower older attempt landing late must not roll back a newer one.
        if node
            .observed
            .is_some_and(|observed| observed > observation.started)
        {
            return;
        }
        node.observed = Some(observation.started);
        registry.set(
            Family::NodePeers,
            Labels::Empty,
            observation.peers.map_or(-1., |peers| peers as f64),
        );
        registry.set(
            Family::NodeIbd,
            Labels::Empty,
            observation
                .chain
                .map_or(-1., |(ibd, _)| f64::from(u8::from(ibd))),
        );
        drop(node);
    }
    /// Once the rollup loop starts, so its lag reads unknown rather than absent
    /// while it waits for a first caught-up pass.
    pub fn start_hashrate_rollup(&self) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).set(
            Family::RollupLag,
            Labels::Empty,
            -1.,
        );
    }
    /// Once per committed rollup pass. Only a caught-up pass moves the stamp: a
    /// pass that lost the watermark race, or stopped at its batch bound, left
    /// unfolded shares behind and proves nothing about this frontend's lag.
    pub fn record_hashrate_rollup_pass(&self, caught_up: bool) {
        if caught_up {
            *self
                .rollup_caught_up
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        }
    }
    /// Exactly once, at the stale-job branch that refused the share. The coarse
    /// `stale-job` reason is still counted separately by the share observation.
    /// `window_not_held` is recorded by the ledger at the candidate enqueue's
    /// refusal (#619), so it also counts a refusal whose miner was already
    /// answered `ledger-outcome-unknown`.
    pub fn record_stale_job_rejection(&self, cause: StaleJobCause) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::StaleJobRejections,
                Labels::One(("cause", cause.as_str())),
            );
    }
    /// Exactly once per deferred job preparation, with the reason its log
    /// line names (#622).
    pub fn record_job_preparation_deferral(&self, reason: JobDeferral) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::JobPreparationDeferrals,
                Labels::One(("reason", reason.as_str())),
            );
    }
    /// Exactly one observation at the actual first-offer boundary. A/#266
    /// owns timestamp transport and recovery semantics across processes.
    pub fn observe_first_offer(&self, elapsed: Duration) {
        self.observe(Family::FirstOffer, Labels::Empty, elapsed);
    }
    pub fn observe_pool_acquire(&self, result: Outcome, elapsed: Duration) {
        self.observe(
            Family::PoolAcquire,
            Labels::One(("result", result.as_str())),
            elapsed,
        );
    }
    /// Exactly once per refresh snapshot, at the ledger's acquisition
    /// decision: the delta path advanced, or the full scan ran for the named
    /// reason. Zero samples make the first event visible to `increase()`.
    pub fn record_window_acquisition(&self, outcome: WindowAcquisition) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(
                Family::WindowAcquisitions,
                Labels::One(("outcome", outcome.as_str())),
            );
    }
    /// Exactly once per refresh that published rebuilt work, from the
    /// refresh's entry to its publication. A refresh that reused the
    /// published work unchanged, or failed, records nothing.
    pub fn observe_refresh(
        &self,
        trigger: RefreshTrigger,
        acquisition: RefreshAcquisition,
        elapsed: Duration,
    ) {
        self.observe(
            Family::RefreshSeconds,
            Labels::Two(
                ("trigger", trigger.as_str()),
                ("acquisition", acquisition.as_str()),
            ),
            elapsed,
        );
    }
    pub fn observe_advisory_lock(&self, lock: LockKind, result: Outcome, elapsed: Duration) {
        self.observe(
            Family::LockWait,
            Labels::Two(("lock", lock.as_str()), ("result", result.as_str())),
            elapsed,
        );
    }
    /// #816: a payout-revision listener's LISTEN began to hold (`true`) or
    /// stopped holding (`false`), each `false` after one `true`. The gauge
    /// reads 1 while any holds, so a listener that ends after a newer one
    /// began cannot clear it.
    pub fn record_payout_revision_listener(&self, holds: bool) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let held = self
            .revision_listeners
            .load(std::sync::atomic::Ordering::Relaxed);
        let holding = if holds {
            held + 1
        } else {
            held.saturating_sub(1)
        };
        self.revision_listeners
            .store(holding, std::sync::atomic::Ordering::Relaxed);
        registry.set(
            Family::PayoutRevisionListenerUp,
            Labels::Empty,
            f64::from(u8::from(holding > 0)),
        );
    }
    /// #816: one announcement this frontend's payout-revision listener heard.
    pub fn record_payout_revision_announcement(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .increment(Family::PayoutRevisionAnnouncements, Labels::Empty);
    }
    /// 3.1 dual writer (D2): whether this frontend's latest window snapshot
    /// found the `(origin_node, share_seq)` index its cut reads need.
    pub fn record_origin_index(&self, indexed: bool) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).set(
            Family::DualWriterOriginIndexMissing,
            Labels::Empty,
            if indexed { 0. } else { 1. },
        );
    }
    /// 3.1 dual writer (D1): the peer sync's state after a pass. `streams`
    /// holds each stream's lag in rows and seconds.
    pub fn publish_peer_sync(
        &self,
        reachable: bool,
        own_log_caught_up: bool,
        rollback_evidence: bool,
        path: &str,
        refusal: Option<&str>,
        streams: &[(&str, u64, f64)],
    ) {
        let flag = |on: bool| if on { 1. } else { 0. };
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        registry.set(Family::PeerSyncReachable, Labels::Empty, flag(reachable));
        registry.set(
            Family::PeerSyncOwnLogCaughtUp,
            Labels::Empty,
            flag(own_log_caught_up),
        );
        registry.set(
            Family::PeerSyncRollbackEvidence,
            Labels::Empty,
            flag(rollback_evidence && !own_log_caught_up),
        );
        for value in PeerSyncPath::ALL {
            registry.set(
                Family::PeerSyncPath,
                Labels::One(("path", value.as_str())),
                flag(value.as_str() == path),
            );
        }
        for value in PeerSyncRefusal::ALL {
            registry.set(
                Family::PeerSyncRefused,
                Labels::One(("reason", value.as_str())),
                flag(Some(value.as_str()) == refusal),
            );
        }
        for value in PeerSyncStream::ALL {
            if let Some((_, rows, seconds)) = streams
                .iter()
                .find(|(stream, ..)| *stream == value.as_str())
            {
                registry.set(
                    Family::PeerSyncLagRows,
                    Labels::One(("stream", value.as_str())),
                    *rows as f64,
                );
                registry.set(
                    Family::PeerSyncLagSeconds,
                    Labels::One(("stream", value.as_str())),
                    *seconds,
                );
            }
        }
    }
    /// 3.1 dual writer (D1): rows a peer sync pass inserted and conflicts it
    /// recorded, by copied table.
    pub fn record_peer_sync_applied(&self, applied: &crate::ledger::peer_sync::Applied) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for table in PeerSyncTable::ALL {
            let label = Labels::One(("table", table.as_str()));
            if let Some(rows) = applied.inserted.get(table.as_str()) {
                registry.add(Family::PeerSyncRows, label.clone(), *rows as f64);
            }
            if let Some(conflicts) = applied.conflicts.get(table.as_str()) {
                registry.add(Family::PeerSyncConflicts, label, *conflicts as f64);
            }
        }
    }
    /// 3.1 dual writer (D1): when a dual-writer frontend starts its peer
    /// sync, every counter of it exists at 0, one series per label value, so
    /// that its first row, conflict, failure or offer wait is an increase an
    /// alerting rule sees, not a series that begins at 1.
    pub fn start_peer_sync(&self) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for table in PeerSyncTable::ALL {
            let label = Labels::One(("table", table.as_str()));
            registry.add(Family::PeerSyncRows, label.clone(), 0.);
            registry.add(Family::PeerSyncConflicts, label, 0.);
        }
        for path in PeerSyncPath::ALL {
            registry.add(
                Family::PeerSyncFailures,
                Labels::One(("path", path.as_str())),
                0.,
            );
        }
        for outcome in PeerIngestOutcome::ALL {
            registry.add(
                Family::PeerSyncOfferWaits,
                Labels::One(("outcome", outcome.as_str())),
                0.,
            );
        }
    }
    /// 3.1 dual writer (D1): a failed peer sync pass on `path`.
    pub fn record_peer_sync_failure(&self, path: &str) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for value in PeerSyncPath::ALL {
            if value.as_str() == path {
                registry.increment(
                    Family::PeerSyncFailures,
                    Labels::One(("path", value.as_str())),
                );
            }
        }
    }
    /// 3.1 dual writer (D-19): how a found block's peer ingest wait ended.
    pub fn record_peer_ingest_wait(&self, outcome: &str) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for value in PeerIngestOutcome::ALL {
            if value.as_str() == outcome {
                registry.increment(
                    Family::PeerSyncOfferWaits,
                    Labels::One(("outcome", value.as_str())),
                );
            }
        }
    }
    /// One ORDER_LOCK hold, from the grant to the end of its transaction.
    pub fn observe_order_lock_hold(&self, holder: OrderLockHolder, elapsed: Duration) {
        self.observe(
            Family::OrderLockHold,
            Labels::One(("holder", holder.as_str())),
            elapsed,
        );
    }
    /// #829: one stage of a share's path to its append, recorded once the
    /// stage has ended and never while the append holds ORDER_LOCK. `outcome`
    /// is one of [`AppendStage::outcomes`], whose keys are reserved at start.
    pub fn observe_append_stage(
        &self,
        stage: AppendStage,
        outcome: AppendStageOutcome,
        elapsed: Duration,
    ) {
        debug_assert!(
            stage.outcomes().contains(&outcome),
            "{stage:?} records no {outcome:?}"
        );
        self.observe(
            Family::ShareAppendStage,
            Labels::Two(("stage", stage.as_str()), ("outcome", outcome.as_str())),
            elapsed,
        );
    }
    /// Exactly once per post-landing `malloc_trim` (#600): its duration, the
    /// resident bytes it returned, and the resident set it left.
    pub fn observe_landing_trim(&self, trim: &crate::memory::Trim) {
        let mut registry = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        registry.observe(
            Family::LandingTrimSeconds,
            Labels::Empty,
            trim.elapsed.as_secs_f64(),
        );
        if let Some(released) = trim.released() {
            registry.add(Family::LandingTrimReleased, Labels::Empty, released as f64);
        }
        registry.set(
            Family::LandingTrimResident,
            Labels::Empty,
            trim.resident_after.map_or(-1., |bytes| bytes as f64),
        );
    }
    fn observe(&self, family: Family, labels: Labels, elapsed: Duration) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(family, labels, elapsed.as_secs_f64());
    }
}
