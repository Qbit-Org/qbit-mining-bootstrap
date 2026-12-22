//! Every label dimension has a finite set of values.
use std::cmp::Ordering;

/// Event keys stay inline; snapshot callers may still supply arbitrary values.
/// Compare the pairs, not their storage, so both forms address the same sample.
#[derive(Clone)]
pub(super) enum Labels {
    Empty,
    One((&'static str, &'static str)),
    Two((&'static str, &'static str), (&'static str, &'static str)),
    Owned(Vec<(&'static str, String)>),
}

impl Labels {
    pub(super) fn iter(&self) -> impl Iterator<Item = (&'static str, &str)> {
        let (inline, owned): (_, &[(&'static str, String)]) = match self {
            Self::Empty => ([None, None], &[]),
            Self::One(pair) => ([Some(*pair), None], &[]),
            Self::Two(first, second) => ([Some(*first), Some(*second)], &[]),
            Self::Owned(pairs) => ([None, None], pairs),
        };
        inline
            .into_iter()
            .flatten()
            .chain(owned.iter().map(|(key, value)| (*key, value.as_str())))
    }
}

impl From<Vec<(&'static str, String)>> for Labels {
    fn from(pairs: Vec<(&'static str, String)>) -> Self {
        Self::Owned(pairs)
    }
}

impl PartialEq for Labels {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Labels {}
impl PartialOrd for Labels {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Labels {
    fn cmp(&self, other: &Self) -> Ordering {
        self.iter().cmp(other.iter())
    }
}

macro_rules! labels {
    ($name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
        pub enum $name { $($variant),+ }
        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $label),+ }
            }
        }
    };
}

labels!(AckResult { Accepted => "accepted", Rejected => "rejected" });
// 3.1 admission and dual-writer readiness (D4).
labels!(AdmissionStateLabel {
    Starting => "starting", Admitting => "admitting", Grace => "grace", Withdrawn => "withdrawn"
});
labels!(WithdrawalReason {
    OwnLogBehind => "own-log-behind", WriterNotLocal => "writer-not-local", NotReady => "not-ready"
});
labels!(StratumListenerName { Default => "default", Highdiff => "highdiff" });
labels!(WriterPathLabel {
    Local => "local", Remote => "remote", Unidentified => "unidentified",
    ReadOnly => "read_only", Unanswered => "unanswered"
});
labels!(ReadinessAnswer {
    Ready => "ready", NotReady => "not_ready", Unauthorized => "unauthorized", NotFound => "not_found"
});
labels!(Outcome { Success => "success", Failure => "failure" });
labels!(RevisionWorkResult {
    Published => "published", Degraded => "degraded", Superseded => "superseded"
});
labels!(LockKind { Migration => "migration", Order => "order", Settlement => "settlement" });
labels!(Collector { Database => "database", Process => "process" });
labels!(TaskKind {
    Refresh => "refresh", Submit => "submit", BlockWait => "block_wait",
    Broadcast => "broadcast", Rollup => "rollup", HealthPublisher => "health_publisher",
    StratumListener => "stratum_listener", StratumSession => "stratum_session",
    Collector => "collector", SharePartitions => "share_partitions"
});
labels!(RejectReason {
    StaleJob => "stale-job", DuplicateShare => "duplicate-share", LowDifficulty => "low-difficulty",
    MalformedSubmit => "malformed-submit", UnauthorizedWorker => "unauthorized-worker",
    UnknownJob => "unknown-job", InvalidExtranonce => "invalid-extranonce",
    InvalidNtimeOrNonce => "invalid-ntime-or-nonce",
    BackendRpcUnavailable => "backend-rpc-unavailable",
    BackendDatabaseUnavailable => "backend-database-unavailable",
    InternalError => "internal-error", PoolClosed => "pool-closed",
    LedgerConfirmationFailed => "ledger-confirmation-failed",
    LedgerOutcomeUnknown => "ledger-outcome-unknown", Unrecognised => "unrecognised"
});
// Admission limits and per-session budgets only; never a peer address or username.
// #933: `payout_validation_busy` is a `mining.authorize` refused by the
// frontend's payout address validation bound (#823).
labels!(ConnectionRefusalReason {
    GlobalLimit => "global_limit", UsernameLimit => "username_limit", IpLimit => "ip_limit",
    MalformedFrameBudget => "malformed_frame_budget", UnknownJobBudget => "unknown_job_budget",
    AuthorizeBudget => "authorize_budget", PayoutValidationBusy => "payout_validation_busy"
});
// #933: a Stratum listener's `accept()` failure it rode out, by what was
// short: descriptors (`EMFILE`, `ENFILE`), kernel memory (`ENOBUFS`,
// `ENOMEM`), a connection the kernel had already dequeued or a signal
// (`ECONNABORTED`, `EINTR`), or anything else. Never a listener or a peer.
labels!(AcceptFailureKind {
    Descriptors => "descriptors", KernelMemory => "kernel_memory", Aborted => "aborted",
    Other => "other"
});
// #933: a `mining.authorize` whose payout address validation did not
// complete: the node call failed, the node's answer was unusable, or the
// session's deadline passed first. Never a username or an address.
labels!(AuthorizeFailureReason {
    NodeUnavailable => "node_unavailable", NodeAnswerInvalid => "node_answer_invalid",
    SessionDeadline => "session_deadline"
});
// #856: what became of a vardiff resume hint a Stratum session handed to its
// listener's difficulty-hint writer.
labels!(DifficultyHintOutcome {
    Written => "written", Failed => "failed", TimedOut => "timed_out", AgedOut => "aged_out",
    Dropped => "dropped", Superseded => "superseded", Abandoned => "abandoned",
    WriterPanicked => "writer_panicked"
});
// How a refresh snapshot acquired its payout window: the delta path advanced
// the retired window, or the reason the newest-first full scan ran instead.
labels!(WindowAcquisition {
    Advanced => "advanced", NoPrior => "no_prior", EmptyPrior => "empty_prior",
    TailMismatch => "tail_mismatch", AnchorRegressed => "anchor_regressed",
    CutoffRegressed => "cutoff_regressed", DeltaTooLarge => "delta_too_large",
    NoEvidence => "no_evidence", LeafChanged => "leaf_changed",
    MarginTooLarge => "margin_too_large", Partial => "partial",
    WitnessChanged => "witness_changed", CountMismatch => "count_mismatch",
    Invariant => "invariant"
});
// What invalidated the published work and made a refresh rebuild it.
labels!(RefreshTrigger {
    Initial => "initial", Tip => "tip", Revision => "revision", Balances => "balances",
    Reanchor => "reanchor", Shares => "shares", Template => "template", Fee => "fee",
    WriterTimeline => "writer_timeline"
});
// Where the rebuilt work's window came from: the delta path, the full scan,
// or the cached window the previous refresh captured.
labels!(RefreshAcquisition { Delta => "delta", Full => "full", Cached => "cached" });
// The stale-job decision that refused a share. The wire reason stays `stale-job`.
labels!(StaleJobCause {
    ResumeExpired => "resume_expired", FeeFloor => "fee_floor",
    ParentGrace => "parent_grace", PayoutRevision => "payout_revision",
    WindowNotHeld => "window_not_held", PublishedLease => "published_lease"
});
// #622: the first check that refused a job preparation. Tip authority's own
// refusals come first, so a stale poll masks retired work behind it.
labels!(JobDeferral {
    TipPollingStale => "tip_polling_stale", TipPollingUnavailable => "tip_polling_unavailable",
    NewTipPending => "new_tip_pending", WorkRetired => "work_retired",
    FeeFloor => "fee_floor", Other => "other"
});
// PRISM 3.1 dual writer: the carry owner guard's state, paying or the reason
// its work is carry-free (`carry_owner::CarryFreeReason`).
labels!(CarryOwnerState {
    Paying => "paying", NotOwner => "not_owner", NodeUnidentified => "node_unidentified",
    NoJournalRow => "no_journal_row", ConfigMismatch => "config_mismatch",
    SettingPending => "setting_pending",
    OwnJournalBehindPeer => "own_journal_behind_peer",
    OwnJournalRolledBack => "own_journal_rolled_back", ClaimNotVetted => "claim_not_vetted",
    PeerClaimsOwnership => "peer_claims_ownership", PeerJournalBehind => "peer_journal_behind",
    PeerNotSeeded => "peer_not_seeded",
    PeerUnconfirmed => "peer_unconfirmed", LayoutMismatch => "layout_mismatch"
});
// Whether the carry owner guard's live read of the peer's journal answered.
labels!(PeerCheckResult { Answered => "answered", Failed => "failed" });
// #478: what the offer did with a pending block on the current tip whose
// payout revision was superseded.
labels!(CaptureDecision {
    Offered => "offered", AbandonedCeiling => "abandoned_ceiling",
    AbandonedDisabled => "abandoned_disabled"
});
// #630: which post-offer write lost a payout-revision race (the landing, or
// the settlement as submitted or orphaned), and whether the race was retried
// in place or the write's retry budget was spent.
labels!(RevisionRacePhase { Landing => "landing", Settlement => "settlement" });
labels!(RevisionRaceOutcome { Retried => "retried", Spent => "spent" });
// #529: how a found block's wait for the failover standby's flush ended
// before its offer; the block is offered in every case.
labels!(StandbyWaitOutcome {
    Confirmed => "confirmed", Absent => "absent", Lagging => "lagging", Failed => "failed"
});
// #574: which wait a block-bearing submission's acknowledgement cap ended: the
// share-pass append that carries the block, or a block-only, deferred or
// captured proof's wait for its enqueue and landing.
labels!(BlockAckPath { Share => "share", BlockOnly => "block_only" });
// #932: why a found block ended with nothing recorded, so that nothing will
// offer it. The found-block retry's endings (#904), as its ERROR log names
// them; `refused`, a deliberate refusal (a window this primary does not hold,
// #619, a CTV fee below the relay floor, or, with capture off, a moved payout
// revision or block-only work);
// `aborted`, a submission dropped before its append was spawned (#892); and
// `submit-check`, a block-bearing proof refused because its submit checks
// could not reach the ledger or the node.
labels!(FoundBlockStop {
    NotTransient => "not-transient", Shutdown => "shutdown", OwnLog => "own-log",
    ParentChanged => "parent-changed", Attempts => "attempts", Window => "window",
    RebuildFailed => "rebuild-failed", Refused => "refused", Aborted => "aborted",
    SubmitCheck => "submit-check"
});
// #602: the transaction that held ORDER_LOCK, one value per kind of holder:
// the share append, a block-only candidate insert, the offering frontend's
// settlement (first_confirmation when that transaction confirmed the block
// for the first time, settlement otherwise, including an abandon), the reorg
// reconciler, the orphan disposition, the refresh's window snapshot that
// prepared work is built from, blob cleanup, fatal-state recovery, the
// operator commands (policy and signing transitions, archive verify and
// restore), and the 3.1 dual writer's identity upkeep (a node's
// personalisation, and the peer sync raising the share sequence above the
// peer's rows). The schema cutover's hold is not observed.
labels!(OrderLockHolder {
    Append => "append", CandidateInsert => "candidate_insert",
    FirstConfirmation => "first_confirmation", Settlement => "settlement",
    Reconcile => "reconcile", Orphan => "orphan", Prepared => "prepared",
    Cleanup => "cleanup", FatalState => "fatal_state", Operator => "operator",
    PeerSync => "peer_sync"
});
// #829: the stages of a share's path to its append that the frontend times,
// and how each ended. A stage records only the outcomes `outcomes` lists.
labels!(AppendStage {
    SubmitChecks => "submit_checks", Admission => "admission",
    LockedCall => "locked_call", Commit => "commit"
});
labels!(AppendStageOutcome {
    Passed => "passed", Admitted => "admitted", Cancelled => "cancelled", Closed => "closed",
    Replied => "replied", Committed => "committed", Failed => "failed"
});

impl AppendStage {
    /// The outcomes this stage records, so the family's series are fixed.
    pub const fn outcomes(self) -> &'static [AppendStageOutcome] {
        match self {
            Self::SubmitChecks => &[AppendStageOutcome::Passed],
            Self::Admission => &[
                AppendStageOutcome::Admitted,
                AppendStageOutcome::Cancelled,
                AppendStageOutcome::Closed,
            ],
            Self::LockedCall => &[AppendStageOutcome::Replied],
            Self::Commit => &[AppendStageOutcome::Committed, AppendStageOutcome::Failed],
        }
    }
}
// 3.1 dual writer (D1): the peer sync's streams, the path a pass took to the
// peer's database, why it refused the peer, and the tables it copies.
labels!(PeerSyncStream {
    Shares => "shares", Blocks => "blocks", Prepared => "prepared", Roles => "roles"
});
labels!(PeerSyncPath { Primary => "primary", Fallback => "fallback" });
labels!(PeerIngestOutcome {
    Confirmed => "confirmed", TimedOut => "timed_out", Unreachable => "unreachable"
});
labels!(PeerSyncRefusal {
    LocalIdentity => "local_identity", PeerIdentity => "peer_identity",
    Fingerprint => "fingerprint", Schema => "schema"
});
labels!(PeerSyncTable {
    ShareLedger => "qbit_share_ledger", ShareHashes => "qbit_prism_share_hashes",
    PoolBlocks => "qbit_pool_blocks", AuditSnapshots => "qbit_prism_audit_snapshots",
    AuditBundles => "qbit_pool_audit_bundles", PayoutEntries => "qbit_pool_payout_entries",
    CarryForward => "qbit_payout_carry_forward", FanoutSets => "qbit_ctv_fanout_sets",
    FanoutArtifacts => "qbit_ctv_fanout_artifacts", Templates => "qbit_prism_templates",
    BalanceSnapshots => "qbit_prism_balance_snapshots", Jobs => "qbit_prism_jobs",
    NodeRoles => "qbit_prism_node_roles"
});
// #602: the share acknowledgement p99 bound, in seconds, a landing window is
// judged against: 2 s tickets after three windows in a row, 10 s warns.
labels!(LandingAckBound { Ticket => "2", Warning => "10" });

impl RejectReason {
    /// Metrics normalization must not alter the existing protocol response.
    /// Missing reasons retain the legacy internal-error classification; present
    /// but unrecognised IDs (including empty strings) signal label drift.
    pub fn from_reason_id(reason: Option<&str>) -> Self {
        let Some(reason) = reason else {
            return Self::InternalError;
        };
        Self::ALL
            .iter()
            .copied()
            .find(|value| value.as_str() == reason)
            .unwrap_or(Self::Unrecognised)
    }
}
