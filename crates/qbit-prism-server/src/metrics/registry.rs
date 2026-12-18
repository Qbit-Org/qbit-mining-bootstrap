//! Small Prometheus text registry. Only the typed owner may insert samples.
use super::{
    AppendStage, CarryOwnerState, Labels, LockKind, OrderLockHolder, Outcome, PeerCheckResult,
    RefreshAcquisition, RefreshTrigger,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

pub const BUCKETS: &[f64] = &[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10., 30.];
const BUCKET_COUNT: usize = SHARE_ACK_BUCKETS.len();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Counter,
    Gauge,
    Histogram,
}
impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct Descriptor {
    pub name: &'static str,
    pub kind: Kind,
    pub help: &'static str,
}

macro_rules! families {
    ($($variant:ident: $kind:ident, $name:literal, $help:literal;)+) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
        pub(super) enum Family { $($variant),+ }
        impl Family {
            pub(super) const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub(super) fn descriptor(self) -> Descriptor {
                match self { $(Self::$variant => Descriptor { name: concat!("qbit_prism_", $name), kind: Kind::$kind, help: $help }),+ }
            }
        }
    }
}
families! {
    CtvTipRefreshYields: Counter, "ctv_fanout_broadcaster_tip_refresh_yields_total", "CTV passes deferred at a fanout boundary for a newer or unpublished tip.";
    CtvChunkRows: Histogram, "ctv_fanout_broadcaster_chunk_rows", "Fanouts attempted per native broadcaster chunk; each chunk contains one row.";
    CtvChunkSeconds: Histogram, "ctv_fanout_broadcaster_chunk_seconds", "Claimed fanout attempt duration including status persistence, in seconds.";
    Health: Gauge, "health_state", "Whether this instance is ready to serve mining work.";
    Workers: Gauge, "runtime_workers", "Configured Tokio runtime worker threads.";
    Connections: Gauge, "connections", "Current local Stratum connections.";
    Authorized: Gauge, "authorized_clients", "Current local authorized Stratum connections.";
    Builds: Gauge, "pending_job_builds", "Current local pending job deliveries.";
    RebuildWaiters: Gauge, "stratum_rebuild_lane_waiters", "Local job rebuilds waiting for a rebuild-lane permit; sessions whose work is still on the published parent and payout revision queue here, first jobs never do.";
    Covered: Gauge, "authorized_with_current_work", "Authorized connections holding the current semantic work generation.";
    Missing: Gauge, "authorized_missing_current_work", "Authorized connections missing the current semantic work generation.";
    Accepted: Counter, "accepted_shares_total", "Shares accepted by this instance since process start.";
    Rejected: Counter, "rejected_shares_total", "Shares rejected by this instance since process start.";
    Blocks: Counter, "blocks_total", "Blocks confirmed by this instance since process start.";
    Delivered: Counter, "job_delivery_successes_total", "Successful local job deliveries.";
    DeliveryFailed: Counter, "job_delivery_failures_total", "Failed local job deliveries.";
    ShareAck: Histogram, "share_ack_seconds", "Complete mining.submit frame arrival to completed response write, by outcome.";
    Rejections: Counter, "rejections_total", "Share rejections by canonical bounded reason ID.";
    Stale: Counter, "stale_shares_total", "Shares rejected as stale or unknown jobs.";
    Duplicate: Counter, "duplicate_shares_total", "Duplicate share rejections.";
    LowDifficulty: Counter, "low_difficulty_shares_total", "Low difficulty share rejections.";
    Grace: Counter, "grace_credited_shares_total", "Durably accepted shares credited by stale grace.";
    InitialPending: Gauge, "stratum_pending_initial_jobs", "Authorized clients awaiting first usable work, or -1 before observation.";
    InitialAge: Gauge, "stratum_oldest_pending_initial_job_seconds", "Oldest first usable work wait, or -1 before observation.";
    CoverageGap: Gauge, "stratum_current_tip_coverage_gap_seconds", "Continuous age of native current-generation coverage below 95 percent, or -1 before observation.";
    Coverage: Gauge, "stratum_semantic_current_work_ratio", "Fraction of authorized connections with current semantic work; one when no clients are authorized.";
    FirstOffer: Histogram, "block_submit_seconds", "Locally validated block proof to first node offer; requires the offer owner's timestamp boundary.";
    RevisionWork: Histogram, "accepted_block_to_revision_work_seconds", "Frontend-local definitive acceptance observation to first successful mining.notify write carrying compatible post-landing payout work, in seconds; each frontend samples every block from its own observation, so a sum across instances counts one block once per frontend.";
    RevisionWorkPending: Gauge, "accepted_block_revision_work_pending_seconds", "Monotonic age of the oldest known locally observed acceptance awaiting revision work delivery; -1 when only unknown tracking remains, zero when none; each frontend tracks every block it observes, and a frontend with no connected miners keeps waiting.";
    RevisionWorkUnknown: Gauge, "accepted_block_revision_work_tracking_unknown", "Whether any local landing observation is unknown or incomplete; independent of known pending delivery age.";
    AcceptedUnlanded: Gauge, "accepted_block_unlanded_seconds", "Monotonic age of the oldest definitive submitblock acceptance this frontend has not yet observed on the node's active chain, such as a lost tip race until its orphan proof; never part of the known pending delivery age; zero when none, -1 when none is tracked and identity tracking is saturated; while the terminal probe that carries peer orphan evidence fails, the pending gauge reads -1 and the tracking-unknown gauge one even if only unlanded acceptances are open.";
    RevisionWorkTimeouts: Counter, "revision_work_build_timeouts_total", "Existing build deadlines actually hit while a known accepted-block revision work wait is open on this frontend; deadlines hit while only unknown tracking remains are not counted.";
    Candidates: Gauge, "block_candidates_pending", "Cluster-wide nonterminal candidate count, or -1 when unknown.";
    CandidateAge: Gauge, "block_candidate_oldest_pending_seconds", "Oldest cluster-wide pending candidate age, or -1 when unknown.";
    CandidateUnacknowledgedAge: Gauge, "block_candidate_oldest_unacknowledged_seconds", "Oldest cluster-wide candidate age the node has not accepted: pending and offer-reserved rows, offered rows whose one submitblock outcome is unknown (not a row adopted on the node's active-chain evidence), and rows the node rejected unless the reply names a side-chain block; zero when every unfinished row was accepted, or -1 when unknown.";
    CandidateLandingFailedAge: Gauge, "block_candidate_oldest_landing_failed_seconds", "Oldest cluster-wide time since the offer reservation of an offered or reconciliation row whose audit landing has not committed (no pool-block row) or whose last error names a landing refusal; zero when none, or -1 when unknown.";
    BlockSubmission: Gauge, "block_submission_enabled", "Whether this frontend offers found blocks to its node and lets its CTV fanout broadcaster send: 1 normally, 0 while PRISM_BLOCK_SUBMIT_ENABLED is off (#291) or the cluster holds block submission (#664), so block candidates stay pending and no fanout is sent, -1 while the switch is on but the frontend has not yet read the cluster's hold; a later failed read keeps the last one.";
    PartitionLead: Gauge, "share_ledger_partition_lead_rows", "Rows of attached share ledger partition headroom above the next share_seq, or -1 when unknown.";
    PoolAcquire: Histogram, "database_pool_acquire_seconds", "Actual database pool acquisition wait by outcome.";
    LockWait: Histogram, "database_advisory_lock_wait_seconds", "Database advisory transaction lock wait by lock and outcome.";
    CollectorAvailable: Gauge, "collector_available", "Whether a collector has a complete successful observation.";
    CollectorSuccess: Gauge, "collector_success", "Whether the latest collector attempt succeeded, or -1 before an attempt.";
    CollectorAge: Gauge, "collector_age_seconds", "Monotonic age of the last successful collector observation, or -1 before success.";
    Rss: Gauge, "process_resident_memory_bytes", "Process resident memory bytes from procfs, or -1 when unknown.";
    OpenFds: Gauge, "process_open_fds", "Process open file descriptors counted in procfs, the collector's own read included, or -1 when unknown.";
    MaxFds: Gauge, "process_max_fds", "Process soft limit on open file descriptors (RLIMIT_NOFILE) read from procfs, or -1 when unknown.";
    RuntimeLag: Gauge, "runtime_lag_seconds", "Latest observed runtime sampler wake lateness, or -1 before the first observation.";
    PollLag: Gauge, "runtime_poll_lag_seconds", "Maximum active poll duration or completed poll duration retained for 60 to 61 seconds, by task.";
    ProgressAge: Gauge, "runtime_progress_age_seconds", "Oldest active operation time since progress; zero when idle.";
    TaskStalled: Gauge, "runtime_task_stalled", "Whether an active poll or operation exceeds its progress budget.";
    SnapshotAvailable: Gauge, "metrics_snapshot_available", "Whether a complete metrics snapshot has been published.";
    SnapshotStale: Gauge, "metrics_snapshot_stale", "Whether the metrics snapshot is missing or exceeds the health freshness budget.";
    SnapshotAge: Gauge, "metrics_snapshot_age_seconds", "Monotonic age of the metrics snapshot, or -1 before the first publication.";
    LateConfirmed: Counter, "late_confirmed_shares_total", "Shares accepted after the share commit deadline once their in-flight ledger commit was confirmed.";
    ConnectionRefusals: Counter, "stratum_connection_refusals_total", "Stratum connections or authorizations refused by an admission limit or bound, or sessions disconnected by a per-session budget, by closed reason.";
    AcceptFailures: Counter, "stratum_accept_failures_total", "Failed accept() calls the Stratum listeners rode out (#933), by what was short; an error that stops a listener is not counted.";
    AuthorizeFailures: Counter, "stratum_authorize_failures_total", "mining.authorize requests answered backend-rpc-unavailable because their payout address validation did not complete (#933), by reason.";
    ConnectionLimit: Gauge, "stratum_connection_limit", "Configured global Stratum connection limit, not currently available permits; -1 before a listener starts.";
    StaleJobRejections: Counter, "stale_job_rejections_total", "Stale-job share rejections by the internal decision that refused them.";
    CandidatesOrphaned: Counter, "block_candidates_orphaned_total", "Offered block candidates this instance settled as proven orphans since process start.";
    PostOfferRevisionRaces: Counter, "post_offer_revision_races_total", "Post-offer writes this instance had refused by a payout revision that moved after their observation (#630), by write phase and by whether the write was retried in place or its retry budget was spent.";
    WindowAcquisitions: Counter, "refresh_window_acquisitions_total", "Refresh payout-window snapshots by acquisition outcome: advanced by the delta path, or the reason the full scan ran.";
    RefreshSeconds: Histogram, "refresh_seconds", "Template refresh from entry to published work, in seconds, by what triggered the rebuild and how its window was acquired.";
    CaptureOfferDecisions: Counter, "capture_offer_decisions_total", "Offer decisions this instance made for pending blocks on the current tip whose payout revision was superseded (#478 block capture), by decision.";
    BlockAckCapped: Counter, "block_proof_ack_capped_total", "Block-bearing submissions answered ledger-outcome-unknown because their acknowledgement bound (#574: share_commit_timeout, plus the share grace for an append whose COMMIT was in flight) passed before the append, enqueue or landing finished, by the wait that was cut short; the block and any deferred share are still landed and credited.";
    FoundBlocksNotRecorded: Counter, "found_blocks_not_recorded_total", "Found blocks this instance admitted that ended with nothing recorded, so that nothing will offer them to the node, by why they stopped (#932).";
    OfferStandbyWaits: Counter, "block_offer_standby_wait_total", "Found-block offers that waited for the failover standby's WAL flush first (#529, PRISM_OFFER_STANDBY_APPLICATION_NAME), by how the wait ended; every one was offered.";
    DivergentLandings: Counter, "divergent_landings_total", "Confirmations this instance committed whose landed rows started to count on canonical balances other than their as-issued prior balances.";
    DivergentOverpay: Counter, "divergent_landing_overpay_sats_total", "Carry-forward debt, in sats, created by the divergent confirmations this instance committed.";
    CarryOwnerState: Gauge, "carry_owner_state", "Dual writer: one sample per carry owner guard state, 1 for the state this frontend builds work in and 0 for the others: paying, or why its work is carry-free; no samples in single-writer mode.";
    CarryOwnerAlert: Gauge, "carry_owner_alert", "Dual writer: 1 while the carry owner guard needs an operator, a carry-free state other than not_owner or peer_unconfirmed, else 0; no sample in single-writer mode.";
    CarryOwnerPeerChecks: Counter, "carry_owner_peer_checks_total", "Dual writer: live reads of the peer's node-role journal by this frontend's carry owner guard, by result; no samples in single-writer mode.";
    CarryForwardDebt: Gauge, "carry_forward_debt_sats", "Sum of negative carry-forward balances, in sats, read from the canonical balances at this instance's latest balance change or full refresh, or -1 before one.";
    NodePeers: Gauge, "node_peers", "Node peer connections from the latest node observation, or -1 when unknown.";
    NodeIbd: Gauge, "node_initial_block_download", "Whether the node reported initial block download in the latest answered getblockchaininfo, or -1 when unknown.";
    NodeObservationAge: Gauge, "node_observation_age_seconds", "Monotonic age of the last answered getblockchaininfo, or -1 before one; it grows while the node is unreachable.";
    RollupLag: Gauge, "hashrate_rollup_watermark_lag_seconds", "Monotonic time since this frontend last completed a caught-up hashrate rollup pass, or -1 before its first; no sample when the rollup is disabled.";
    WorkRefreshStalled: Gauge, "work_refresh_stalled_seconds", "Monotonic time since this frontend's last successful template refresh, which publishes or revalidates its work, or since start before the first; -1 before the coordinator publishes it.";
    TipPollAge: Gauge, "tip_poll_age_seconds", "Monotonic age of this frontend's readiness proof, the node's tip as its last refresh or refresh-grade poll on the published tip found it, which job, share and block admission require within the health timeout; -1 while readiness is unavailable or before the coordinator publishes it.";
    JobPreparationDeferrals: Counter, "job_preparation_deferrals_total", "Job preparations this frontend deferred (each logged as job preparation deferred), by the first check that refused them.";
    OrderLockHold: Histogram, "database_order_lock_hold_seconds", "ORDER_LOCK hold from the grant of the lock to the end of the transaction holding it, by holder, in seconds (#602).";
    ShareAppendStage: Histogram, "share_append_stage_seconds", "Stages of a share's path to its ledger append, each timed from its start to its end, by stage and how it ended, in seconds (#829).";
    ShareAckLandingWindow: Histogram, "share_ack_landing_window_seconds", "The share_ack_seconds observations whose submission arrived within 30 seconds after a pool block acceptance this frontend observed, by outcome (#602); steady state is share_ack_seconds minus this family.";
    SlowLandingWindows: Gauge, "share_ack_slow_landing_windows", "Consecutive most recent closed landing windows on this frontend whose share acknowledgement p99 exceeded the bound in seconds (#602); -1 before a landing window holding an acknowledgement has closed.";
    LandingTrimSeconds: Histogram, "landing_malloc_trim_seconds", "Duration of each malloc_trim(0) this frontend ran after a block landing released its rebuilt window (#600), in seconds; glibc builds only, none while PRISM_LANDING_MALLOC_TRIM_ENABLED=0.";
    LandingTrimReleased: Counter, "landing_malloc_trim_released_bytes_total", "Resident bytes this frontend's post-landing malloc_trim calls returned to the kernel (#600): the process resident set just before each trim minus just after it, never negative; allocation on other threads during a trim can hide part of its release.";
    LandingTrimResident: Gauge, "landing_malloc_trim_resident_bytes", "Process resident bytes right after this frontend's latest post-landing trim, its resident floor after the landing, or -1 before the first trim or when procfs could not be read.";
    RequestDeliveryWait: Histogram, "stratum_request_delivery_wait_seconds", "Complete Stratum request frame to the end of its session's own job delivery, for a request that waited for that delivery (#621): every JSON object frame but mining.submit and mining.get_health, that is mining.subscribe, mining.authorize, mining.configure, mining.suggest_difficulty, mining.extranonce.subscribe, any other method, or a missing or non-string method; the session reads nothing after it meanwhile, so a submit sent behind it waits as long. Submits and health probes are answered during a delivery and never wait.";
    DeliveryCancelled: Counter, "job_delivery_cancellations_total", "Local job deliveries abandoned before their announcement because their session ended: the miner disconnected or broke the protocol, or the listener shut down (#621); counted neither as successes nor as failures.";
    DifficultyHints: Counter, "stratum_difficulty_hints_total", "Vardiff resume hints Stratum sessions offered to their listener's difficulty-hint writer (#856), each counted once by what became of it: written (the write and its read-back returned without error), failed (the write or its read-back returned an error), timed_out (its bound passed; the write may still have committed), aged_out (a decrease that had waited in the queue longer than 500 ms, so it was never written), dropped (the queue was full, so it was never written), superseded (combined into another hint for the same worker while queued, so never written itself), abandoned (still queued when its listener or connection stopped, the rest of the entry whose write was in flight then, or offered after that; a stopping listener lets that write finish within its bound, timed_out if it passes it, and only a listener aborted mid-write or a cancelled connection served on its own cancels it, in which case it may have committed) or writer_panicked (held by the writer task when it panicked, or offered after that, so never written, except that the write in flight may have committed).";
    PeerSyncReachable: Gauge, "peer_sync_peer_reachable", "3.1 dual writer: whether the peer sync's latest pass reached the peer's database on one of its paths (1) or on neither (0); reported, never a readiness input. No sample on a single writer.";
    PeerSyncOwnLogCaughtUp: Gauge, "peer_sync_own_log_caught_up", "3.1 dual writer: the own-log latch, the peer sync's one readiness input: 1 once every row this node originated that the peer holds is in its own database, 0 before and after a detected local rollback. Losing the peer later never clears it. No sample on a single writer.";
    PeerSyncRollbackEvidence: Gauge, "peer_sync_rollback_evidence", "3.1 dual writer: 1 while the own log is not caught up and this database's system identifier or WAL timeline differs from its last own-log verification, or it has none, so the node waits for the peer; 0 otherwise. No sample on a single writer.";
    PeerSyncRefused: Gauge, "peer_sync_refused", "3.1 dual writer: 1 for the reason the peer sync's latest pass refused to sync, 0 for the others: this database is not personalised as this node or drifted, the peer's is not the other node, the peer runs another cluster fingerprint, or its copied tables carry other columns (`schema`, also when either database lacks a valid (origin_node, share_seq) index of migration 031). No sample on a single writer.";
    PeerSyncPath: Gauge, "peer_sync_path", "3.1 dual writer: 1 for the path to the peer's database the peer sync uses now (PRISM_PEER_DATABASE_URL, or its _FALLBACK), 0 for the other. No sample on a single writer.";
    PeerSyncLagRows: Gauge, "peer_sync_lag_rows", "3.1 dual writer: peer rows of each stream the latest pass saw on the peer and this node does not hold yet, in the stream's root rows (shares, landed blocks, prepared jobs, journal rows), counted up to a million. No sample on a single writer.";
    PeerSyncLagSeconds: Gauge, "peer_sync_lag_seconds", "3.1 dual writer: seconds since each stream was last fully caught up with the peer, or since start before it first was. No sample on a single writer.";
    PeerSyncRows: Counter, "peer_sync_rows_total", "3.1 dual writer: rows the peer sync inserted, by copied table, the peer's rows and this node's own rows pulled back after a restore alike.";
    PeerSyncConflicts: Counter, "peer_sync_conflicts_total", "3.1 dual writer: rows the peer sync found under an identity this node holds with other content, or could not insert, by copied table; each is kept out, recorded in qbit_prism_peer_sync_conflicts and alerted.";
    PeerSyncFailures: Counter, "peer_sync_failures_total", "3.1 dual writer: peer sync passes that failed, by the path they used; the next pass tries the other path.";
    PeerSyncOfferWaits: Counter, "peer_sync_offer_waits_total", "3.1 dual writer (D-19): found-block offers that first waited, up to PRISM_PEER_INGEST_WAIT_MS, for the peer to hold this node's shares through the block's window and its prepared record, by how the wait ended (unreachable: neither path to the peer answered, or this node could not read the record); every one was offered.";
    DualWriterOriginIndexMissing: Gauge, "dual_writer_origin_index_missing", "3.1 dual writer: 1 while this frontend refuses to take window snapshots because qbit_share_ledger has no valid (origin_node, share_seq) index (migration 031), so it publishes no new work; 0 once a snapshot found one. No sample on a single writer.";
    AdmissionAdmitting: Gauge, "admission_admitting", "Whether this frontend admits miners (3.1): 1 while its readiness endpoint answers ready and, in dual-writer mode, its Stratum listeners accept connections, unless a listener cannot bind its address for want of descriptors or kernel memory (qbit_prism_stratum_listener_accepting reads 0 then); 0 before its first admission, after a withdrawal and in a stale snapshot; no sample unless dual-writer mode or the readiness endpoint is on.";
    AdmissionState: Gauge, "admission_state", "This frontend's admission state (3.1), 1 on the current state's series and 0 on the others: starting (never admitted), admitting, grace (still admitting through a readiness dip shorter than PRISM_READINESS_GRACE_SECONDS) or withdrawn; the last decision, also in a stale snapshot, where qbit_prism_admission_admitting reads 0; no samples unless dual-writer mode or the readiness endpoint is on.";
    AdmissionWithdrawals: Counter, "admission_withdrawals_total", "Times this frontend stopped admitting miners since process start (3.1), by what withdrew it: own-log-behind or writer-not-local without waiting for the grace, not-ready once readiness stayed false for the whole grace; no samples unless dual-writer mode or the readiness endpoint is on.";
    StratumListenerAccepting: Gauge, "stratum_listener_accepting", "Dual-writer mode (3.1): whether a Stratum listener accepts connections (1) or refuses every connection (0), because the frontend does not admit miners or, since 3.1.3, because it admits them but the listener cannot bind its address for want of descriptors or kernel memory, by listener; no samples in single-writer mode, whose listeners always accept.";
    DualWriterWriterPath: Gauge, "dual_writer_writer_path", "Dual-writer mode (3.1): where this frontend's writes go as its database last answered, 1 on the current path's series and 0 on the others: local (this node's writable primary), remote (a database that identifies as the peer), unidentified (no node identity recorded), read_only (a standby, or read-only sessions) or unanswered (the probe failed or timed out); all 0 before the first probe. The frontend admits no miner unless it is local.";
    DualWriterNodeIndex: Gauge, "dual_writer_node_index", "Dual-writer mode (3.1): this node's configured PRISM_NODE_INDEX, 0 for A and 1 for B.";
    DualWriterCarryOwner: Gauge, "dual_writer_carry_owner", "Dual-writer mode (3.1): this node's PRISM_CARRY_OWNER as configured, 1 on the node configured to pay down carried balances.";
    ReadinessRequests: Counter, "readiness_requests_total", "Requests to the readiness endpoint (PRISM_READINESS_PORT, 3.1) by answer: ready (200), not_ready (503), unauthorized (401, a missing, repeated or wrong token) or not_found (404, another path or method); no samples while the endpoint is off.";
    PayoutRevisionListenerUp: Gauge, "payout_revision_listener_up", "Whether this frontend's payout-revision listener (#752, #816) holds its LISTEN on the qbit_prism_payout_revision channel: 1 from a successful LISTEN until its connection is lost or its probe, run after 30 s without an announcement, fails; 0 before the first LISTEN, while it reconnects and once the refresh loop stops. While 0 this frontend republishes after another frontend's block only on its blockpoll tick. A LISTEN through a transaction-pooling proxy reads 1 and hears nothing: read qbit_prism_payout_revision_announcements_heard_total beside it.";
    PayoutRevisionAnnouncements: Counter, "payout_revision_announcements_heard_total", "Notifications this frontend's payout-revision listener received on the qbit_prism_payout_revision channel since process start (#816): one per announced payout revision bump (a block's confirmation or settlement, a carry gate change, a fatal-state clear) that any frontend, this one included, committed while it listened; one committed while it was down is never counted.";
}

// Keep bucket metadata below the descriptor block to preserve producer links.
// Default BUCKETS cover first-offer, pool-acquisition and advisory-lock timings.
// ACK time includes work outside the default commit deadline/grace interval;
// these additional bounds describe elapsed ACK time, not ledger outcomes.
const SHARE_ACK_BUCKETS: &[f64] = &[
    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10., 15., 20., 30.,
];
const REVISION_WORK_BUCKETS: &[f64] = &[
    0.25, 0.5, 1., 2.5, 5., 10., 30., 60., 120., 300., 307., 600.,
];
// #602: an append holds ORDER_LOCK for milliseconds and #602's R2 budget for
// every other holder is 250 ms, so the ladder starts at one millisecond.
// #829's share append stages are parts of the append's path, on the same one.
const ORDER_LOCK_HOLD_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10.,
];
// Fixed storage keeps event recording allocation-free. Guard every ladder so
// future changes cannot silently truncate observation or rendering via zip.
const _: () = {
    assert!(BUCKETS.len() <= BUCKET_COUNT);
    assert!(SHARE_ACK_BUCKETS.len() <= BUCKET_COUNT);
    assert!(REVISION_WORK_BUCKETS.len() <= BUCKET_COUNT);
    assert!(ORDER_LOCK_HOLD_BUCKETS.len() <= BUCKET_COUNT);
};

impl Family {
    fn buckets(self) -> &'static [f64] {
        match self {
            // Rows, not seconds: a native chunk is one claimed fanout. See
            // docs/prism-metrics-histogram-consumers.md before changing this.
            Self::CtvChunkRows => &[1.],
            // The same ladder as ShareAck, so steady state is a subtraction.
            Self::ShareAck | Self::ShareAckLandingWindow => SHARE_ACK_BUCKETS,
            Self::OrderLockHold | Self::ShareAppendStage => ORDER_LOCK_HOLD_BUCKETS,
            Self::RevisionWork => REVISION_WORK_BUCKETS,
            _ => BUCKETS,
        }
    }

    pub(super) fn is_live(self) -> bool {
        self.is_collection()
            || matches!(
                self,
                // #581: the share-refusal rules read these two, and they must
                // see an outage while the health publisher, and so the
                // cached body, is stalled behind the database.
                Self::Accepted
                    | Self::Rejections
                    | Self::PoolAcquire
                    | Self::RevisionWork
                    | Self::RevisionWorkPending
                    | Self::RevisionWorkUnknown
                    | Self::AcceptedUnlanded
                    | Self::RevisionWorkTimeouts
                    | Self::NodePeers
                    | Self::NodeIbd
                    | Self::NodeObservationAge
                    | Self::RollupLag
                    // #664: a cluster hold set or cleared while the frontend
                    // runs moves it, and PrismBlockSubmissionHeld reads it on
                    // a successful scrape rather than a fresh snapshot.
                    | Self::BlockSubmission
                    // #816: the listener goes down with the database, which
                    // can stall the health publisher behind it.
                    | Self::PayoutRevisionListenerUp
                    | Self::PayoutRevisionAnnouncements
                    // #933: descriptors running out can stall the health
                    // publisher behind new database and node connections.
                    | Self::AcceptFailures
                    | Self::AuthorizeFailures
            )
    }

    pub(super) fn is_collection(self) -> bool {
        matches!(
            self,
            Self::Candidates
                | Self::CandidateAge
                | Self::CandidateUnacknowledgedAge
                | Self::CandidateLandingFailedAge
                | Self::PartitionLead
                | Self::Rss
                | Self::OpenFds
                | Self::MaxFds
                | Self::CollectorAvailable
                | Self::CollectorSuccess
                | Self::CollectorAge
        )
    }
}
pub(super) fn is_live_line(line: &str) -> bool {
    let line = line
        .strip_prefix("# HELP ")
        .or_else(|| line.strip_prefix("# TYPE "))
        .unwrap_or(line);
    let name = line.split([' ', '{']).next().unwrap_or_default();
    Family::ALL.iter().any(|family| {
        let descriptor = family.descriptor();
        family.is_live()
            && (descriptor.name == name
                || (descriptor.kind == Kind::Histogram
                    && matches!(
                        name.strip_prefix(descriptor.name),
                        Some("_bucket" | "_count" | "_sum")
                    )))
    })
}

#[derive(Clone)]
enum Sample {
    /// Reserved storage is not an observation and must not render a sample.
    Pending,
    Scalar(f64),
    Histogram {
        buckets: [u64; BUCKET_COUNT],
        count: u64,
        sum: f64,
    },
}
#[derive(Clone, Default)]
pub(super) struct Registry {
    samples: BTreeMap<(Family, Labels), Sample>,
    declared: BTreeSet<Family>,
}

impl Registry {
    pub(super) fn declare(&mut self, family: Family) {
        if !self.declared.insert(family) {
            return;
        }
        // These owner-dependent families have no samples at startup. Reserve
        // their closed keys now so even the first event needs no allocation.
        match family {
            Family::FirstOffer | Family::RollupLag | Family::LandingTrimSeconds => {
                self.samples
                    .insert((family, Labels::Empty), Sample::Pending);
            }
            Family::LockWait => {
                for lock in LockKind::ALL {
                    for result in Outcome::ALL {
                        self.samples.insert(
                            (
                                family,
                                Labels::Two(("lock", lock.as_str()), ("result", result.as_str())),
                            ),
                            Sample::Pending,
                        );
                    }
                }
            }
            Family::CarryOwnerState => {
                for state in CarryOwnerState::ALL {
                    self.samples.insert(
                        (family, Labels::One(("state", state.as_str()))),
                        Sample::Pending,
                    );
                }
            }
            Family::CarryOwnerAlert => {
                self.samples
                    .insert((family, Labels::Empty), Sample::Pending);
            }
            Family::CarryOwnerPeerChecks => {
                for result in PeerCheckResult::ALL {
                    self.samples.insert(
                        (family, Labels::One(("result", result.as_str()))),
                        Sample::Pending,
                    );
                }
            }
            Family::OrderLockHold => {
                for holder in OrderLockHolder::ALL {
                    self.samples.insert(
                        (family, Labels::One(("holder", holder.as_str()))),
                        Sample::Pending,
                    );
                }
            }
            Family::ShareAppendStage => {
                for stage in AppendStage::ALL {
                    for outcome in stage.outcomes() {
                        self.samples.insert(
                            (
                                family,
                                Labels::Two(
                                    ("stage", stage.as_str()),
                                    ("outcome", outcome.as_str()),
                                ),
                            ),
                            Sample::Pending,
                        );
                    }
                }
            }
            Family::RefreshSeconds => {
                for trigger in RefreshTrigger::ALL {
                    for acquisition in RefreshAcquisition::ALL {
                        self.samples.insert(
                            (
                                family,
                                Labels::Two(
                                    ("trigger", trigger.as_str()),
                                    ("acquisition", acquisition.as_str()),
                                ),
                            ),
                            Sample::Pending,
                        );
                    }
                }
            }
            _ => {}
        }
    }
    pub(super) fn register(&mut self, family: Family, labels: impl Into<Labels>, initial: f64) {
        self.sample(family, labels.into(), initial);
    }
    fn sample(&mut self, family: Family, labels: Labels, initial: f64) -> &mut Sample {
        self.declare(family);
        let sample = self
            .samples
            .entry((family, labels))
            .or_insert(Sample::Pending);
        if matches!(sample, Sample::Pending) {
            *sample = if family.descriptor().kind == Kind::Histogram {
                Sample::Histogram {
                    buckets: [0; BUCKET_COUNT],
                    count: 0,
                    sum: 0.,
                }
            } else {
                Sample::Scalar(initial)
            };
        }
        sample
    }
    pub(super) fn set(&mut self, family: Family, labels: impl Into<Labels>, value: f64) {
        assert_ne!(
            family.descriptor().kind,
            Kind::Histogram,
            "cannot set a histogram scalar"
        );
        assert!(value.is_finite());
        self.declare(family);
        self.samples
            .insert((family, labels.into()), Sample::Scalar(value));
    }
    /// Refresh a live sample without publishing one where its owner never did.
    /// A reserved (pending) key stays absent, as when the rollup is disabled.
    pub(super) fn refresh(&mut self, family: Family, labels: impl Into<Labels>, value: f64) {
        assert!(value.is_finite());
        if let Some(Sample::Scalar(sample)) = self.samples.get_mut(&(family, labels.into())) {
            *sample = value;
        }
    }
    pub(super) fn increment(&mut self, family: Family, labels: impl Into<Labels>) {
        assert_eq!(
            family.descriptor().kind,
            Kind::Counter,
            "only counters may increment"
        );
        if let Sample::Scalar(value) = self.sample(family, labels.into(), 0.) {
            *value += 1.;
        }
    }
    pub(super) fn add(&mut self, family: Family, labels: impl Into<Labels>, amount: f64) {
        assert_eq!(
            family.descriptor().kind,
            Kind::Counter,
            "only counters may add"
        );
        assert!(amount.is_finite() && amount >= 0.);
        if let Sample::Scalar(value) = self.sample(family, labels.into(), 0.) {
            *value += amount;
        }
    }
    pub(super) fn observe(&mut self, family: Family, labels: impl Into<Labels>, seconds: f64) {
        assert_eq!(
            family.descriptor().kind,
            Kind::Histogram,
            "only histograms accept observations"
        );
        if let Sample::Histogram {
            buckets,
            count,
            sum,
        } = self.sample(family, labels.into(), 0.)
        {
            for (limit, value) in family.buckets().iter().zip(buckets) {
                if seconds <= *limit {
                    *value += 1;
                }
            }
            *count += 1;
            *sum += seconds;
        }
    }
    pub(super) fn render(&self) -> String {
        self.render_filtered(|_| true)
    }
    pub(super) fn render_filtered(&self, include: impl Fn(Family) -> bool) -> String {
        let mut body = String::new();
        for family in &self.declared {
            if !include(*family) {
                continue;
            }
            let d = family.descriptor();
            writeln!(
                body,
                "# HELP {} {}\n# TYPE {} {}",
                d.name,
                d.help,
                d.name,
                d.kind.as_str()
            )
            .unwrap();
            for ((_, labels), sample) in self.samples.iter().filter(|((f, _), _)| f == family) {
                match sample {
                    Sample::Pending => {}
                    Sample::Scalar(value) => line(&mut body, d.name, "", labels.iter(), *value),
                    Sample::Histogram {
                        buckets,
                        count,
                        sum,
                    } => {
                        for (limit, value) in family.buckets().iter().zip(buckets) {
                            let limit = limit.to_string();
                            line(
                                &mut body,
                                d.name,
                                "_bucket",
                                labels.iter().chain([("le", limit.as_str())]),
                                *value as f64,
                            );
                        }
                        line(
                            &mut body,
                            d.name,
                            "_bucket",
                            labels.iter().chain([("le", "+Inf")]),
                            *count as f64,
                        );
                        line(&mut body, d.name, "_sum", labels.iter(), *sum);
                        line(&mut body, d.name, "_count", labels.iter(), *count as f64);
                    }
                }
            }
        }
        body
    }
}
fn line<'a>(
    body: &mut String,
    name: &str,
    suffix: &str,
    labels: impl Iterator<Item = (&'static str, &'a str)>,
    value: f64,
) {
    write!(body, "{name}{suffix}").unwrap();
    let mut labels = labels.peekable();
    if labels.peek().is_some() {
        body.push('{');
        for (i, (name, value)) in labels.enumerate() {
            if i != 0 {
                body.push(',');
            }
            let escaped = value
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
            write!(body, "{name}=\"{escaped}\"").unwrap();
        }
        body.push('}');
    }
    writeln!(body, " {value}").unwrap();
}

pub fn descriptors() -> impl Iterator<Item = Descriptor> {
    Family::ALL.iter().map(|f| f.descriptor())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_and_inline_keys_update_the_same_samples_in_either_insertion_order() {
        for inline_first in [false, true] {
            let mut registry = Registry::default();
            let mut keys = [
                Labels::One(("result", "accepted")),
                Labels::Owned(vec![("result", "accepted".into())]),
            ];
            if !inline_first {
                keys.reverse();
            }
            for key in keys {
                registry.observe(Family::ShareAck, key, 0.125);
            }
            registry.increment(Family::Grace, Labels::Empty);
            registry.increment(Family::Grace, vec![]);
            registry.set(
                Family::CollectorSuccess,
                Labels::One(("collector", "process")),
                -1.,
            );
            registry.set(
                Family::CollectorSuccess,
                vec![("collector", "process".into())],
                0.,
            );
            let body = registry.render();
            assert!(body.contains("qbit_prism_share_ack_seconds_count{result=\"accepted\"} 2\n"));
            assert!(body.contains("qbit_prism_share_ack_seconds_sum{result=\"accepted\"} 0.25\n"));
            assert!(body.contains("qbit_prism_grace_credited_shares_total 2\n"));
            assert!(body.contains("qbit_prism_collector_success{collector=\"process\"} 0\n"));
            assert_eq!(registry.samples.len(), 3);
        }
    }

    #[test]
    fn arbitrary_labels_keep_order_and_escape_backslashes_quotes_and_newlines() {
        let mut registry = Registry::default();
        let value = "\\\"\nλ";
        registry.observe(
            Family::ShareAck,
            vec![
                ("z", value.into()),
                ("a", "".into()),
                ("third", "free-form".into()),
            ],
            0.125,
        );
        let body = registry.render();
        let labels = "z=\"\\\\\\\"\\nλ\",a=\"\",third=\"free-form\"";
        assert!(body.contains(&format!(
            "qbit_prism_share_ack_seconds_bucket{{{labels},le=\"0.25\"}} 1\n"
        )));
        assert!(body.contains(&format!(
            "qbit_prism_share_ack_seconds_sum{{{labels}}} 0.125\n"
        )));
        assert!(body.contains(&format!(
            "qbit_prism_share_ack_seconds_count{{{labels}}} 1\n"
        )));
        // The inline representation uses the same escaping and key equality.
        registry.increment(Family::Rejections, Labels::Two(("z", value), ("a", "")));
        registry.increment(
            Family::Rejections,
            vec![("z", value.into()), ("a", "".into())],
        );
        assert!(registry
            .render()
            .contains("qbit_prism_rejections_total{z=\"\\\\\\\"\\nλ\",a=\"\"} 2\n"));
    }

    #[test]
    fn wrong_family_operations_fail_before_corrupting_exposition() {
        let mut registry = Registry::default();
        registry.register(Family::ShareAck, vec![], 0.);
        for operation in 0..3 {
            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                match operation {
                    0 => registry.set(Family::ShareAck, vec![], 1.),
                    1 => registry.increment(Family::ShareAck, vec![]),
                    _ => registry.observe(Family::Accepted, vec![], 1.),
                }
            }))
            .is_err());
        }
        let body = registry.render();
        assert!(body.contains("qbit_prism_share_ack_seconds_count 0\n"));
        assert!(!body.contains("qbit_prism_accepted_shares_total"));
    }
}
