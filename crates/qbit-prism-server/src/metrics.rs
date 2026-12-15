//! Bounded native telemetry. Event producers share one registry per instance.
mod admission;
pub mod collectors;
mod events;
mod labels;
mod landing;
mod landing_acks;
mod registry;
pub mod runtime;
mod snapshots;

pub(crate) use events::time_pool_acquire;
pub use events::{AUTHORIZE_FAILURE_LINE, AUTHORIZE_FAILURE_REPORT_INTERVAL};
pub use labels::*;
pub use registry::{descriptors, Descriptor, Kind, BUCKETS};
use registry::{Family, Registry};
pub(crate) use snapshots::add_known_health_fields;
pub use snapshots::{DatabaseMetrics, DeliveryMetrics, ProcessMetrics};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub const COLLECTOR_STALE_AFTER: Duration = Duration::from_secs(30);

#[derive(Default)]
struct CollectionState {
    last_success: Option<Instant>,
    version: u64,
}

/// What one readiness attempt actually learned about the node. An absent field
/// is unknown to this attempt, never a carried-over or invented observation.
#[derive(Clone, Copy, Debug)]
pub struct NodeObservation {
    /// When this attempt began. It orders concurrent attempts, so a slower
    /// older one cannot overwrite a newer observation when it finally lands.
    pub started: Instant,
    /// `getnetworkinfo.connections`, absent unless that call was made and
    /// answered with a peer count. A node answering zero peers is a real zero.
    pub peers: Option<u64>,
    /// `getblockchaininfo.initialblockdownload` and the instant that call
    /// answered, absent unless it answered with a boolean.
    pub chain: Option<(bool, Instant)>,
}

impl NodeObservation {
    /// Every field starts unknown; the attempt fills in what it learns.
    pub fn started() -> Self {
        Self {
            started: Instant::now(),
            peers: None,
            chain: None,
        }
    }
}

#[derive(Default)]
struct NodeState {
    /// Start of the attempt whose values are published.
    observed: Option<Instant>,
    /// When the latest answered getblockchaininfo returned.
    answered: Option<Instant>,
}

pub struct Metrics {
    inner: Mutex<Registry>,
    collections: Mutex<BTreeMap<Collector, CollectionState>>,
    runtime: Arc<runtime::RuntimeMonitor>,
    coverage_gap_since: Mutex<Option<Instant>>,
    landing: Mutex<landing::Landing>,
    node: Mutex<NodeState>,
    /// When this frontend's hashrate rollup last left no unfolded share.
    rollup_caught_up: Mutex<Option<Instant>>,
    /// Share acknowledgements around pool block landings (#602).
    landing_acks: landing_acks::LandingAcks,
    /// The Stratum listeners' accepted-share counter, read at every scrape
    /// once the server attaches it (#581).
    accepted_shares: std::sync::OnceLock<AcceptedShares>,
    /// Payout-revision listeners whose LISTEN holds (#816), updated under
    /// `inner`'s lock.
    revision_listeners: std::sync::atomic::AtomicUsize,
    /// The log's account of failed authorizations (#933), shared with the
    /// task that flushes it.
    authorize_failures: Arc<Mutex<events::AuthorizeFailureReport>>,
}

type AcceptedShares = Box<dyn Fn() -> u64 + Send + Sync>;
impl Default for Metrics {
    fn default() -> Self {
        Self::new(Arc::new(runtime::RuntimeMonitor::default()))
    }
}
impl Metrics {
    pub fn new(runtime: Arc<runtime::RuntimeMonitor>) -> Self {
        let mut registry = Registry::default();
        for family in [
            Family::CtvTipRefreshYields,
            Family::CtvChunkRows,
            Family::CtvChunkSeconds,
            Family::Health,
            Family::Workers,
            Family::Connections,
            Family::Authorized,
            Family::Builds,
            Family::RebuildWaiters,
            Family::Covered,
            Family::Missing,
            Family::Accepted,
            Family::Rejected,
            Family::Blocks,
            Family::Delivered,
            Family::DeliveryFailed,
            Family::DeliveryCancelled,
            Family::Stale,
            Family::Duplicate,
            Family::LowDifficulty,
            Family::Grace,
            Family::LateConfirmed,
            Family::CandidatesOrphaned,
            Family::DivergentLandings,
            Family::DivergentOverpay,
            Family::RevisionWorkPending,
            Family::RevisionWorkUnknown,
            Family::AcceptedUnlanded,
            Family::RevisionWorkTimeouts,
            Family::LandingTrimReleased,
            Family::RequestDeliveryWait,
            // #816: down, never up, until the listener's first LISTEN holds.
            Family::PayoutRevisionListenerUp,
            Family::PayoutRevisionAnnouncements,
        ] {
            registry.register(family, vec![], 0.);
        }
        for family in [
            Family::InitialPending,
            Family::InitialAge,
            Family::CoverageGap,
            Family::Coverage,
            Family::WorkRefreshStalled,
            Family::TipPollAge,
            Family::Candidates,
            Family::CandidateAge,
            Family::CandidateUnacknowledgedAge,
            Family::CandidateLandingFailedAge,
            Family::PartitionLead,
            Family::Rss,
            Family::OpenFds,
            Family::MaxFds,
            Family::ConnectionLimit,
            Family::CarryForwardDebt,
            Family::NodePeers,
            Family::NodeIbd,
            Family::NodeObservationAge,
            Family::LandingTrimResident,
            // Unknown, never "on", until the switch and hold are read (#291, #664).
            Family::BlockSubmission,
        ] {
            registry.register(family, vec![], -1.);
        }
        for value in AckResult::ALL {
            registry.register(Family::ShareAck, label("result", value.as_str()), 0.);
        }
        for value in AckResult::ALL {
            registry.register(
                Family::ShareAckLandingWindow,
                label("result", value.as_str()),
                0.,
            );
        }
        for bound in LandingAckBound::ALL {
            registry.register(
                Family::SlowLandingWindows,
                label("p99_above_seconds", bound.as_str()),
                -1.,
            );
        }
        for value in RevisionWorkResult::ALL {
            registry.register(Family::RevisionWork, label("result", value.as_str()), 0.);
        }
        for value in RejectReason::ALL {
            registry.register(Family::Rejections, label("reason_id", value.as_str()), 0.);
        }
        for result in Outcome::ALL {
            registry.register(Family::PoolAcquire, label("result", result.as_str()), 0.);
        }
        // Zero samples make the first refusal visible to `increase()`.
        for reason in ConnectionRefusalReason::ALL {
            registry.register(
                Family::ConnectionRefusals,
                label("reason", reason.as_str()),
                0.,
            );
        }
        // #933: every kind and reason from zero, as the refusals are.
        for kind in AcceptFailureKind::ALL {
            registry.register(Family::AcceptFailures, label("kind", kind.as_str()), 0.);
        }
        for reason in AuthorizeFailureReason::ALL {
            registry.register(
                Family::AuthorizeFailures,
                label("reason", reason.as_str()),
                0.,
            );
        }
        for outcome in DifficultyHintOutcome::ALL {
            registry.register(
                Family::DifficultyHints,
                label("outcome", outcome.as_str()),
                0.,
            );
        }
        for decision in CaptureDecision::ALL {
            registry.register(
                Family::CaptureOfferDecisions,
                label("decision", decision.as_str()),
                0.,
            );
        }
        for path in BlockAckPath::ALL {
            registry.register(Family::BlockAckCapped, label("path", path.as_str()), 0.);
        }
        for stopped in FoundBlockStop::ALL {
            registry.register(
                Family::FoundBlocksNotRecorded,
                label("stopped", stopped.as_str()),
                0.,
            );
        }
        for outcome in StandbyWaitOutcome::ALL {
            registry.register(
                Family::OfferStandbyWaits,
                label("outcome", outcome.as_str()),
                0.,
            );
        }
        for phase in RevisionRacePhase::ALL {
            for outcome in RevisionRaceOutcome::ALL {
                registry.register(
                    Family::PostOfferRevisionRaces,
                    Labels::Two(("phase", phase.as_str()), ("outcome", outcome.as_str())),
                    0.,
                );
            }
        }
        for reason in JobDeferral::ALL {
            registry.register(
                Family::JobPreparationDeferrals,
                label("reason", reason.as_str()),
                0.,
            );
        }
        for cause in StaleJobCause::ALL {
            registry.register(
                Family::StaleJobRejections,
                label("cause", cause.as_str()),
                0.,
            );
        }
        for outcome in WindowAcquisition::ALL {
            registry.register(
                Family::WindowAcquisitions,
                label("outcome", outcome.as_str()),
                0.,
            );
        }
        // Owner-dependent hooks are declared without inventing observations.
        // The rollup lag joins them: a disabled rollup publishes no pass, and an
        // absent sample is not the same claim as a lag of -1.
        // 3.1 dual writer (D1): only a dual-writer frontend's peer sync
        // publishes these, so a single writer declares them without samples;
        // likewise its window snapshots' origin-index check (D2).
        for family in [
            Family::FirstOffer,
            Family::CarryOwnerState,
            Family::CarryOwnerAlert,
            Family::CarryOwnerPeerChecks,
            Family::LockWait,
            Family::OrderLockHold,
            Family::ShareAppendStage,
            Family::RefreshSeconds,
            Family::RollupLag,
            Family::LandingTrimSeconds,
            Family::PeerSyncReachable,
            Family::PeerSyncOwnLogCaughtUp,
            Family::PeerSyncRollbackEvidence,
            Family::PeerSyncRefused,
            Family::PeerSyncPath,
            Family::PeerSyncLagRows,
            Family::PeerSyncLagSeconds,
            Family::PeerSyncRows,
            Family::PeerSyncConflicts,
            Family::PeerSyncFailures,
            Family::PeerSyncOfferWaits,
            Family::DualWriterOriginIndexMissing,
            // 3.1: sampled only once dual-writer mode or the readiness
            // endpoint exposes admission (`Metrics::enable_admission`).
            Family::AdmissionAdmitting,
            Family::AdmissionState,
            Family::AdmissionWithdrawals,
            Family::StratumListenerAccepting,
            Family::DualWriterWriterPath,
            Family::DualWriterNodeIndex,
            Family::DualWriterCarryOwner,
            Family::ReadinessRequests,
        ] {
            registry.declare(family);
        }
        for collector in Collector::ALL {
            registry.register(
                Family::CollectorAvailable,
                label("collector", collector.as_str()),
                0.,
            );
            registry.register(
                Family::CollectorSuccess,
                label("collector", collector.as_str()),
                -1.,
            );
            registry.register(
                Family::CollectorAge,
                label("collector", collector.as_str()),
                -1.,
            );
        }
        Self {
            inner: Mutex::new(registry),
            collections: Mutex::new(BTreeMap::new()),
            runtime,
            coverage_gap_since: Mutex::new(None),
            landing: Mutex::new(landing::Landing::default()),
            node: Mutex::new(NodeState::default()),
            rollup_caught_up: Mutex::new(None),
            landing_acks: landing_acks::LandingAcks::default(),
            accepted_shares: std::sync::OnceLock::new(),
            revision_listeners: std::sync::atomic::AtomicUsize::new(0),
            authorize_failures: Arc::default(),
        }
    }
    /// Render `qbit_prism_accepted_shares_total` from `read` at every scrape
    /// (#581), as `qbit_prism_rejections_total` is rendered from its events:
    /// both stay current while a stalled health publisher leaves the cached
    /// body stale. The first attachment wins.
    pub fn read_accepted_shares_at_scrape(&self, read: impl Fn() -> u64 + Send + Sync + 'static) {
        let _ = self.accepted_shares.set(Box::new(read));
    }
    pub fn runtime(&self) -> Arc<runtime::RuntimeMonitor> {
        self.runtime.clone()
    }
    /// Registry rendering does not query the database, node, or filesystem.
    /// Runtime/freshness are appended at HTTP request time by the snapshot owner,
    /// and the live families (`Family::is_live`: collector measurements, pool
    /// waits, landing and node ages, since #581 the accepted and rejected
    /// share counters, and since #933 the accept and authorize failure
    /// counters) are overlaid on the cached body at every scrape.
    pub fn render(&self) -> String {
        self.current_registry().render()
    }
    /// Overlay one coherent registry read without renewing cached-body freshness.
    /// Pool waits remain observable when the health publisher waits on that pool.
    pub(crate) fn overlay_live_observations(&self, body: &mut String) {
        let current = self.current_registry();
        let mut refreshed = String::new();
        for line in body.lines().filter(|line| !registry::is_live_line(line)) {
            refreshed.push_str(line);
            refreshed.push('\n');
        }
        refreshed.push_str(&current.render_filtered(Family::is_live));
        *body = refreshed;
    }
    fn current_registry(&self) -> Registry {
        let landing = self.landing.lock().unwrap_or_else(|e| e.into_inner());
        let stored = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let collections = self.collections.lock().unwrap_or_else(|e| e.into_inner());
        let mut registry = stored.clone();
        if let Some(read) = self.accepted_shares.get() {
            registry.set(Family::Accepted, vec![], read() as f64);
        }
        registry.set(Family::RevisionWorkPending, Labels::Empty, landing.age());
        registry.set(
            Family::RevisionWorkUnknown,
            Labels::Empty,
            f64::from(landing.unknown()),
        );
        registry.set(
            Family::AcceptedUnlanded,
            Labels::Empty,
            landing.unlanded_age(),
        );
        for collector in Collector::ALL {
            let state = collections.get(collector);
            let age = state
                .and_then(|state| state.last_success)
                .map(|at| at.elapsed());
            registry.set(
                Family::CollectorAge,
                label("collector", collector.as_str()),
                age.map_or(-1., |age| age.as_secs_f64()),
            );
            if age.is_none_or(|age| age > COLLECTOR_STALE_AFTER) {
                snapshots::invalidate(&mut registry, *collector);
            }
        }
        drop(collections);
        let node = self.node.lock().unwrap_or_else(|e| e.into_inner());
        registry.set(
            Family::NodeObservationAge,
            Labels::Empty,
            node.answered.map_or(-1., |at| at.elapsed().as_secs_f64()),
        );
        drop(node);
        let caught_up = *self
            .rollup_caught_up
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // Only a running rollup loop reserved a sample here; a disabled rollup
        // leaves the family declared and unsampled.
        registry.refresh(
            Family::RollupLag,
            Labels::Empty,
            caught_up.map_or(-1., |at| at.elapsed().as_secs_f64()),
        );
        let streaks = self.landing_acks.streaks(tokio::time::Instant::now());
        for (index, bound) in LandingAckBound::ALL.iter().enumerate() {
            registry.set(
                Family::SlowLandingWindows,
                label("p99_above_seconds", bound.as_str()),
                streaks.map_or(-1., |streaks| f64::from(streaks[index])),
            );
        }
        registry
    }
}

fn label(key: &'static str, value: &str) -> Vec<(&'static str, String)> {
    vec![(key, value.into())]
}
/// B5's freshness owner supplies one monotonic observation for body and headers.
pub(crate) fn render_freshness(age: Option<f64>, stale: bool) -> String {
    let mut registry = Registry::default();
    registry.set(
        Family::SnapshotAvailable,
        vec![],
        u8::from(age.is_some()).into(),
    );
    registry.set(Family::SnapshotStale, vec![], u8::from(stale).into());
    registry.set(Family::SnapshotAge, vec![], age.unwrap_or(-1.));
    registry.render()
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Metrics").finish_non_exhaustive()
    }
}
