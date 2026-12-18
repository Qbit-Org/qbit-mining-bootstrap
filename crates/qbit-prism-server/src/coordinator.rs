use crate::{
    codec,
    config::Config,
    ledger::{
        authenticate_landed_audit, build_claim_parts, header_bits_hex, BalanceSource,
        BlockObservation, Candidate, CandidateClaim, CandidateCtv, CandidateState, ClaimParts,
        HeartbeatHealth, Ledger, OfferOutcome, OfferReservation, RecoveryClaim, SignerKeys,
        Snapshot, Window, WindowError, WindowRef, ORPHANED_STATE,
    },
    metrics::{
        Metrics, RefreshAcquisition, RefreshTrigger, RevisionRaceOutcome, RevisionRacePhase,
    },
    rpc::Rpc,
    stratum::{MiningBackend, MiningJob, StaleGrace, StratumError, Worker},
    waiting::{self, on_database, Dependency, Waiting},
};
use anyhow::{ensure, Context, Result};
use num_bigint::BigUint;
use num_traits::ToPrimitive;
use qbit_pool_builder::ManifestSigningKey;
#[cfg(test)]
use qbit_prism::AuditBundle;
use qbit_prism::{AcceptedShare, FanoutFeeRatePolicy, FoundBlock, PayoutPolicy};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{watch, Mutex, Notify, RwLock, Semaphore};

pub mod adoption;
mod bundle_build;
mod chain_observation;
mod claim_release;
mod clocked_flight;
mod compact_resume;
mod compact_runtime;
mod issued_batcher;
mod miner_submit;
mod offer_shutdown;
mod payout_identity;
mod prepared_storage;
mod publication_authority;
mod refresh_window;
pub mod revision_wake;
mod submit_ledger;
// The reviewed authority facade retains legacy entrypoints exercised by
// compatibility fixtures; activation uses the opaque issuance-proof API.
mod tip_observation;
mod work_ledger;
pub use compact_runtime::{PreparedBundle, PreparedSnapshot};
pub use tip_observation::{IssuanceAuthority, TipState};

pub struct JobContext {
    pub prepared: Arc<Prepared>,
    pub worker: Worker,
    pub bundle: Arc<PreparedBundle>,
    /// The synthetic share a per-worker bootstrap build fabricated for an
    /// empty window, verbatim. It exists only here and in the bundle, and a
    /// candidate found on this job stores it inline: its fields come from the
    /// worker and the template the issuing frontend saw, which a claiming
    /// frontend cannot re-derive.
    pub bootstrap_share: Option<AcceptedShare>,
    /// Original admission for Coordinator-built/recovered work. Internal
    /// contexts not built by Coordinator start their proof at persistence.
    pub issuance_authority: Option<Arc<IssuanceAuthority>>,
}

/// The builder inputs a job was built with, other than the window, captured
/// where `build_bundle` reads them and carried beside the bundle. A candidate
/// stores exactly these, so a rebuild reads no local configuration for any
/// field that reaches the signed bundle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BundleInputs {
    pub payout_policy: PayoutPolicy,
    /// `Some` exactly when the CTV builder was used; its presence selects
    /// the builder at a rebuild in place of `config.ctv_enabled`.
    /// The key is required: explicit null means no CTV; omission is corruption.
    #[serde(deserialize_with = "Option::deserialize")]
    pub ctv: Option<CandidateCtv>,
    /// The public keys of the seeds the bundle was signed with.
    pub signer_keys: SignerKeys,
    pub audit_builder_version: u16,
}

impl BundleInputs {
    fn capture(config: &Config, fee: Option<FanoutFeeRatePolicy>) -> Result<Self> {
        Ok(Self {
            payout_policy: config.payout_policy.clone(),
            ctv: config.ctv_enabled.then_some(CandidateCtv {
                direct_floor_sats: config.ctv_direct_floor,
                settlement_config: config.ctv_config,
                fanout_fee_policy: fee,
            }),
            signer_keys: local_signer_keys(config)?,
            audit_builder_version: qbit_prism::AUDIT_BUILDER_VERSION,
        })
    }

    /// Check the policy and actual signer identities recorded in the bundle.
    /// Resume also compares the persisted inputs, since a bundle alone cannot
    /// prove its CTV configuration or builder version.
    #[cfg(test)]
    fn describes(&self, bundle: &AuditBundle) -> bool {
        bundle.payout_policy == self.payout_policy
            && bundle
                .signed_coinbase_manifest
                .signature
                .public_key_hex
                .eq_ignore_ascii_case(&self.signer_keys.manifest_key_hex)
            && bundle
                .ledger_window_attestation
                .signature
                .public_key_hex
                .eq_ignore_ascii_case(&self.signer_keys.ledger_key_hex)
    }
}

/// The public keys of this frontend's signing seeds.
fn local_signer_keys(config: &Config) -> Result<SignerKeys> {
    Ok(SignerKeys::of(
        &ManifestSigningKey::from_seed_hex(&config.manifest_seed)?,
        &ManifestSigningKey::from_seed_hex(&config.ledger_seed)?,
    ))
}

pub struct Prepared {
    reservation: Arc<compact_runtime::PreparedReservation>,
    repair: Arc<Mutex<()>>,
    #[cfg(test)]
    repair_probe: std::sync::Mutex<Option<Arc<prepared_storage::RepairProbe>>>,
    pub template: Value,
    pub snapshot: Arc<PreparedSnapshot>,
    /// The reference for `snapshot`'s window, computed once per non-cached
    /// refresh and carried with the work instead of being re-derived. Submit
    /// clones it into the candidate, so a found block never re-digests the
    /// window on the share path.
    pub window: WindowRef,
    /// What `bundle` was built with, other than the window. A per-worker
    /// bootstrap build uses the same inputs, and a candidate copies them.
    /// This nonoptional view copies the original build's or validated stored
    /// inputs; callers never need to handle the legacy storage-only absence.
    pub inputs: BundleInputs,
    pub bundle: Option<Arc<PreparedBundle>>,
    pub base_wire: Option<codec::Job>,
    pub storage_key: String,
    pub fee: Option<FanoutFeeRatePolicy>,
    pub fingerprint: String,
    pub generation: u64,
    pub created: Instant,
    pub parent_of_tip: String,
    /// The writer timeline `window`'s rows were read on, or `None` when the
    /// work was reconstructed from a stored record and its window was not
    /// re-read on a known timeline. Work used on any other timeline must
    /// prove its window is still held first (#619). Runtime-only.
    pub timeline: Option<crate::ledger::WriterTimeline>,
}

#[cfg(test)]
#[derive(Serialize, Deserialize)]
struct StoredPrepared {
    template: Value,
    snapshot: Arc<Snapshot>,
    bundle: Option<Arc<AuditBundle>>,
    /// Absent only in legacy inline rows, which cannot prove compatibility.
    /// A present value must decode completely; null is not a legacy record.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "StoredPrepared::deserialize_inputs"
    )]
    inputs: Option<BundleInputs>,
    fee: Option<FanoutFeeRatePolicy>,
    fingerprint: String,
    generation: u64,
    parent_of_tip: String,
    coinbase_suffix: String,
}

#[cfg(test)]
impl StoredPrepared {
    /// Legacy rows cannot prove their CTV inputs or builder version. A resumed
    /// candidate (including bootstrap work) must use the exact issued inputs,
    /// and any stored bundle must agree with their policy and signer keys.
    #[cfg(test)]
    fn issued_inputs(&self, config: &Config) -> Result<Option<&BundleInputs>> {
        let Some(inputs) = self.inputs.as_ref() else {
            return Ok(None);
        };
        if inputs != &BundleInputs::capture(config, self.fee)?
            || self
                .bundle
                .as_ref()
                .is_some_and(|bundle| !inputs.describes(bundle))
        {
            return Ok(None);
        }
        Ok(Some(inputs))
    }

    fn deserialize_inputs<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Option<BundleInputs>, D::Error> {
        BundleInputs::deserialize(deserializer).map(Some)
    }
}

#[derive(Serialize, Deserialize)]
struct StoredJob {
    prepared_key: String,
    worker: Worker,
    extranonce1: String,
    extranonce2_size: usize,
    share_target_hex: String,
    share_difficulty: f64,
    version_mask: u32,
    expires_at_ms: i64,
}

#[derive(Default)]
struct RefreshState {
    observation: chain_observation::ChainObservation,
    cached_window: Option<prepared_storage::compact::CompactOwner<refresh_window::CachedWindow>>,
}

/// A template refresh in flight (#655).
struct RefreshInFlight {
    started: Instant,
    /// Its ledger steps mark this tracker (`crate::waiting`).
    waiting: Waiting,
}

/// Registers a refresh in flight on `Coordinator::refresh_in_flight` and
/// clears it when the refresh ends, cancellation included.
struct InFlightRefresh<'a> {
    slot: &'a std::sync::Mutex<Option<RefreshInFlight>>,
    waiting: Waiting,
}

impl<'a> InFlightRefresh<'a> {
    fn register(slot: &'a std::sync::Mutex<Option<RefreshInFlight>>) -> Self {
        let waiting = Waiting::default();
        *slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(RefreshInFlight {
            started: Instant::now(),
            waiting: waiting.clone(),
        });
        Self { slot, waiting }
    }
}

impl Drop for InFlightRefresh<'_> {
    fn drop(&mut self) {
        let mut slot = self
            .slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Only its own entry: the refresh lock serializes refreshes, so
        // another is never registered meanwhile, but a guard never clears
        // what it did not write.
        if slot
            .as_ref()
            .is_some_and(|in_flight| in_flight.waiting.same_as(&self.waiting))
        {
            *slot = None;
        }
    }
}

pub struct Coordinator {
    pub config: Arc<Config>,
    pub ledger: Arc<Ledger>,
    pub metrics: Arc<crate::metrics::Metrics>,
    pub rpc: Rpc,
    pub prepared: Arc<RwLock<Option<Arc<Prepared>>>>,
    pub refresh: watch::Sender<u64>,
    pub wake: Notify,
    pub accepted: AtomicU64,
    pub rejected: AtomicU64,
    pub blocks: AtomicU64,
    readiness: Arc<RwLock<ReadinessState>>,
    pub observed_tip: Arc<RwLock<TipState>>,
    submit_ledger: Arc<dyn submit_ledger::SubmitLedger>,
    work_ledger: Arc<dyn work_ledger::WorkLedger>,
    issued_batcher: issued_batcher::IssuedBatcher,
    pub last_error: RwLock<Option<String>>,
    /// #525: when `refresh_once` last succeeded, publishing or revalidating
    /// work, or when this coordinator started before the first success. Only
    /// a success renews readiness, so its age is how long this frontend has
    /// been unable to serve current work, whatever the cause.
    refreshed_at: std::sync::Mutex<Instant>,
    /// The builder admission permits, `PRISM_JOB_BUILD_EXECUTOR_WORKERS` of
    /// them. Public so a test can saturate build capacity and prove the offer
    /// never waits for it.
    pub build_slots: Arc<Semaphore>,
    /// Bounds how many `Ledger::read_window` calls hold a pool connection at
    /// once. `build_slots` alone does not: `PRISM_JOB_BUILD_EXECUTOR_WORKERS`
    /// may exceed `PRISM_DATABASE_MAX_CONNECTIONS`, and the pool is shared with
    /// share appends and the candidate-lease heartbeat, which must not wait out
    /// the 15 s acquire timeout behind a multi-page read.
    window_reads: Arc<Semaphore>,
    // Both states survive cancelled refreshes under the same serialization:
    // retiring cached inputs must not reset a consumed node transition.
    refresh_lock: Mutex<RefreshState>,
    /// The template refresh in flight, if any (#655): when it started and
    /// what it is waiting on, so a submit refused for stale readiness can
    /// tell a refresh blocked on the database past its deadline from one
    /// waiting on the node. Written only by the refresh holding
    /// `refresh_lock`; never held across an await.
    refresh_in_flight: std::sync::Mutex<Option<RefreshInFlight>>,
    resume_flights: compact_resume::ResumeFlights,
    /// One shared clock+revision read per fan-out burst; see `clocked_flight`.
    clocked_flights: clocked_flight::ClockedFlights,
    identities: payout_identity::PayoutIdentities,
    chain_cache: Mutex<Option<ChainCache>>,
    /// The ledger sessions' effective `statement_timeout`, `None` when
    /// disabled. A COMMIT that ran this long may be a cancelled synchronous
    /// replication wait that committed only locally.
    statement_timeout: Option<Duration>,
    /// A test seam between the offer reservation and the token fence that
    /// precedes the `submitblock` call, so a test can take the row away in
    /// exactly the window the fence guards.
    #[cfg(test)]
    offer_probe: std::sync::Mutex<Option<Arc<OfferProbe>>>,
    /// A test seam right after the offer reservation commits, before the
    /// standby wait (#578).
    #[cfg(test)]
    offer_reserved_probe: std::sync::Mutex<Option<Arc<OfferProbe>>>,
    /// A test seam in `build_job`, after the job is built and before its
    /// admission is revalidated, so a test can publish in between (#598).
    #[cfg(test)]
    build_job_probe: std::sync::Mutex<Option<Arc<OfferProbe>>>,
    /// Attempts between their offer reservation and its recorded answer,
    /// which a graceful shutdown lets finish (#578).
    offer_sections: offer_shutdown::OfferSections,
    /// Returns a landing's freed heap to the kernel once its rebuilt window
    /// is released (#600); on by default, `PRISM_LANDING_MALLOC_TRIM_ENABLED`.
    pub landing_trim: Arc<crate::memory::LandingTrim>,
    /// The cluster's block submission hold (#664) as `health` last read it.
    submission_hold: SubmissionHoldView,
    /// 3.1 dual writer (D-9): the peer sync's status, attached once at
    /// startup by a dual-writer frontend; never set on a single writer.
    /// `own_log_caught_up` is the readiness input (D-8).
    pub peer_sync:
        std::sync::OnceLock<tokio::sync::watch::Receiver<crate::peer_sync::PeerSyncStatus>>,
    /// The frontend's shutdown signal, `true` once a shutdown is signalled,
    /// attached once by `server::run`. A found block's append that is run
    /// again (`miner_submit::FoundBlockRetry`) starts no new attempt after
    /// it, and its backoff wakes on it. Unset in tools and test fixtures,
    /// which nothing shuts down: the retry then keeps its other endings (a
    /// refusal, a parent change, its bounds, a lost own log, the ledger
    /// pool's close).
    pub shutdown_signal: std::sync::OnceLock<watch::Receiver<bool>>,
    /// 3.1 dual writer (D-19): the wait before a found block's offer for the
    /// peer to hold what adopting it needs; `None` on a single writer or
    /// with `PRISM_PEER_INGEST_WAIT_MS=0`.
    peer_ingest: Option<crate::peer_sync::PeerIngestWait>,
    /// 3.1 dual writer: the CTV broadcaster's view of the peer's node, the
    /// finder of the zero-fee fanouts it may take over.
    pub finder_liveness: crate::broadcaster::FinderLiveness,
    /// 3.1: the dual-writer readiness inputs, `None` for a single writer.
    dual_writer: Option<crate::readiness::dual_writer::DualWriterReadiness>,
}

/// See `Coordinator::offer_probe`.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct OfferProbe {
    pub(crate) entered: Notify,
    pub(crate) release: Notify,
    /// Set once an attempt that entered the probe has left it, by returning
    /// or by being dropped.
    pub(crate) left: std::sync::atomic::AtomicBool,
}

/// The wall clock as UNIX milliseconds. Every proof-to-first-offer sample is
/// the difference of two such readings, one taken by the enqueuing frontend
/// and one by the offering frontend; neither is the ledger clock, and the
/// two hosts' clocks may disagree, which the observer treats as skew.
pub(crate) fn unix_ms_now() -> Result<i64> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .context("wall clock is before the UNIX epoch")?;
    i64::try_from(elapsed.as_millis()).context("wall clock overflow")
}

/// Why the one `submitblock` call provably did not run on the node, if it
/// did not: no byte of it left this process (`rpc::RpcNotSentError`), because
/// its connection was never established (#522, a connect that outlasted half
/// the submit deadline included, #762) or because the HTTP client handed the
/// request back unwritten when its connection closed first (#816); the client
/// refused to send it under `PRISM_BLOCK_SUBMIT_ENABLED`
/// (`rpc::RpcRelayRefused`, #291); the node answered it with
/// `RPC_IN_WARMUP`, which qbitd returns before it dispatches any call
/// (`rpc::RpcReplyError::in_warmup`, #526); or the node refused it with one
/// of its two exact HTTP 503 replies written before dispatch, a full work
/// queue or a server shutting down (`rpc::RpcNotDispatchedError`). Only a
/// `submitblock` reply counts: a warmup answer or a refusal of another call
/// says nothing about this one. Every other result, any other error code,
/// any other HTTP 503 body, any other transport failure after the connection
/// existed or the submit deadline included, may have run and is `None`.
fn offer_not_executed(result: &Result<Value>) -> Option<String> {
    let error = result.as_ref().err()?;
    if let Some(not_sent) = error.downcast_ref::<crate::rpc::RpcNotSentError>() {
        return Some(not_sent.to_string());
    }
    if let Some(refused) = error.downcast_ref::<crate::rpc::RpcRelayRefused>() {
        return Some(refused.to_string());
    }
    if let Some(refused) = error
        .downcast_ref::<crate::rpc::RpcNotDispatchedError>()
        .filter(|refused| refused.method == "submitblock")
    {
        return Some(refused.to_string());
    }
    error
        .downcast_ref::<crate::rpc::RpcReplyError>()
        .filter(|reply| reply.method == "submitblock" && reply.in_warmup())
        .map(|reply| format!("{reply}; the node was still warming up and ran no call"))
}

/// Classify the one `submitblock` reply. `null` is acceptance on some chain,
/// a string is the node's rejection reason, and anything else, a transport
/// failure or a timeout included, leaves delivery unknown: the block may or
/// may not have reached the node, and the row is reconciled against the
/// chain rather than offered again. A call the node provably never ran
/// ([`offer_not_executed`]) never reaches this classification: it returns
/// the reservation to `pending` instead (#522, #526, and a pre-dispatch 503).
fn classify_offer(result: &Result<Value>) -> (OfferOutcome, Option<String>) {
    match result {
        Ok(Value::Null) => (OfferOutcome::Accepted, None),
        Ok(Value::String(reason)) => (OfferOutcome::Rejected, Some(reason.clone())),
        Ok(other) => (
            OfferOutcome::Unknown,
            Some(format!("unexpected submitblock reply {other}")),
        ),
        Err(error) => (OfferOutcome::Unknown, Some(format!("{error:#}"))),
    }
}

fn describe_offer(outcome: OfferOutcome, reply: Option<&str>) -> String {
    match (outcome, reply) {
        (OfferOutcome::Accepted, _) => "node accepted the offer".into(),
        (OfferOutcome::Rejected, reply) => {
            format!("node rejected the offer: {}", reply.unwrap_or("no reason"))
        }
        (OfferOutcome::Unknown, reply) => format!(
            "offer outcome unknown: {}",
            reply.unwrap_or("no reply was recorded")
        ),
    }
}

/// The longest interval the block wait waits for a new block, and so the
/// longest between its readiness polls (#622); a shorter health timeout
/// shortens it ([`Coordinator::unchanged_tip_poll_interval`]).
const UNCHANGED_TIP_POLL: Duration = Duration::from_secs(5);
/// The shortest such interval: `waitfornewblock` takes whole milliseconds and
/// reads 0 as no timeout at all.
const UNCHANGED_TIP_POLL_FLOOR: Duration = Duration::from_millis(1);

/// A refresh-grade node poll: the readiness epoch read before it, the tip
/// sequence it reserved, the tip it found and when it was sent (#622).
struct TipPoll {
    epoch: u64,
    sequence: u64,
    hash: String,
    requested: Instant,
}

#[derive(Default)]
struct ReadinessState {
    last_poll: Option<Instant>,
    generation: u64,
    ctv_fee_floor: Option<u64>,
    /// When the read that produced `ctv_fee_floor` was sent. A poll renews
    /// readiness under CTV settlement only with a floor read no older than
    /// the poll, so fresh readiness keeps implying a fresh floor (#622).
    ctv_fee_floor_read: Option<Instant>,
    /// Whether a node poll may renew `last_poll` (#622). A refresh whose
    /// chain observation and reconciliation agree sets it, as does every
    /// refresh that renews readiness; one whose chain observation finds the
    /// cluster on a heavier chain clears it, because this node's tip, even
    /// when it is still the published one, is then no longer current.
    poll_renews: bool,
    /// Whether the latest template refresh failed on the ledger database
    /// (#581). A guarded tip poll (#622) renews readiness only while the
    /// published work is current, and only a refresh, which reads the
    /// database, makes new work current. So readiness that has aged out
    /// while this holds aged out because refreshes kept failing on the
    /// database, not on the node, and a submit refused for it says so. A
    /// node that fails stops the polls too, but the next refresh then fails
    /// on the node and clears this, as does any refresh that succeeds.
    refresh_failed_on_database: bool,
}

impl ReadinessState {
    /// Revoke readiness: admission and submissions in flight fence on the
    /// changed generation, and only a refresh restores it.
    fn revoke(&mut self) {
        self.last_poll = None;
        self.generation = self
            .generation
            .checked_add(1)
            .expect("readiness generation exhausted");
    }

    /// Record a relay floor read sent at `requested`, unless a read sent
    /// later is already recorded: a slow read cannot roll the floor back.
    fn record_fee_floor(&mut self, floor: u64, requested: Instant) {
        if self.ctv_fee_floor_read.is_none_or(|read| read <= requested) {
            self.ctv_fee_floor = Some(floor);
            self.ctv_fee_floor_read = Some(requested);
        }
    }
}

struct ChainCache {
    tip: String,
    height: u64,
    observations: HashMap<String, bool>,
}

/// One coherent observation of a candidate against the chain, see
/// [`Coordinator::observe_candidate`].
struct CandidateObservation {
    /// The candidate's own block is the active block at its height.
    active: bool,
    /// The payout revision the ledger recorded for this tip view; the fence
    /// every settlement written from this observation revalidates.
    revision: i64,
    tip: String,
    tip_height: u64,
    /// The active block at the candidate's height, `None` while the tip is
    /// below it.
    at_height: Option<String>,
}

#[derive(Clone, Copy)]
struct CandidateLease {
    seconds: i64,
    interval: Duration,
    timeout: Duration,
    /// The one deadline around a claim's window read plus its rebuild. The
    /// steps after it keep their own deadlines; the lease is not one, its
    /// heartbeat renews it for as long as processing runs.
    rebuild_deadline: Duration,
}

const CANDIDATE_LEASE: CandidateLease = CandidateLease {
    seconds: 120,
    interval: Duration::from_secs(30),
    timeout: Duration::from_secs(5),
    rebuild_deadline: Duration::from_secs(60),
};

/// `CANDIDATE_LEASE`'s lease, renewal interval and per-renewal bound, for
/// a harness that models a live holder's renewals from outside the process
/// (the dual-sim's candidate waits, #841). The server reads
/// `CANDIDATE_LEASE` itself, never these. From them, and from how
/// `Coordinator::with_tracked_heartbeat` retries a renewal lost to
/// contention, the dual-sim models the longest a live holder leaves a
/// claim's version unchanged (its `RENEWAL_BOUND`): a change to that retry
/// needs the model revisited.
#[doc(hidden)]
pub const CANDIDATE_LEASE_SECONDS: i64 = CANDIDATE_LEASE.seconds;
#[doc(hidden)]
pub const CANDIDATE_RENEWAL_INTERVAL: Duration = CANDIDATE_LEASE.interval;
#[doc(hidden)]
pub const CANDIDATE_RENEWAL_TIMEOUT: Duration = CANDIDATE_LEASE.timeout;

/// How many times one post-offer write phase writes again after a
/// payout-revision race, and how long after its first lost race it may still
/// start one (#630). See [`RevisionRetry`].
const REVISION_RACE_RETRIES: u32 = 3;
const REVISION_RACE_DEADLINE: Duration = Duration::from_secs(60);
/// The first retry waits about this long, jittered by ±50%, and each later
/// one twice the one before, so a retry does not land between two bumps of
/// one sibling refresh (its tip record, then the confirmation).
const REVISION_RACE_BACKOFF: Duration = Duration::from_millis(50);

/// The retry budget of one post-offer write phase (#630): the landing, or
/// the settlement (the finish as `submitted` or the settlement as
/// `orphaned`). Each has its own, so races the landing lost leave the
/// settlement's retries and deadline untouched.
///
/// Each of those writes is fenced on the payout revision its own observation
/// returned. A sibling frontend that records a tip or confirms a block
/// between that observation and the write moves the revision, and the write
/// is refused with
/// [`ObservedRevisionChanged`](crate::ledger::ObservedRevisionChanged)
/// before it writes anything. That refusal alone is a lost race, not a
/// failure: after a short jittered backoff the caller observes again and
/// writes once more at the new revision, at most [`REVISION_RACE_RETRIES`]
/// times per phase and never starting a retry [`REVISION_RACE_DEADLINE`] or
/// more after the phase's first lost race. The deadline starts there, not at
/// the phase's start: the rebuild before the first write waits for build
/// capacity and can take most of a minute under the same load that makes the
/// race likely. A started write is not cancelled at the deadline, so its
/// outcome stays known; the node's RPC timeout and the database's statement
/// timeout bound it. Any other error, and a race that outlasts the budget, is
/// returned for the caller's ordinary settlement in reconciliation, with its
/// `ALERT`. Every retry and every spent budget is counted in
/// `qbit_prism_post_offer_revision_races_total`.
#[derive(Default)]
struct RevisionRetry {
    /// Set at the first lost race.
    deadline: Option<tokio::time::Instant>,
    retries: u32,
}

impl RevisionRetry {
    /// `Ok(())` once the backoff has passed when `error` was a lost revision
    /// race within the budget, and the caller writes again after a fresh
    /// observation; otherwise the error, for the caller to settle. The
    /// deadline is checked again once the backoff has passed: the backoff is
    /// clipped to the time left, and the runtime may wake late, so a race lost
    /// just before the deadline starts no retry at or after it.
    async fn again(
        &mut self,
        block: &str,
        phase: RevisionRacePhase,
        metrics: &Metrics,
        error: anyhow::Error,
    ) -> Result<()> {
        let Some(race) = error.downcast_ref::<crate::ledger::ObservedRevisionChanged>() else {
            return Err(error);
        };
        let (expected, current) = (race.expected, race.current);
        let now = tokio::time::Instant::now();
        let deadline = *self.deadline.get_or_insert(now + REVISION_RACE_DEADLINE);
        if self.retries >= REVISION_RACE_RETRIES {
            return Err(Self::spent(
                phase,
                metrics,
                error,
                format!("all {REVISION_RACE_RETRIES} of its retries are used"),
            ));
        }
        if now < deadline {
            let jitter = {
                use rand::Rng;
                rand::thread_rng().gen_range(0.5..1.5)
            };
            let backoff = (REVISION_RACE_BACKOFF * (1 << self.retries))
                .mul_f64(jitter)
                .min(deadline.saturating_duration_since(now));
            tokio::time::sleep(backoff).await;
        }
        if tokio::time::Instant::now() >= deadline {
            let reason = format!(
                "its {} s retry deadline from the first lost race has passed, after {} of at most {REVISION_RACE_RETRIES} retries",
                REVISION_RACE_DEADLINE.as_secs(),
                self.retries
            );
            return Err(Self::spent(phase, metrics, error, reason));
        }
        self.retries += 1;
        metrics.record_post_offer_revision_race(phase, RevisionRaceOutcome::Retried);
        tracing::info!(
            %block,
            phase = phase.as_str(),
            observed_revision = expected,
            current_revision = current,
            retry = self.retries,
            backoff_ms = now.elapsed().as_millis() as u64,
            "post-offer write lost a payout revision race; observing again and writing at the new revision"
        );
        Ok(())
    }

    /// The refusal of a race this phase's budget does not retry, with why.
    fn spent(
        phase: RevisionRacePhase,
        metrics: &Metrics,
        error: anyhow::Error,
        reason: String,
    ) -> anyhow::Error {
        metrics.record_post_offer_revision_race(phase, RevisionRaceOutcome::Spent);
        error.context(format!(
            "the post-offer {} lost a payout revision race and is not retried again: {reason}",
            phase.as_str()
        ))
    }
}

/// Run one post-offer write phase through its payout-revision races (#630),
/// with that phase's own [`RevisionRetry`] budget. `attempt` observes and
/// writes once; it is told how many retries came before it. Its outer error
/// (an observation that failed, or any stop that is not the write's
/// refusal) is returned at once and never retried. Its inner error is the
/// write's refusal: a lost race is retried within the budget, and anything
/// else, or a race past the budget, is returned as the inner error. The
/// caller applies every effect of the write after this returns, so nothing is
/// done for a write that did not commit.
async fn through_revision_races<T, F>(
    block: &str,
    phase: RevisionRacePhase,
    metrics: &Metrics,
    mut attempt: impl FnMut(u32) -> F,
) -> Result<Result<T>>
where
    F: std::future::Future<Output = Result<Result<T>>>,
{
    let mut retry = RevisionRetry::default();
    loop {
        let refusal = match attempt(retry.retries).await? {
            Ok(written) => return Ok(Ok(written)),
            Err(refusal) => refusal,
        };
        if let Err(refusal) = retry.again(block, phase, metrics, refusal).await {
            return Ok(Err(refusal));
        }
    }
}

#[cfg(test)]
mod revision_retry_tests {
    use super::*;
    use crate::ledger::ObservedRevisionChanged;

    const RACE: &str = "payout revision changed while observing chain state";

    fn race() -> anyhow::Error {
        anyhow::Error::from(ObservedRevisionChanged {
            expected: 7,
            current: 8,
        })
        .context("landing the candidate")
    }

    fn counted(metrics: &Metrics, phase: &str, outcome: &str) -> String {
        let series = format!(
            "qbit_prism_post_offer_revision_races_total{{phase=\"{phase}\",outcome=\"{outcome}\"}} "
        );
        metrics
            .render()
            .lines()
            .find_map(|line| line.strip_prefix(series.as_str()).map(str::to_owned))
            .unwrap_or_else(|| panic!("no {series}sample"))
    }

    /// #630: only the typed fence refusal is a race, found under the context
    /// its callers add; an untyped error with the same words is a failure and
    /// is returned unchanged. A race is retried `REVISION_RACE_RETRIES` times
    /// per phase, each after a jittered backoff that doubles, and the next
    /// one is returned with the spent budget named and still typed, so its
    /// reason still ends with the fence's message. Each retry and the spent
    /// budget are counted under the phase.
    #[tokio::test(start_paused = true)]
    async fn only_a_typed_race_is_retried_and_only_within_the_attempt_budget() {
        let metrics = Metrics::default();
        let mut retry = RevisionRetry::default();
        let untyped = retry
            .again(
                "block",
                RevisionRacePhase::Settlement,
                &metrics,
                anyhow::anyhow!(RACE),
            )
            .await
            .expect_err("an untyped error was retried");
        assert_eq!(format!("{untyped:#}"), RACE);
        for retried in 0..REVISION_RACE_RETRIES {
            let started = tokio::time::Instant::now();
            retry
                .again("block", RevisionRacePhase::Settlement, &metrics, race())
                .await
                .expect("a race within the budget was not retried");
            let base = REVISION_RACE_BACKOFF * (1 << retried);
            let waited = started.elapsed();
            assert!(
                waited >= base / 2 && waited <= base * 3 / 2,
                "retry {retried} waited {waited:?}, outside {base:?} ±50%"
            );
        }
        let spent = retry
            .again("block", RevisionRacePhase::Settlement, &metrics, race())
            .await
            .expect_err("a race past the budget was retried");
        let reason = format!("{spent:#}");
        assert!(
            reason.starts_with("the post-offer settlement lost a payout revision race and is not retried again: all 3 of its retries are used")
                && reason.ends_with(RACE),
            "{reason}"
        );
        assert!(spent.downcast_ref::<ObservedRevisionChanged>().is_some());
        assert_eq!(counted(&metrics, "settlement", "retried"), "3");
        assert_eq!(counted(&metrics, "settlement", "spent"), "1");
        assert_eq!(counted(&metrics, "landing", "retried"), "0");
    }

    /// The phase's deadline runs from its first lost race, as the phase
    /// drives it: an attempt that takes longer than the deadline before its
    /// first refusal (a slow verification, or a write waiting on the
    /// settlement lock) is still retried, and once the deadline from that
    /// first refusal has passed no retry starts, with retries left. A budget
    /// whose clock started anywhere earlier, such as when the phase began,
    /// fails the first half.
    #[tokio::test(start_paused = true)]
    async fn the_phase_deadline_runs_from_its_first_lost_race() {
        let metrics = Metrics::default();
        let attempts = std::cell::Cell::new(0);
        let written =
            through_revision_races("block", RevisionRacePhase::Landing, &metrics, |retries| {
                attempts.set(attempts.get() + 1);
                async move {
                    Ok(if retries == 0 {
                        tokio::time::advance(REVISION_RACE_DEADLINE * 2).await;
                        Err(race())
                    } else {
                        Ok(retries)
                    })
                }
            })
            .await
            .expect("the attempt failed")
            .expect("a first race after a slow attempt was not retried");
        assert_eq!((written, attempts.get()), (1, 2));

        let first_refusal = std::cell::Cell::new(None);
        let refused =
            through_revision_races("block", RevisionRacePhase::Landing, &metrics, |retries| {
                if retries == 0 {
                    first_refusal.set(Some(tokio::time::Instant::now()));
                }
                async move {
                    if retries > 0 {
                        tokio::time::advance(REVISION_RACE_DEADLINE / 2).await;
                    }
                    Ok::<Result<()>, anyhow::Error>(Err(race()))
                }
            })
            .await
            .expect("the attempt failed")
            .expect_err("a race past the deadline was retried");
        let reason = format!("{refused:#}");
        assert!(
            reason.contains("is not retried again: its 60 s retry deadline from the first lost race has passed, after 2 of at most 3 retries"),
            "{reason}"
        );
        assert!(first_refusal.get().unwrap().elapsed() >= REVISION_RACE_DEADLINE);
        assert_eq!(counted(&metrics, "landing", "retried"), "3");
        assert_eq!(counted(&metrics, "landing", "spent"), "1");
    }

    /// A race lost just before the deadline, with retries left, starts no
    /// retry: its backoff is clipped to the time left and ends at the
    /// deadline, and the deadline is checked again then (Codex P2 on #798).
    #[tokio::test(start_paused = true)]
    async fn a_race_lost_just_before_the_deadline_starts_no_retry() {
        let metrics = Metrics::default();
        let attempts = std::cell::Cell::new(0);
        let first_refusal = std::cell::Cell::new(None);
        let refused = through_revision_races(
            "block",
            RevisionRacePhase::Settlement,
            &metrics,
            |retries| {
                attempts.set(attempts.get() + 1);
                let now = tokio::time::Instant::now();
                let first = *first_refusal.get().get_or_insert(now);
                first_refusal.set(Some(first));
                async move {
                    if retries > 0 {
                        let just_before = first + REVISION_RACE_DEADLINE - Duration::from_millis(1);
                        tokio::time::advance(just_before.saturating_duration_since(now)).await;
                    }
                    Ok::<Result<()>, anyhow::Error>(Err(race()))
                }
            },
        )
        .await
        .expect("the attempt failed")
        .expect_err("a race past the deadline was retried");
        let reason = format!("{refused:#}");
        assert_eq!(
            attempts.get(),
            2,
            "a retry started at the deadline: {reason}"
        );
        assert!(
            reason.contains("is not retried again: its 60 s retry deadline from the first lost race has passed, after 1 of at most 3 retries"),
            "{reason}"
        );
        assert_eq!(counted(&metrics, "settlement", "retried"), "1");
        assert_eq!(counted(&metrics, "settlement", "spent"), "1");
    }

    /// An attempt's outer error is returned at once, and a refusal that is
    /// not a race comes back as the inner error, unchanged and not retried.
    #[tokio::test(start_paused = true)]
    async fn the_phase_retries_nothing_but_a_lost_race() {
        let metrics = Metrics::default();
        let attempts = std::cell::Cell::new(0);
        let failed =
            through_revision_races("block", RevisionRacePhase::Settlement, &metrics, |_| {
                attempts.set(attempts.get() + 1);
                async { Err::<Result<()>, _>(anyhow::anyhow!("the node did not answer")) }
            })
            .await
            .expect_err("an outer error was not returned");
        assert_eq!(
            (format!("{failed:#}").as_str(), attempts.get()),
            ("the node did not answer", 1)
        );
        let refused =
            through_revision_races("block", RevisionRacePhase::Settlement, &metrics, |_| {
                attempts.set(attempts.get() + 1);
                async {
                    Ok::<Result<()>, anyhow::Error>(Err(anyhow::anyhow!("its block is confirmed")))
                }
            })
            .await
            .expect("a refusal became an outer error")
            .expect_err("a refusal was written");
        assert_eq!(
            (format!("{refused:#}").as_str(), attempts.get()),
            ("its block is confirmed", 2)
        );
        assert_eq!(counted(&metrics, "settlement", "retried"), "0");
        assert_eq!(counted(&metrics, "settlement", "spent"), "0");
    }
}

/// What [`Coordinator::land_offered`] did with an offered block's audit.
enum Landing {
    /// The audit is durable.
    Landed,
    /// The landing was refused, with the reason the caller settles the row
    /// with.
    Refused(String),
    /// A landing retried after a lost payout-revision race (#630) found the
    /// block no longer active, with this tip: nothing landed, and the row
    /// awaits reconciliation like any block not active after its offer.
    LeftActiveChain(String),
}

/// What the settlement phase after a landing wrote, applied by its caller
/// once the write has committed.
enum Settled {
    /// Finished `submitted`; whether this commit was the block's first
    /// confirmation.
    Finished(bool),
    /// Settled `orphaned`, with the chain's evidence.
    Orphaned(String),
    /// Neither: the block is not active and no orphan is proven yet.
    NotActive,
}

/// Why a claim's window read or rebuild did not produce parts. Every variant
/// is recoverable and none abandons a candidate: after the offer the attempt
/// settles in `reconciliation` with the reason and is retried without any
/// RPC; before the offer (an active block found by the pre-offer probe) the
/// row is rescheduled through `retry_candidate`.
#[derive(Debug)]
enum RebuildFailure {
    /// Fail this attempt with a reason; a later attempt may succeed.
    Retry(String),
    /// Under a `Current` read, the current balances are not the reference's,
    /// so the current set is not the one the block's coinbase commits to.
    PriorBalancesChanged,
    /// Under an `AsIssued` read, no snapshot row holds the reference's set.
    /// The caller may fall back to a `Current` read, which proves the digest
    /// itself before it returns any balances.
    BalanceSnapshotMissing,
}

/// Why an operator recovery (#418) stopped short of finishing its row. Each
/// variant is a stop the operator reads, not a failure of the machinery.
/// After confirmed cleanup the row is left recoverable with the reason in
/// `last_error`, and the command maps the variant to its exit status. Node,
/// database and unconfirmed cleanup errors propagate as failures instead.
#[derive(Debug, thiserror::Error)]
pub enum RecoveryStop {
    /// The node does not hold the block on its active chain. Nothing is
    /// offered: a block the node never accepted stays the coordinator's, and
    /// a block a reorg removed stays in reconciliation.
    #[error("not on the active chain: {0}")]
    NotActive(String),
    /// The identity check or the landing refused the row, for the reason.
    #[error("{0}")]
    Refused(String),
    /// The operator's one deadline expired.
    #[error("the recovery deadline expired")]
    Deadline,
}

/// The reason a claim gives for a window this primary does not hold
/// ([`crate::ledger::WindowHolding::NotHeld`]): its last row is absent or is
/// another share, so the read failure is lost or reissued history, never
/// pruning or corruption. The block cannot land here; it is on chain, and
/// the HA reference's runbook reconciles it as an accounting loss (#619).
fn window_not_held_reason(window: &WindowRef, error: &WindowError) -> String {
    let range = window.shares.map_or_else(
        || "empty".to_owned(),
        |range| format!("{}..={}", range.first_share_seq, range.last_share_seq),
    );
    format!(
        "window not held by this primary: {error}; its last row is absent or is another share credited after anchor {}, so window {range}'s rows were lost or reissued by an asynchronous promotion, not pruned or corrupt (#619: the block cannot land here; reconcile it as an accounting loss)",
        window.anchor_ms
    )
}

/// Map a window read error to the claim's action. A database error is not
/// mapped: it propagates to `submit_loop`, whose retry releases the claim.
fn classify_window_error(error: WindowError) -> Result<RebuildFailure> {
    Ok(match error {
        WindowError::PriorBalancesChanged { .. } => RebuildFailure::PriorBalancesChanged,
        WindowError::BalanceSnapshotMissing { .. } => RebuildFailure::BalanceSnapshotMissing,
        WindowError::Incomplete { expected, got } => RebuildFailure::Retry(format!(
            "window range incomplete: expected {expected} shares, read {got}; rows pruned or missing, or a different predicate (#268 owns recovery)"
        )),
        WindowError::SnapshotDigestMismatch { expected, actual } => {
            RebuildFailure::Retry(format!(
                "window snapshot digest mismatch: reference {} read {}; corruption or a reference built from different bytes",
                hex::encode(expected),
                hex::encode(actual)
            ))
        }
        WindowError::Decode(error) => {
            RebuildFailure::Retry(format!("window decode error: {error:#}; corruption"))
        }
        // A cancelled or panicked blocking hand-off found nothing wrong with
        // any row or digest: retryable, with its own alert, and never the
        // corruption or abandon path.
        WindowError::TaskFailed(error) => RebuildFailure::Retry(format!(
            "window read blocking task cancelled or failed: {error}; retrying, not corruption"
        )),
        WindowError::Database(error) => return Err(error.into()),
    })
}

/// Release a rebuilt window off the runtime. Dropping a 400,000-share window
/// on a runtime worker would stall candidate-lease heartbeats and share
/// processing, so every path, early returns included, hands it to a blocking
/// thread instead.
struct OffRuntime<T: Send + 'static> {
    value: Option<T>,
    then: Option<Box<dyn FnOnce() + Send>>,
}

impl<T: Send + 'static> OffRuntime<T> {
    fn new(value: T) -> Self {
        Self {
            value: Some(value),
            then: None,
        }
    }

    /// Run `then` on the same blocking thread once the value is dropped.
    fn then(mut self, then: impl FnOnce() + Send + 'static) -> Self {
        self.then = Some(Box::new(then));
        self
    }
}

impl<T: Send + 'static> std::ops::Deref for OffRuntime<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.value.as_ref().expect("owned until dropped")
    }
}

impl<T: Send + 'static> Drop for OffRuntime<T> {
    fn drop(&mut self) {
        if let Some(value) = self.value.take() {
            let then = self.then.take();
            let release = move || {
                drop(value);
                if let Some(then) = then {
                    then();
                }
            };
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    runtime.spawn_blocking(release);
                }
                Err(_) => release(),
            }
        }
    }
}

/// How many `Ledger::read_window` calls may hold a pool connection at once:
/// `clamp(database_max_connections - 2, 1, build_workers)`.
///
/// Two connections are always left over, so a share append and the
/// candidate-lease heartbeat never wait out the pool's 15 s acquire timeout
/// behind multi-page window reads; a failed heartbeat drops recoverable claim
/// work. The issued-job batcher's transactions also draw on what is left
/// over, one before #860; [`issued_batch_flights`] adds a second only where
/// two connections still remain beside it. The ceiling is `build_workers`,
/// because a caller holds its `build_slots` permit across the read, so no
/// more reads can be in flight than there are build slots. The floor is 1:
/// one read at a time still makes progress, and
/// `PRISM_DATABASE_MAX_CONNECTIONS` can be as low as 4 while the pool itself
/// is opened with at least 2 connections.
fn window_read_permits(database_connections: u32, build_workers: usize) -> usize {
    usize::try_from(database_connections)
        .unwrap_or(usize::MAX)
        .saturating_sub(2)
        .clamp(1, build_workers.max(1))
}

/// How many issued-job batch transactions may hold a pool connection at once
/// (#860): the connections the pool leaves beside [`window_read_permits`],
/// less two, between 1 and the batcher's `IN_FLIGHT` (2). That is two when at
/// least four are left beside window reads, otherwise one, as before #860.
///
/// The connections left over beside window reads and batches are for a share
/// append and the candidate-lease heartbeat. A second batch never takes that
/// leftover below two; where one batch already leaves fewer, the batcher
/// stays at one, so nothing there changes.
fn issued_batch_flights(database_connections: u32, build_workers: usize) -> usize {
    usize::try_from(database_connections)
        .unwrap_or(usize::MAX)
        .saturating_sub(window_read_permits(database_connections, build_workers))
        .saturating_sub(2)
        .clamp(1, issued_batcher::IN_FLIGHT)
}

fn protocol_error(reason: &'static str, message: &str) -> StratumError {
    let code = match reason {
        "stale-job" | "unknown-job" | "pool-closed" => 21,
        "duplicate-share" => 22,
        "low-difficulty" => 23,
        _ => 20,
    };
    StratumError::new(code, message, reason)
}

/// The reason id of a refusal whose cause lies with the ledger database, not
/// the node (#581): a lock, a full connection pool, a stalled or failed
/// statement, PostgreSQL down. Kept apart from `backend-rpc-unavailable` so
/// the reason-labelled rejection counters and alerts name the right
/// dependency.
const DATABASE_UNAVAILABLE: &str = "backend-database-unavailable";

/// Refuse a submission or session whose backend dependency failed, naming
/// that dependency: `backend-database-unavailable` when a ledger statement
/// failed (a SQLx error anywhere in the chain, which every statement's
/// failure carries, `WindowError::Database` and a halted or read-only
/// cluster's empty row included), otherwise `backend-rpc-unavailable`.
/// Corrupt or changed stored data and a failed blocking task are not the
/// database being unavailable and keep the older label. The error itself is
/// passed on unchanged, so its logs and downcasts read as before.
fn backend_refusal(error: &anyhow::Error, message: &str) -> StratumError {
    let database = error.chain().any(|cause| cause.is::<sqlx::Error>());
    protocol_error(
        if database {
            DATABASE_UNAVAILABLE
        } else {
            "backend-rpc-unavailable"
        },
        message,
    )
}

fn template_parent_height(candidate_height: u64) -> Result<u64> {
    candidate_height
        .checked_sub(1)
        .context("candidate block height must be positive")
}

/// Convert qbit/kweight to bits/kweight, rounding a positive sub-bit remainder
/// upward without introducing binary floating-point error into the fee policy.
fn fee_estimate_bits(value: &Value) -> Result<u64> {
    let text = match value {
        Value::Number(number) => number.to_string(),
        Value::String(text) => text.clone(),
        _ => anyhow::bail!("invalid CTV market fee estimate"),
    };
    ensure!(
        text.len() <= 4096,
        "CTV fee estimate exceeds decimal length limit"
    );
    // Validate number strings with the same decimal grammar as JSON numbers.
    // arbitrary_precision preserves their exact coefficient and exponent.
    let decimal = text
        .parse::<serde_json::Number>()
        .context("invalid CTV market fee decimal")?
        .to_string();
    ensure!(
        !decimal.starts_with('-'),
        "CTV market fee estimate must be positive"
    );
    let (mantissa, exponent) = match decimal.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (
            mantissa,
            exponent
                .parse::<i64>()
                .context("CTV fee exponent overflow")?,
        ),
        None => (decimal.as_str(), 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_start_matches('0');
    ensure!(
        !significant.is_empty(),
        "CTV market fee estimate must be positive"
    );
    let power = exponent
        .checked_add(8)
        .and_then(|power| power.checked_sub(fraction.len() as i64))
        .context("CTV fee exponent overflow")?;
    let coefficient = significant.parse::<BigUint>()?;
    let amount = if power >= 0 {
        ensure!(
            power <= 19 && significant.len() as i64 + power <= 20,
            "CTV fee rate overflow"
        );
        coefficient * BigUint::from(10u8).pow(power as u32)
    } else {
        let places = power.unsigned_abs();
        if places >= significant.len() as u64 {
            // Any positive amount strictly below one bit rounds up to one.
            // This also avoids allocating enormous powers for tiny exponents.
            return Ok(1);
        }
        let divisor = BigUint::from(10u8).pow(places as u32);
        (coefficient + &divisor - BigUint::from(1u8)) / divisor
    };
    amount.to_u64().context("CTV fee rate overflow")
}

#[derive(Debug)]
pub(crate) struct ValidatedFeePolicy {
    policy: FanoutFeeRatePolicy,
    floor: u64,
    /// When the `getmempoolinfo` that produced `floor` was sent (#622).
    floor_requested: Instant,
}

pub(crate) async fn validated_ctv_fee_policy(
    rpc: &Rpc,
    configured: Option<FanoutFeeRatePolicy>,
    premium_bps: u64,
) -> Result<ValidatedFeePolicy> {
    let policy = if let Some(policy) = configured {
        policy
    } else {
        let estimate = rpc.call("estimatesmartfee", json!([2])).await?;
        let bits = fee_estimate_bits(&estimate["feerate"]).context("CTV fee estimate unavailable; configure PRISM_CTV_FANOUT_FEE_MARKET_RATE_BITS_PER_1000_WEIGHT")?;
        FanoutFeeRatePolicy::new(bits, premium_bps)
    };
    let (required_rate, floor_requested) = relay_fee_floor(rpc).await?;
    validate_fee_floor(policy, required_rate)?;
    Ok(ValidatedFeePolicy {
        policy,
        floor: required_rate,
        floor_requested,
    })
}

/// The connected node's relay fee floor, in bits per 1,000 weight: the higher
/// of `minrelaytxfee` and `mempoolminfee`, with when its request was sent, so
/// reads order by the observation itself (#622).
async fn relay_fee_floor(rpc: &Rpc) -> Result<(u64, Instant)> {
    let requested = Instant::now();
    let mempool = rpc.call("getmempoolinfo", json!([])).await?;
    ensure!(mempool.is_object(), "getmempoolinfo returned non-object");
    let mut required_rate = None;
    for name in ["minrelaytxfee", "mempoolminfee"] {
        if let Some(value) = mempool.get(name).filter(|value| !value.is_null()) {
            let floor = fee_estimate_bits(value)
                .with_context(|| format!("invalid getmempoolinfo.{name} fee floor"))?;
            required_rate = Some(required_rate.map_or(floor, |current: u64| current.max(floor)));
        }
    }
    let required_rate = required_rate.context("getmempoolinfo did not report a relay fee floor")?;
    Ok((required_rate, requested))
}

fn validate_fee_floor(policy: FanoutFeeRatePolicy, required_rate: u64) -> Result<()> {
    ensure!(
        policy.market_fee_rate_sats_per_1000_weight >= required_rate,
        "PRISM CTV fanout fee rate is below the connected node relay floor: configured={} required={required_rate} bits/1000 weight",
        policy.market_fee_rate_sats_per_1000_weight
    );
    // The configured premium is a multiplier, and can be less than 1x. Check
    // its exact effective rate as well, without rounding a discounted rate up.
    ensure!(
        u128::from(policy.market_fee_rate_sats_per_1000_weight) * u128::from(policy.premium_bps)
            >= u128::from(required_rate) * 10_000,
        "PRISM CTV fanout fee premium reduces the effective fee below the connected node relay floor"
    );
    Ok(())
}

impl Coordinator {
    /// Start a `run` frontend's coordinator: validate the node and the
    /// configuration, register the frontend with a `starting` heartbeat and
    /// pin or verify the cluster fingerprint.
    pub async fn new(config: Config, metrics: Arc<crate::metrics::Metrics>) -> Result<Arc<Self>> {
        Self::connect(config, metrics, true).await
    }

    /// Start a one-shot command's coordinator (`self-check`, `broadcast-ctv`).
    /// Every gate of [`Coordinator::new`] still applies: the node's genesis
    /// and chain, the schema and capability checks, the halt guard and the
    /// cluster fingerprint. The difference is [`Ledger::connect_tool`] in
    /// place of the registering connection: the command writes no heartbeat,
    /// so its exit leaves no frontend row behind and a live frontend sharing
    /// its instance ID is not touched. Claims it takes remain fenced by their
    /// own tokens.
    pub async fn new_tool(
        config: Config,
        metrics: Arc<crate::metrics::Metrics>,
    ) -> Result<Arc<Self>> {
        Self::connect(config, metrics, false).await
    }

    async fn connect(
        mut config: Config,
        metrics: Arc<crate::metrics::Metrics>,
        register_frontend: bool,
    ) -> Result<Arc<Self>> {
        if let Some(threads) = config.refresh_build_threads {
            qbit_prism::parallel::configure_builder_threads(threads)
                .context("PRISM_REFRESH_BUILD_THREADS")?;
        }
        let rpc = Rpc::new(
            config.rpc_url.clone(),
            config.rpc_user.clone(),
            config.rpc_password.clone(),
            config.rpc_timeout,
        )?;
        // #291: whatever calls it, a held frontend's node client and every
        // wallet client made from it refuse to relay a block or a transaction.
        let rpc = if config.block_submit_enabled {
            rpc
        } else {
            rpc.without_relay()
        };
        if let Some(address) = &config.fee_address {
            let program = pool_fee_address_program(&rpc, address).await?;
            config
                .payout_policy
                .pool_fee_policy
                .as_mut()
                .context("missing fee policy")?
                .p2mr_program_hex = program;
        }
        let genesis = rpc.call("getblockhash", json!([0])).await?;
        config.verify_genesis(genesis.as_str().context("qbit genesis hash missing")?)?;
        let info = rpc.call("getblockchaininfo", json!([])).await?;
        let configured_chain = match config.chain.as_str() {
            "mainnet" => "main",
            "testnet" => "test",
            other => other,
        };
        let actual_chain = info["chain"]
            .as_str()
            .context("qbit chain identity missing")?;
        ensure!(
            actual_chain == configured_chain
                || (configured_chain == "testnet3" && actual_chain == "test"),
            "configured QBIT_CHAIN differs from connected node"
        );
        let ledger = Arc::new(if register_frontend {
            Ledger::connect_with_metrics(
                &config.database_url,
                config.instance_id.clone(),
                config.database_connections,
                config.initialize_schema,
                Some(metrics.clone()),
            )
            .await?
        } else {
            Ledger::connect_tool(
                &config.database_url,
                config.instance_id.clone(),
                config.database_connections,
                config.initialize_schema,
                Some(metrics.clone()),
            )
            .await?
        });
        if !config.initialize_schema {
            let ready: bool = sqlx::query_scalar(
                "SELECT count(*)=2 FROM qbit_prism_schema_migrations WHERE version IN (7,9)",
            )
            .fetch_one(&ledger.pool)
            .await
            .context("schema migrations table missing; initialize the Prism schema")?;
            ensure!(
                ready,
                "Prism schema migrations 007 and 009 are required for mining startup"
            );
        }
        if let Some(dual) = &config.dual_writer {
            ledger.set_dual_writer_identity(dual.identity)?;
            ledger.set_coinbase_layout(config.coinbase_tag.as_bytes(), config.extranonce2_size)?;
        }
        // Keep a frontend's initial heartbeat non-quiescent if configuration
        // fails. Another live incarnation may share this instance ID, so this
        // rejected startup cannot safely publish `stopped` for the shared row.
        // A one-shot command wrote no heartbeat and has nothing to retract.
        ledger
            .configure(
                &config.fingerprint(genesis.as_str().context("invalid genesis hash")?)?,
                &local_signer_keys(&config)?,
            )
            .await?;
        // Read through the ledger pool, so this is the value its sessions run
        // with. PostgreSQL reports it in milliseconds; zero disables it.
        let statement_timeout: i64 = sqlx::query_scalar(
            "SELECT setting::bigint FROM pg_settings WHERE name='statement_timeout'",
        )
        .fetch_one(&ledger.pool)
        .await
        .context("reading the ledger sessions' statement_timeout")?;
        let statement_timeout = u64::try_from(statement_timeout)
            .ok()
            .filter(|millis| *millis > 0)
            .map(Duration::from_millis);
        let (refresh, _) = watch::channel(0);
        let peer_ingest = match &config.dual_writer {
            Some(dual) => crate::peer_sync::PeerIngestWait::new(dual)?,
            None => None,
        };
        let dual_writer = config
            .dual_writer
            .as_ref()
            .map(|dual| crate::readiness::dual_writer::DualWriterReadiness::new(dual.identity));
        Ok(Arc::new(Self {
            metrics,
            build_slots: Arc::new(Semaphore::new(config.build_workers)),
            resume_flights: compact_resume::ResumeFlights::new(config.build_workers),
            clocked_flights: clocked_flight::ClockedFlights::default(),
            window_reads: Arc::new(Semaphore::new(window_read_permits(
                config.database_connections,
                config.build_workers,
            ))),
            issued_batcher: issued_batcher::IssuedBatcher::new(
                ledger.clone(),
                issued_batch_flights(config.database_connections, config.build_workers),
            ),
            config: Arc::new(config),
            submit_ledger: ledger.clone(),
            work_ledger: ledger.clone(),
            ledger,
            rpc,
            refresh,
            prepared: Arc::new(RwLock::new(None)),
            wake: Notify::new(),
            accepted: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            blocks: AtomicU64::new(0),
            readiness: Arc::new(RwLock::new(ReadinessState::default())),
            observed_tip: Arc::new(RwLock::new(TipState::default())),
            last_error: RwLock::new(None),
            refreshed_at: std::sync::Mutex::new(Instant::now()),
            refresh_lock: Mutex::new(RefreshState::default()),
            refresh_in_flight: std::sync::Mutex::new(None),
            identities: payout_identity::PayoutIdentities::new(),
            chain_cache: Mutex::new(None),
            statement_timeout,
            #[cfg(test)]
            offer_probe: Default::default(),
            #[cfg(test)]
            offer_reserved_probe: Default::default(),
            #[cfg(test)]
            build_job_probe: Default::default(),
            offer_sections: Default::default(),
            landing_trim: Default::default(),
            submission_hold: Default::default(),
            peer_sync: Default::default(),
            shutdown_signal: Default::default(),
            peer_ingest,
            finder_liveness: Default::default(),
            dual_writer,
        }))
    }

    async fn fee_policy(&self) -> Result<Option<FanoutFeeRatePolicy>> {
        if !self.config.ctv_enabled {
            return Ok(None);
        }
        let validated = match validated_ctv_fee_policy(
            &self.rpc,
            self.config.ctv_fee,
            self.config.ctv_fee_premium_bps,
        )
        .await
        {
            Ok(validated) => {
                // Admission uses the latest observed floor even while a new
                // bundle is being built. Replaced jobs retain their own fee.
                // A block-wait floor read sent after this one may already be
                // recorded (#622): the policy must meet the floor that is
                // kept, not only the one this read returned.
                let mut readiness = self.readiness.write().await;
                readiness.record_fee_floor(validated.floor, validated.floor_requested);
                let floor = readiness.ctv_fee_floor.unwrap_or(validated.floor);
                drop(readiness);
                validate_fee_floor(validated.policy, floor).map(|()| validated.policy)
            }
            Err(error) => Err(error),
        };
        match validated {
            Ok(policy) => Ok(Some(policy)),
            Err(error) => {
                self.invalidate_readiness().await;
                Err(error)
            }
        }
    }

    async fn ensure_job_fee_current(&self, fee: Option<FanoutFeeRatePolicy>) -> Result<()> {
        if self.config.ctv_enabled {
            let floor = self
                .readiness
                .read()
                .await
                .ctv_fee_floor
                .context("live CTV relay floor is unavailable")?;
            validate_fee_floor(fee.context("job CTV fee policy missing")?, floor)?;
        }
        Ok(())
    }

    async fn ready_chain_info(&self) -> Result<Value> {
        self.observe_chain_info(false).await
    }

    async fn observe_chain_info(&self, from_refresh: bool) -> Result<Value> {
        // Read before the node call, so a revocation while it is in flight
        // wins. Renewal is opportunistic: never wait for readiness here, and
        // skip it when a writer holds it; the next poll renews.
        let epoch = from_refresh
            .then(|| self.readiness.try_read().ok().map(|state| state.generation))
            .flatten();
        let (info, poll) = self.poll_chain_info(from_refresh, epoch).await?;
        if let Some(poll) = poll {
            self.renew_readiness_from_poll(&poll).await;
        }
        Ok(info)
    }

    /// [`Self::observe_chain_info`] without its readiness renewal, for a
    /// refresh, which renews from its own poll only once its chain
    /// observation agreed and it read the relay floor. `epoch` is the
    /// readiness generation read before this call, if any; without one the
    /// poll cannot renew.
    async fn poll_chain_info(
        &self,
        from_refresh: bool,
        epoch: Option<u64>,
    ) -> Result<(Value, Option<TipPoll>)> {
        let sequence = self.observed_tip.write().await.reserve();
        let requested = Instant::now();
        let result = crate::readiness::chain_info_with_metrics(
            &self.rpc,
            &self.config.chain,
            self.config.min_peers,
            Some(&self.metrics),
        )
        .await
        .and_then(|info| {
            let hash = tip_observation::tip_hash(&info["bestblockhash"])
                .context("qbit did not report a valid tip hash")?
                .to_owned();
            Ok((info, hash))
        });
        match result {
            Ok((info, hash)) => {
                self.observed_tip
                    .write()
                    .await
                    .observe(&hash, sequence, from_refresh);
                let poll = epoch.map(|epoch| TipPoll {
                    epoch,
                    sequence,
                    hash,
                    requested,
                });
                Ok((info, poll))
            }
            Err(error) => {
                // An observed unsafe node state closes admission immediately;
                // a previous successful poll must not keep work trusted.
                self.invalidate_readiness().await;
                Err(error)
            }
        }
    }

    /// A poll outside a refresh (the block wait's) carries no relay floor.
    /// Under CTV settlement it re-reads the floor before renewing; a failed
    /// read leaves readiness to age, without revoking it, as a refresh's
    /// failed fee read would. Only a poll that found the published tip pays
    /// for the read.
    async fn renew_readiness_from_poll(&self, poll: &TipPoll) {
        if self.config.ctv_enabled
            && self
                .observed_tip
                .read()
                .await
                .polled_published(&poll.hash, poll.sequence)
        {
            match relay_fee_floor(&self.rpc).await {
                Ok((floor, requested)) => {
                    let prepared = self.prepared.read().await;
                    let mut readiness = self.readiness.write().await;
                    readiness.record_fee_floor(floor, requested);
                    // A kept floor above the published fee retires that work,
                    // as a refresh's fee read would: revoke readiness, so a
                    // job or share admitted against the old floor fences on
                    // the changed generation instead of completing.
                    if prepared
                        .as_deref()
                        .and_then(|work| work.fee)
                        .zip(readiness.ctv_fee_floor)
                        .is_some_and(|(fee, floor)| validate_fee_floor(fee, floor).is_err())
                    {
                        readiness.revoke();
                        return;
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "relay floor unavailable; readiness not renewed");
                    return;
                }
            }
        }
        self.renew_readiness(poll).await;
    }

    /// A refresh-grade poll that found the published tip proves what readiness
    /// stands for, the node's tip within the health timeout, whether or not
    /// the rebuild that follows it finishes in time (#622). It only renews:
    /// revoked readiness waits for a refresh that revalidates everything, as
    /// before. It also never renews across a revocation that raced the poll,
    /// once a newer observation found another tip, for work on another
    /// parent, for a template the reuse path would refuse as too old, after
    /// a refresh found the cluster on a heavier chain, or, under CTV
    /// settlement, without a relay floor read no older than the poll that
    /// the work's fee still meets, so work that cannot be rebuilt in time
    /// still ages out of admission and health. The stamp is when the poll
    /// was sent, the earliest instant its answer describes.
    async fn renew_readiness(&self, poll: &TipPoll) {
        // Most polls that cannot renew fail here, without touching readiness.
        if !self
            .observed_tip
            .read()
            .await
            .polled_published(&poll.hash, poll.sequence)
        {
            return;
        }
        let prepared = self.prepared.read().await;
        let mut readiness = self.readiness.write().await;
        let tip = self.observed_tip.read().await;
        let floor_current = !self.config.ctv_enabled
            || readiness
                .ctv_fee_floor_read
                .is_some_and(|read| read >= poll.requested);
        let current = prepared.as_deref().is_some_and(|work| {
            work.template["previousblockhash"].as_str() == Some(poll.hash.as_str())
                && crate::readiness::validate_template_age(
                    &work.template,
                    self.config.template_max_age,
                )
                .is_ok()
                && (!self.config.ctv_enabled
                    || work
                        .fee
                        .zip(readiness.ctv_fee_floor)
                        .is_some_and(|(fee, floor)| validate_fee_floor(fee, floor).is_ok()))
        });
        if readiness.generation == poll.epoch
            && readiness.poll_renews
            && floor_current
            && current
            && tip.polled_published(&poll.hash, poll.sequence)
        {
            if let Some(last_poll) = readiness.last_poll.as_mut() {
                *last_poll = (*last_poll).max(poll.requested);
            }
        }
    }

    async fn invalidate_readiness(&self) {
        self.readiness.write().await.revoke();
    }

    async fn ensure_template_fresh(&self, template: &Value) -> Result<()> {
        let result =
            crate::readiness::validate_template_age(template, self.config.template_max_age);
        if result.is_err() {
            self.invalidate_readiness().await;
        }
        result
    }

    async fn ready_tip(&self, tip: &str) -> Result<Value> {
        let info = self.ready_chain_info().await?;
        ensure!(
            info["bestblockhash"].as_str() == Some(tip),
            "tip changed during node readiness proof"
        );
        Ok(info)
    }

    /// Reconcile against one coherent tip. Every frontend observes prepared
    /// parents before building a descendant with its carry-forward snapshot.
    pub async fn reconcile(&self, tip: &str, tip_height: u64, revision: i64) -> Result<()> {
        let blocks = on_database(self.work_ledger.pool_blocks()).await?;
        let mut cache = self.chain_cache.lock().await;
        let extends = if let Some(previous) = cache.as_ref() {
            tip_height >= previous.height
                && (tip == previous.tip
                    || self
                        .rpc
                        .call("getblockhash", json!([previous.height]))
                        .await?
                        .as_str()
                        == Some(&previous.tip))
        } else {
            false
        };
        let mut observations = Vec::with_capacity(blocks.len());
        let mut landing_targets = Vec::new();
        let mut mature_height = 0;
        for block in blocks {
            ensure!(
                block.maturity_state != "mature" || block.height <= tip_height,
                "node is behind a mature accounting checkpoint"
            );
            let known = cache
                .as_ref()
                .filter(|previous| extends && block.height <= previous.height)
                .and_then(|previous| previous.observations.get(&block.block_hash))
                .copied();
            let active = if block.height > tip_height {
                false
            } else {
                match known {
                    Some(active) => active,
                    None => {
                        self.rpc
                            .call("getblockhash", json!([block.height]))
                            .await?
                            .as_str()
                            == Some(&block.block_hash)
                    }
                }
            };
            if active && block.maturity_state == "mature" {
                mature_height = mature_height.max(block.height);
            }
            if active && block.maturity_state != "mature" {
                landing_targets.push((
                    block.block_hash.clone(),
                    block.height,
                    block.chain_state == "confirmed",
                ));
            }
            observations.push(BlockObservation {
                block_hash: block.block_hash,
                active,
            });
        }
        ensure!(
            self.rpc.call("getbestblockhash", json!([])).await?.as_str() == Some(tip),
            "tip changed during reconciliation"
        );
        self.ready_tip(tip).await?;
        for (hash, height, confirmed) in &landing_targets {
            if *confirmed {
                self.metrics
                    .accepted_landed_block(hash, *height, *height == tip_height);
            } else {
                self.metrics.accepted_block(hash, *height);
            }
        }
        // Reconciliation and settlement both count the block's durable first
        // confirmation, regardless of the outbox state at that moment.
        let first_confirmations = on_database(self.work_ledger.reconcile(
            &observations,
            tip_height,
            revision,
        ))
        .await?;
        self.metrics.revision_work_matured(mature_height);
        self.blocks
            .fetch_add(first_confirmations, Ordering::Relaxed);
        *cache = Some(ChainCache {
            tip: tip.into(),
            height: tip_height,
            observations: observations
                .into_iter()
                .map(|row| (row.block_hash, row.active))
                .collect(),
        });
        Ok(())
    }

    pub async fn refresh_once(&self) -> Result<()> {
        let observation = self.metrics.revision_work_refresh();
        let result = self.refresh_once_inner().await;
        if result.is_ok() {
            observation.succeeded();
            *self
                .refreshed_at
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Instant::now();
        }
        result
    }

    /// Age of the readiness proof admission reads (#622): the last refresh,
    /// or refresh-grade poll on the published tip, that renewed it; `None`
    /// while readiness is revoked or before it is first established.
    pub async fn tip_poll_age(&self) -> Option<Duration> {
        self.readiness.read().await.last_poll.map(|at| at.elapsed())
    }

    /// Time since the last successful refresh, or since start before one.
    pub fn work_refresh_age(&self) -> Duration {
        self.refreshed_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .elapsed()
    }

    async fn refresh_once_inner(&self) -> Result<()> {
        // Entry, on both clocks: the monotonic one times the refresh, the
        // wall one lets a log reader place its start against the node's tip.
        let refresh_started = Instant::now();
        let refresh_started_unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|since| since.as_millis())
            .unwrap_or_default();
        let mut refresh = self.refresh_lock.lock().await;
        // #655: while it runs, its ledger steps mark this tracker, so a
        // submit refused for stale readiness can see a refresh still blocked
        // on the database past its deadline (`stale_readiness_reason`).
        let in_flight = InFlightRefresh::register(&self.refresh_in_flight);
        let result = in_flight
            .waiting
            .track(self.refresh_locked(&mut refresh, refresh_started, refresh_started_unix_ms))
            .await;
        // #581: recorded before the refresh lock is released, so outcomes
        // land in the order the refreshes ran: an older refresh that finishes
        // late can never overwrite a newer one's.
        let failed_on_database = result
            .as_ref()
            .err()
            .is_some_and(|error| error.chain().any(|cause| cause.is::<sqlx::Error>()));
        self.readiness.write().await.refresh_failed_on_database = failed_on_database;
        // Its outcome is recorded: no longer in flight.
        drop(in_flight);
        result
    }

    /// The reason id of a submit refused because readiness aged out (#581,
    /// #655). The database's when the latest refresh failed on it, or when
    /// the refresh in flight has outlived its deadline, the health timeout,
    /// and is waiting on the database now: a refresh slower than that cannot
    /// have kept readiness fresh, and one still blocked on the database is
    /// the database's failure although it has not failed yet. Otherwise the
    /// node's.
    fn stale_readiness_reason(&self, refresh_failed_on_database: bool) -> &'static str {
        let blocked_on_database = self
            .refresh_in_flight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .is_some_and(|in_flight| {
                in_flight.started.elapsed() >= self.config.health_timeout
                    && in_flight.waiting.on() == Dependency::Database
            });
        if refresh_failed_on_database || blocked_on_database {
            DATABASE_UNAVAILABLE
        } else {
            "backend-rpc-unavailable"
        }
    }

    /// [`Self::refresh_once_inner`]'s work, under the refresh lock.
    async fn refresh_locked(
        &self,
        refresh: &mut RefreshState,
        refresh_started: Instant,
        refresh_started_unix_ms: u128,
    ) -> Result<()> {
        let RefreshState {
            observation,
            cached_window,
        } = refresh;
        // Concurrent candidate observations can revoke trust while this
        // refresh waits for RPC or database work. Their later failure must
        // survive an older successful proof completing afterwards.
        let proof = self.begin_compact_build().await;
        let readiness_generation = proof.readiness_epoch();
        // Capture before node I/O, so a delayed equal-work observation cannot
        // overwrite a replacement accepted while its proof was in flight.
        // #655: every ledger step below is marked; node calls are not.
        let chain_observation = on_database(self.work_ledger.chain_observation_state()).await?;
        // The refresh's own readiness epoch, read before any of its node I/O.
        let (info, tip_poll) = self
            .poll_chain_info(true, Some(readiness_generation))
            .await?;
        let chainwork = info["chainwork"]
            .as_str()
            .context("node chainwork missing")?;
        let rules = if self.config.chain == "signet" {
            json!(["segwit", "signet"])
        } else {
            json!(["segwit"])
        };
        let mut template = self
            .rpc
            .call("getblocktemplate", json!([{"rules":rules}]))
            .await?;
        self.ensure_template_fresh(&template).await?;
        let selected_mask = codec::version_mask_from_template(&template, self.config.version_mask)?;
        template["versionrollingmask"] = json!(format!("{selected_mask:08x}"));
        let parent = template["previousblockhash"]
            .as_str()
            .context("template parent missing")?;
        // Owned for the refresh log below, which outlives the template's move
        // into the build.
        let parent_hash = parent.to_owned();
        let height = template["height"]
            .as_u64()
            .context("template height missing")?;
        ensure!(height > 0, "invalid template height");
        ensure!(
            info["bestblockhash"].as_str() == Some(parent)
                && info["blocks"].as_u64() == Some(height - 1),
            "tip changed between chain observation and template"
        );
        ensure!(
            self.rpc.call("getbestblockhash", json!([])).await?.as_str() == Some(parent),
            "template tip is stale"
        );
        self.cache_tip_parent(parent).await?;
        let observed_revision = match on_database(observation.observe(
            &*self.work_ledger,
            parent,
            height - 1,
            chainwork,
            &chain_observation,
        ))
        .await
        {
            Err(error) if error.is::<crate::ledger::ChainObservationBehind>() => {
                self.readiness.write().await.poll_renews = false;
                return Err(error);
            }
            observed => observed?,
        };
        self.reconcile(parent, height - 1, observed_revision)
            .await?;
        // The chain observation agreed: re-arm poll renewal, and without CTV
        // settlement renew from this refresh's poll now (#622); nothing read
        // after this point backs readiness.
        self.readiness.write().await.poll_renews = true;
        if !self.config.ctv_enabled {
            if let Some(poll) = &tip_poll {
                self.renew_readiness(poll).await;
            }
        }
        // The landing metric's "revision observed" instant stays here, where
        // the ledger probe used to feed it: the chain-observation write
        // returned the current revision. A bump after this point is recorded
        // again, idempotently, from the anchor transaction and at selection.
        self.metrics.revision_work_observed(observed_revision);
        let bits =
            codec::parse_u32_hex(template["bits"].as_str().context("template bits missing")?)?;
        let network = codec::scaled_target_difficulty(&codec::target_from_compact(bits)?)?;
        let mut stable = template.clone();
        for field in ["curtime", "mintime", "longpollid", "noncerange", "mutable"] {
            stable
                .as_object_mut()
                .context("template object missing")?
                .remove(field);
        }
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&stable)?));
        // The ledger probe only matters when it can keep the published work.
        // The fingerprint carries previousblockhash, so a new tip replaces
        // the work whatever the probe would show; that refresh reads its
        // revision from the anchor transaction instead. On the same template
        // the probe still precedes the fee read, as it always has.
        let same_template = self
            .prepared
            .read()
            .await
            .as_ref()
            .is_some_and(|current| current.fingerprint == fingerprint);
        let probe = if same_template {
            let probe = on_database(
                self.work_ledger
                    .refresh_probe(crate::ledger::ReadAdmission::default()),
            )
            .await?;
            self.metrics
                .revision_work_observed(probe.payout_state.payout_revision);
            Some(probe)
        } else {
            None
        };
        // Relay floors can change without changing the template or ledger.
        // Validate them on every refresh, including the cached-work path.
        let fee = self.fee_policy().await?;
        // #622: under CTV settlement this refresh's poll renews readiness only
        // now, after its chain observation agreed and it read the relay floor.
        if self.config.ctv_enabled {
            if let Some(poll) = &tip_poll {
                self.renew_readiness(poll).await;
            }
        }
        let current_prepared = self.prepared.read().await;
        // Whether the cached window, as held at entry, is still inside the
        // reanchor interval: an input of the trigger label below, read here
        // because the window may be retired before the label is named.
        let cached_within_reanchor = cached_window
            .as_ref()
            .is_some_and(|window| window.within_reanchor_interval(self.config.snapshot_interval));
        // Named before the reuse test below decides, from the same inputs, so
        // the refresh metric and log say what invalidated the published work.
        // Without a probe the template already differs from the published
        // work and the ledger's state is not read here; the label is then
        // named from the window the rebuild uses, once it is admitted, so its
        // precedence (revision before balances before template, and so on)
        // holds on that path too.
        let early_trigger = probe.as_ref().map(|probe| {
            refresh_trigger(
                current_prepared.as_deref(),
                parent,
                probe.timeline,
                probe.payout_state.payout_revision,
                probe.payout_state.prior_balances_digest,
                probe.accepted_share_seq,
                cached_window
                    .as_ref()
                    .is_some_and(|window| window.peer_mark() != probe.peer_mark),
                cached_within_reanchor,
                &fee,
            )
        });
        if let (Some(probe), Some(current)) = (probe, current_prepared.as_ref()) {
            let state = probe.payout_state;
            let share_seq = probe.accepted_share_seq;
            // A new share invalidates build inputs, but does not itself replace
            // usable published work. Preserve the existing same-template
            // cadence; the next template/economic change or original reanchor
            // reads the latest shares. Empty-to-first-share remains immediate,
            // and in dual-writer mode so does empty-to-first-peer-share: the
            // peer sync's mark can move while the accepted cutoff does not,
            // with the peer's newly eligible rows all below it.
            // A new writer timeline does replace it: a promotion can lose the
            // window's rows while revision, balances and template stay equal
            // (#619). Issuance re-checks the timeline at every admission, so a
            // promotion after this probe is caught there.
            if cached_window.as_ref().is_some_and(|window| {
                window.reference == current.window
                    && window.within_reanchor_interval(self.config.snapshot_interval)
                    && (current.bundle.is_some() || window.peer_mark() == probe.peer_mark)
            }) && current.timeline == Some(probe.timeline)
                && current.fee == fee
                && current.fingerprint == fingerprint
                && current.snapshot.payout_revision == state.payout_revision
                && current.window.prior_balances_digest == state.prior_balances_digest
                && (current.bundle.is_some() || current.snapshot.share_seq == share_seq)
                && crate::readiness::validate_template_age(
                    &current.template,
                    self.config.template_max_age,
                )
                .is_ok()
            {
                self.ready_tip(parent).await?;
                self.ensure_template_fresh(&template).await?;
                ensure!(
                    on_database(self.work_ledger.payout_state()).await? == state,
                    "payout state changed during work reuse"
                );
                let mut readiness = self.readiness.write().await;
                ensure!(
                    readiness.generation == readiness_generation,
                    "node readiness changed during work reuse"
                );
                self.observed_tip
                    .write()
                    .await
                    .refresh_publication(parent)?;
                readiness.last_poll = Some(Instant::now());
                readiness.poll_renews = true;
                return Ok(());
            }
        }
        drop(current_prepared);
        // Keep the original publication proof captured before node observation.
        let inputs = BundleInputs::capture(&self.config, fee)?;
        let retention =
            crate::config::number("PRISM_STRATUM_SAME_TIP_JOB_RETENTION_SECONDS", 30.0f64)?.max(
                crate::config::number("PRISM_STRATUM_STALE_GRACE_SECONDS", 3.0f64)?,
            );
        ensure!(
            retention.is_finite() && retention > 0.0,
            "invalid job retention interval"
        );
        let shared_ttl = (retention
            + self.config.snapshot_interval.as_secs_f64()
            + self.config.health_timeout.as_secs_f64()
            + 60.0)
            .ceil();
        ensure!(
            shared_ttl < i64::MAX as f64 / 1000.0,
            "prepared TTL overflow"
        );
        let original_expires_at_ms = on_database(self.work_ledger.now_ms())
            .await?
            .checked_add(
                (shared_ttl as i64)
                    .checked_mul(1000)
                    .context("prepared TTL overflow")?,
            )
            .context("prepared expiry overflow")?;
        let permit = Arc::new(self.build_slots.clone().acquire_owned().await?);
        // Admission can wait across new shares, settlement, or reanchor expiry.
        // Select valid inputs after that wait, at the same boundary where a
        // fresh snapshot would be read. Later shares belong to the next window;
        // the selected WindowRef remains immutable through build/publication.
        // Every payout revision write is an increment, so a window anchored
        // below the revision this refresh's chain observation returned can
        // never satisfy `reusable`: its probe is skipped and it is rebuilt.
        let reuse_window = if let Some(window) = cached_window
            .as_ref()
            .filter(|window| window.snapshot.payout_revision >= observed_revision)
        {
            let probe = on_database(
                self.work_ledger
                    .refresh_probe(crate::ledger::ReadAdmission::shared(permit.clone())),
            )
            .await?;
            window.reusable(
                network,
                probe.accepted_share_seq,
                probe.payout_state,
                probe.timeline,
                probe.peer_mark,
                self.config.snapshot_interval,
            )
        } else {
            false
        };
        let suffix = format!(
            "{}{}",
            hex::encode(&self.config.coinbase_tag),
            "00".repeat(4 + self.config.extranonce2_size)
        );
        let mut body = None;
        let mut acquisition = None;
        if !reuse_window {
            // Move exclusively owned rows on the blocking executor. A cancelled
            // build can still own the Arc; in that case keep its admission and
            // take the full-read path without cloning its window.
            let retired = cached_window.take();
            let cleanup = prepared_storage::compact::CompactOwner::new((retired, permit.clone()));
            let prior = cleanup
                .spawn_blocking(|(retired, permit)| {
                    let admission = crate::ledger::ReadAdmission::shared(permit);
                    retired.and_then(|window| {
                        Arc::try_unwrap(window.into_inner())
                            .ok()
                            .map(|window| admission.own(window.into_retained()))
                    })
                })
                .await?;
            let captured = self
                .capture_refresh_window(
                    network,
                    permit.clone(),
                    prior,
                    template.clone(),
                    suffix.clone(),
                    inputs.clone(),
                )
                .await?;
            // Install the cache and rewrap its companion synchronously. Until
            // here one cleanup owner keeps both large outputs under admission.
            let (window, prepared_body, admission) = captured.into_inner();
            acquisition = Some(window.acquisition.clone());
            *cached_window = Some(prepared_storage::compact::CompactOwner::new(window));
            body = Some(prepared_storage::compact::CompactOwner::new((
                prepared_body,
                admission,
            )));
        }
        // Cached inputs are not publication authority. Keep exactly one owner
        // in the serialized refresh loop even if a later build/save is cancelled.
        // This lets build admission end after actual build cleanup, so existing
        // lease holders can resume while a replacement reservation waits.
        let window = Arc::clone(cached_window.as_ref().expect("captured refresh window"));
        // The revision this work carries is the one its anchor transaction
        // returned, whether the window was just captured or reused; the
        // published-refresh log below names the cutoff the same way.
        self.metrics
            .revision_work_observed(window.snapshot.payout_revision);
        let share_seq = window.snapshot.share_seq;
        let admitted = prepared_storage::compact::CompactOwner::new((window, permit));
        let current = self.prepared.read().await;
        // The label for a refresh that ran no probe at entry: the published
        // work against the window this rebuild carries, by the same
        // precedence as the probed path.
        let trigger = early_trigger.unwrap_or_else(|| {
            refresh_trigger(
                current.as_deref(),
                parent,
                admitted.0.timeline,
                admitted.0.snapshot.payout_revision,
                admitted.0.reference.prior_balances_digest,
                admitted.0.snapshot.share_seq,
                current
                    .as_ref()
                    .is_some_and(|current| current.window.cut != admitted.0.reference.cut),
                cached_within_reanchor,
                &fee,
            )
        });
        // A dual-writer window's rows are its cutoff's and its cut's: the
        // peer's rows can change it under an equal cutoff. A single writer's
        // cut is always None.
        let equivalent = current.as_ref().is_some_and(|current| {
            current.fingerprint == fingerprint
                && current.timeline == Some(admitted.0.timeline)
                && current.snapshot.share_seq == admitted.0.snapshot.share_seq
                && current.window.cut == admitted.0.reference.cut
                && current.snapshot.payout_revision == admitted.0.snapshot.payout_revision
                && current.window.prior_balances_digest
                    == admitted.0.reference.prior_balances_digest
                && current.fee == fee
        });
        drop(current);
        let generation = self
            .refresh
            .borrow()
            .checked_add(u64::from(!equivalent))
            .context("prepared generation overflow")?;
        let parent_of_tip = self.cache_tip_parent(parent).await?;
        let storage_key = format!(
            "prepared:{}:{}",
            self.config.instance_id,
            uuid::Uuid::new_v4().simple()
        );
        let (window, permit) = admitted.into_inner();
        let source = prepared_storage::compact::RefreshBuild {
            proof,
            key: storage_key,
            template,
            window,
            body,
            inputs,
            fee,
            fingerprint,
            generation,
            parent_of_tip,
            suffix,
            original_expires_at_ms,
        };
        let captured = self
            .capture_refresh(prepared_storage::compact::CompactOwner::new((
                source, permit,
            )))
            .await?;
        let reserved = self.reserve_fresh_compact(&captured).await?;
        self.lock_compact_publication(reserved).await?.publish()?;
        // One observation and one line per published rebuild, after the
        // publication it times. A reused cached window is `cached`; a fresh
        // capture is the ledger's own account of its acquisition.
        let refresh_elapsed = refresh_started.elapsed();
        let how = match &acquisition {
            None => RefreshAcquisition::Cached,
            Some(report) if report.advanced() => RefreshAcquisition::Delta,
            Some(_) => RefreshAcquisition::Full,
        };
        self.metrics.observe_refresh(trigger, how, refresh_elapsed);
        let report = acquisition.as_ref();
        tracing::info!(
            target: "prism::refresh",
            trigger = trigger.as_str(),
            acquisition = how.as_str(),
            outcome = report.map(|report| report.outcome.as_str()),
            parent = parent_hash.as_str(),
            height,
            share_seq,
            window_rows = report.map(|report| report.window_rows),
            prior_rows = report.map(|report| report.prior_rows),
            delta_rows = report.map(|report| report.delta_rows),
            margin_rows = report.map(|report| report.margin_rows),
            retired_rows = report.map(|report| report.retired_rows),
            pages = report.map(|report| report.pages),
            snapshot_ms = report.map(|report| report.elapsed.as_millis()),
            refresh_ms = refresh_elapsed.as_millis(),
            started_unix_ms = refresh_started_unix_ms,
            "refresh published"
        );
        Ok(())
    }

    /// Read a referenced window under a `window_reads` permit.
    ///
    /// The one entry point callers use. The design record's order is: the
    /// caller takes its own `build_slots` permit **first** and holds it across
    /// this read and the rebuild that follows; the `window_reads` permit is
    /// taken after it and released as soon as the read returns, before the
    /// rebuild, so at least two pool connections always stay free. Waiting for
    /// it counts against the caller's deadline.
    ///
    /// The permit is owned and handed to `Ledger::read_window_with_permit`,
    /// which holds it across the whole read, including the off-runtime cleanup
    /// a cancellation leaves behind, and releases it the moment the read
    /// returns. `Ledger::read_window` is awaited there on the runtime, never
    /// wrapped in `spawn_blocking`: it owns its own blocking hand-offs, one per
    /// page, and an outer blocking wrapper would starve them.
    ///
    /// The claim rebuild calls this under its 60 s deadline and the
    /// `build_slots` permit it already holds.
    async fn read_window(
        &self,
        window: &WindowRef,
        balances: BalanceSource,
    ) -> Result<Window, WindowError> {
        // Nothing closes this semaphore; a closed one could only mean the
        // process is shutting down, which callers treat as transient exactly
        // as they treat a closed pool.
        let permit = self
            .window_reads
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| WindowError::Database(sqlx::Error::PoolClosed))?;
        self.ledger
            .read_window_with_permit(window, balances, permit)
            .await
    }

    /// Build a job's bundle from `inputs`, never from configuration: the only
    /// configuration read here is the signing seeds, the signer, whose public
    /// keys `inputs.signer_keys` already names. With `bootstrap` set, the
    /// window is the one synthetic share fabricated from that worker, which
    /// is returned beside the bundle so the job can carry it verbatim.
    #[cfg(test)]
    async fn build_bundle(
        &self,
        snapshot: Arc<Snapshot>,
        template: Value,
        bootstrap: Option<Worker>,
        suffix: String,
        inputs: BundleInputs,
    ) -> Result<(AuditBundle, Option<AcceptedShare>)> {
        let permit = self.build_slots.clone().acquire_owned().await?;
        let config = self.config.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let (body, bootstrap_share) =
                bundle_build::build_body(&config, &snapshot, &template, bootstrap, suffix, inputs)?;
            // This owning compatibility adapter is used by legacy fixtures.
            // Compact runtime callers keep the borrowed parts through hashing.
            let shares = bootstrap_share
                .as_ref()
                .map_or_else(|| snapshot.shares.clone(), |share| vec![share.clone()]);
            Ok((body.into_bundle(shares), bootstrap_share))
        })
        .await?
    }

    pub async fn refresh_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        // #752: a payout revision another frontend moves under this one's
        // work wakes this loop at once, not on its tick (`revision_wake`).
        // The listener ends with the loop.
        let _revision_wake = revision_wake::start(self.clone(), shutdown.clone()).await;
        let mut tick = tokio::time::interval(self.config.poll_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_hint_prune = Instant::now();
        let mut origin_index_alert = refresh_window::AlertEveryMinute::default();
        loop {
            tokio::select! { _=tick.tick()=>{},_=self.wake.notified()=>{},_=shutdown.changed()=>break }
            // One definite accounting-only refusal may retry immediately with
            // a fresh proof. The allowance belongs to this external trigger:
            // another refusal must return to tick/wake cadence, not replenish
            // it. refresh_once retains the original witness epoch itself.
            for attempt in 0..2 {
                if attempt > 0 && shutdown.has_changed().unwrap_or(true) {
                    return;
                }
                match self.refresh_once().await {
                    Ok(()) => {
                        *self.last_error.write().await = None;
                        origin_index_alert.clear();
                        break;
                    }
                    Err(error) => {
                        let retry = error.is::<crate::ledger::ChainObservationRetry>();
                        if error.is::<crate::ledger::OriginIndexMissing>() {
                            // Every tick and wake repeats it until the index
                            // is valid: alert once a minute, while the
                            // dual_writer_origin_index_missing gauge holds 1.
                            if origin_index_alert.due(Instant::now()) {
                                tracing::error!(
                                    %error,
                                    "ALERT: template refresh deferred: this dual-writer frontend publishes no new work until migration 031's index is valid"
                                );
                            }
                        } else {
                            tracing::warn!(%error,"template refresh deferred");
                        }
                        *self.last_error.write().await = Some(error.to_string());
                        if !retry {
                            break;
                        }
                    }
                }
            }
            if last_hint_prune.elapsed() >= Duration::from_secs(300) {
                last_hint_prune = Instant::now();
                if let Ok(ttl) =
                    crate::config::number("PRISM_STRATUM_VARDIFF_RESUME_TTL_SECONDS", 900u64)
                {
                    if ttl > 0 {
                        let _ = tokio::time::timeout(
                            Duration::from_secs(2),
                            self.ledger.prune_worker_difficulties(ttl, 1024),
                        )
                        .await;
                    }
                }
            }
        }
    }

    pub async fn blockwait_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let mut unchanged_polled = None::<Instant>;
        let wait = self.unchanged_tip_poll_interval();
        loop {
            if *shutdown.borrow() {
                break;
            }
            let notification = tokio::select! {
                biased;
                _=shutdown.changed()=>break,
                result=self.rpc.call_timeout("waitfornewblock",json!([wait.as_millis() as u64]),Some(wait+Duration::from_secs(2)))=>result,
            };
            // A notification is a wake hint, not a sequenced chain proof. Even
            // errors wake normal polling; an unavailable long-poll method must
            // not terminate this critical task or declare the node unsafe.
            self.wake.notify_one();
            let verification = async {
                let value = notification?;
                let hash = tip_observation::tip_hash(&value["hash"])
                    .context("qbit block notification has no valid tip hash")?;
                let changed = self.observed_tip.read().await.as_deref() != Some(hash);
                if changed {
                    // Reserve order when this fresh request starts, after the
                    // wait completes. A later poll can still supersede it.
                    // No refresh lock: a pending build must not delay fencing.
                    self.observe_chain_info(true).await?;
                } else if self.unchanged_tip_poll_due(unchanged_polled).await {
                    // #622: a rebuild holding the refresh loop must not age
                    // readiness while the node answers. Only once readiness
                    // is that old, and at most once per interval, so an idle
                    // or healthy frontend adds no call.
                    unchanged_polled = Some(Instant::now());
                    self.observe_chain_info(true).await?;
                }
                Ok::<_, anyhow::Error>(())
            };
            let result = tokio::select! {
                biased;
                _=shutdown.changed()=>break,
                result=verification=>result,
            };
            if let Err(error) = result {
                tracing::debug!(%error, "block notification deferred to polling");
                tokio::select! {
                    biased;
                    _=shutdown.changed()=>break,
                    _=tokio::time::sleep(self.config.poll_interval)=>{},
                }
            }
        }
    }

    /// How old readiness must be before an unchanged block notification
    /// polls the node for it, the least time between two such polls, and how
    /// long the block wait waits for a new block, so it returns at least this
    /// often while the tip is idle (#622): a third of the health timeout, at
    /// most [`UNCHANGED_TIP_POLL`] (5 s at the default 15 s timeout), so the
    /// poll always lands before readiness expires; a short timeout polls
    /// often, as configured. Only below 3 ms, where no node call can answer
    /// in time anyway, does [`UNCHANGED_TIP_POLL_FLOOR`] decide. A frontend
    /// adds at most one readiness check per interval, and none while its
    /// refreshes keep readiness younger: `getblockchaininfo`, `getnetworkinfo`
    /// on a public chain (the peer floor is part of readiness), and
    /// `getmempoolinfo` under CTV settlement (the relay floor is too).
    fn unchanged_tip_poll_interval(&self) -> Duration {
        (self.config.health_timeout / 3).clamp(UNCHANGED_TIP_POLL_FLOOR, UNCHANGED_TIP_POLL)
    }

    /// Whether an unchanged block notification should poll the node for
    /// readiness: it is live but at least one interval old, and this loop has
    /// not polled for it within that interval. Revoked readiness is never
    /// polled for; only a refresh restores it.
    async fn unchanged_tip_poll_due(&self, polled: Option<Instant>) -> bool {
        let interval = self.unchanged_tip_poll_interval();
        polled.is_none_or(|at| at.elapsed() >= interval)
            && self
                .readiness
                .read()
                .await
                .last_poll
                .is_some_and(|at| at.elapsed() >= interval)
    }

    /// One coherent read-only observation of a candidate's block against the
    /// chain: the tip before and after is the same hash, the node is ready
    /// on it, and the payout revision is the one the ledger recorded for
    /// that tip view. `at_height` is the active block at the candidate's
    /// height, `None` while the tip is below it; the block is `active`
    /// exactly when that is the candidate's own hash. Any failure leaves the
    /// candidate unobserved: the caller settles nothing on an error.
    async fn observe_candidate(&self, claim: &CandidateClaim) -> Result<CandidateObservation> {
        let height = claim.candidate.found_block.block_height;
        let info = self.ready_chain_info().await?;
        let tip_height = info["blocks"].as_u64().context("invalid tip height")?;
        let tip = info["bestblockhash"]
            .as_str()
            .context("invalid tip hash")?
            .to_owned();
        let revision = self
            .ledger
            .observe_chain_view(
                &tip,
                tip_height,
                info["chainwork"]
                    .as_str()
                    .context("node chainwork missing")?,
            )
            .await?;
        // ready_chain_info already published this sequenced observation.
        let at_height = if tip_height >= height {
            Some(
                tip_observation::tip_hash(&self.rpc.call("getblockhash", json!([height])).await?)
                    .context("qbit did not report a valid block hash at the candidate's height")?
                    .to_owned(),
            )
        } else {
            None
        };
        ensure!(
            self.rpc.call("getbestblockhash", json!([])).await?.as_str() == Some(&tip),
            "tip changed while observing candidate"
        );
        self.ready_tip(&tip).await?;
        let active = at_height.as_deref() == Some(claim.candidate.block_hash.as_str());
        if active {
            self.metrics
                .accepted_block(&claim.candidate.block_hash, height);
        }
        Ok(CandidateObservation {
            active,
            revision,
            tip,
            tip_height,
            at_height,
        })
    }

    pub async fn process_candidate(&self, claim: &CandidateClaim) -> Result<()> {
        self.process_candidate_with_lease(claim, CANDIDATE_LEASE)
            .await
    }

    async fn renew_candidate(&self, claim: &CandidateClaim, lease: CandidateLease) -> Result<()> {
        tokio::time::timeout(
            lease.timeout,
            self.ledger.renew_candidate_claim(claim, lease.seconds),
        )
        .await
        .context("candidate lease renewal deadline exceeded")?
        .context("candidate lease renewal failed")
    }

    async fn process_candidate_with_lease(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
    ) -> Result<()> {
        // No submit-loop attempt owns this claim, so no failed-attempt
        // release reads whether its offer was sent.
        let unsent = claim_release::UnsentOffer::default();
        self.with_candidate_heartbeat(
            claim,
            lease,
            self.process_candidate_inner(claim, lease, &unsent),
        )
        .await
    }

    /// Run `work` on a claimed row while the ordinary heartbeat renews its
    /// lease: the one owner of a claim's lifetime, for the submit loop's
    /// processing and for the operator recovery alike.
    async fn with_candidate_heartbeat(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
        work: impl std::future::Future<Output = Result<()>>,
    ) -> Result<()> {
        self.with_tracked_heartbeat(claim, lease, None, work).await
    }

    /// [`Coordinator::with_candidate_heartbeat`], keeping `horizon` at the
    /// local instant the heartbeat itself treats as the lease's end, so a
    /// failed attempt's claim release knows how long it can still matter
    /// (see `claim_release`).
    async fn with_tracked_heartbeat(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
        horizon: Option<&claim_release::LeaseHorizon>,
        work: impl std::future::Future<Output = Result<()>>,
    ) -> Result<()> {
        let track = |until: tokio::time::Instant| {
            if let Some(horizon) = horizon {
                horizon.set(until);
            }
        };
        // Establish ownership before even waiting for build capacity. Keep
        // renewal and processing independently polled: processing may hold a
        // database row lock while a renewal waits for that same transaction.
        let initially_renewed = tokio::time::Instant::now();
        self.renew_candidate(claim, lease).await?;
        track(initially_renewed + Duration::from_secs(lease.seconds as u64));
        // #581: whether the token still holds the row. Its remaining lease
        // is this heartbeat's own `valid_until`, never the database clock's
        // `claim_expires_at`, which a clock step moves.
        let live_token_query = format!(
            "SELECT state IN {} AND claim_token IS NOT DISTINCT FROM $2 FROM qbit_block_candidate_outbox WHERE block_hash=$1",
            CandidateState::UNFINISHED_SQL
        );
        let heartbeat = async {
            let mut valid_until = initially_renewed + Duration::from_secs(lease.seconds as u64);
            let mut delay = lease.interval;
            loop {
                tokio::time::sleep(
                    delay.min(valid_until.saturating_duration_since(tokio::time::Instant::now())),
                )
                .await;
                let started = tokio::time::Instant::now();
                ensure!(
                    started < valid_until,
                    "candidate lease expired before renewal"
                );
                let bounded = CandidateLease {
                    timeout: lease.timeout.min(valid_until - started),
                    ..lease
                };
                match self.renew_candidate(claim, bounded).await {
                    Ok(()) => {
                        valid_until = started + Duration::from_secs(lease.seconds as u64);
                        track(valid_until);
                        delay = lease.interval;
                    }
                    Err(error) => {
                        let contention = error
                            .downcast_ref::<tokio::time::error::Elapsed>()
                            .is_some()
                            || error
                                .downcast_ref::<sqlx::Error>()
                                .and_then(sqlx::Error::as_database_error)
                                .is_some_and(|database| {
                                    database.code().as_deref() == Some("55P03")
                                });
                        if !contention {
                            return Err(error);
                        }
                        // A brief terminal UPDATE can conflict with renewal.
                        // Continue only after a read proves the exact token
                        // still holds the row, and never beyond the lease the
                        // last successful renewal started: nothing renewed
                        // it since, and every observer times it from there.
                        let observed = tokio::time::Instant::now();
                        let budget = lease
                            .timeout
                            .min(valid_until.saturating_duration_since(observed));
                        let held = tokio::time::timeout(budget, async {
                            sqlx::query_scalar::<_, bool>(&live_token_query)
                                .bind(&claim.candidate.block_hash)
                                .bind(&claim.claim_token)
                                .fetch_optional(&mut *self.ledger.acquire().await?)
                                .await
                        })
                        .await;
                        let Ok(Ok(Some(true))) = held else {
                            return Err(error);
                        };
                        let remaining =
                            valid_until.saturating_duration_since(tokio::time::Instant::now());
                        if remaining.is_zero() {
                            return Err(error);
                        }
                        delay = lease
                            .interval
                            .min((remaining / 2).max(Duration::from_millis(1)));
                    }
                }
            }
        };
        // Neither future is spawned. Completion, cancellation and lease loss
        // all drop the other future; no orphan task can keep a lease alive.
        let mut work = Box::pin(work);
        tokio::select! {
            biased;
            result = &mut work => result,
            failure = heartbeat => {
                drop(work);
                // Finishing can commit its terminal state just before the
                // processing future receives COMMIT's reply. The canceled
                // work needs no retry when durable completion already won.
                // Every state that is not unfinished is terminal. A proven
                // orphan that committed here was not counted by
                // `record_candidate_orphaned`: that counter reports completions
                // this process observed, not every committed settlement.
                let terminal = tokio::time::timeout(lease.timeout, async {
                    sqlx::query_scalar::<_, bool>(
                        &format!("SELECT state NOT IN {} FROM qbit_block_candidate_outbox WHERE block_hash=$1", CandidateState::UNFINISHED_SQL)
                    ).bind(&claim.candidate.block_hash).fetch_optional(&mut *self.ledger.acquire().await?).await
                }).await;
                if matches!(terminal, Ok(Ok(Some(true)))) { Ok(()) } else { failure }
            },
        }
    }

    /// Claim one row by hash for the operator recovery command (#418), with
    /// the lease every claim takes, so [`Coordinator::recover_candidate`]'s
    /// heartbeat renews it exactly as the submit loop's does. Keep the token
    /// outside the deadline: COMMIT can succeed before its reply arrives or
    /// before decoding finishes, so cancellation does not prove no claim.
    pub async fn claim_candidate_for_recovery(
        &self,
        block_hash: &str,
        deadline: tokio::time::Instant,
        takeover: crate::ledger::RecoveryTakeover,
    ) -> Result<RecoveryClaim> {
        let token = uuid::Uuid::new_v4().to_string();
        let result = match tokio::time::timeout_at(
            deadline,
            self.ledger.claim_candidate_for_recovery(
                block_hash,
                CANDIDATE_LEASE.seconds,
                &token,
                takeover,
            ),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(RecoveryStop::Deadline.into()),
        };
        if let Err(error) = &result {
            let reason = format!("operator recovery claim stopped: {error:#}");
            // The token fence preserves any later owner's claim. Taking
            // the row lock also orders release after an in-flight COMMIT.
            // Cleanup has its own bound even when the operation expired.
            tokio::time::timeout(
                CANDIDATE_LEASE.timeout,
                self.ledger.release_recovery_token(block_hash, &token, &reason),
            )
            .await
            .with_context(|| format!(
                "releasing the recovery claim for {block_hash} timed out after {error:#}; the claim may remain until its lease expires"
            ))?
            .with_context(|| format!(
                "releasing the recovery claim for {block_hash} failed after {error:#}; the claim may remain until its lease expires"
            ))?;
        }
        result
    }

    /// Land an already-accepted block for the operator recovery command
    /// (#418), under the operator's one `deadline`, and never offer it.
    ///
    /// This is the post-offer phase, driven for a row the operator named
    /// instead of one a lane claimed: the chain must hold the block now, the
    /// node's header must be the candidate's identity, a `pending` row is
    /// adopted first so no claim on any frontend can offer it whatever
    /// happens next, and then the landing, the second observation and the
    /// finish are the coordinator's own. The only difference from a lane's
    /// attempt is the rebuild deadline, which is the operator's rather than
    /// the lane's 60 s.
    ///
    /// Every stop, the deadline included, attempts a bounded claim release.
    /// A confirmed release leaves the row recoverable with its reason: its
    /// state (a row adopted into `reconciliation` stays there) and evidence
    /// are untouched, its schedule is kept within the row's own backoff
    /// (#581; a parked row stays parked), and an audit that landed is reused
    /// by the next attempt. A [`RecoveryStop`] names why; node and database errors
    /// propagate as themselves. Unconfirmed cleanup is a failure that names
    /// the original stop without asserting the row's current disposition.
    pub async fn recover_candidate(
        &self,
        claim: &CandidateClaim,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let block = &claim.candidate.block_hash;
        let lease = CandidateLease {
            // The operator's deadline bounds the window read and rebuild
            // too; the lane's own bound is what this command exists to
            // exceed. The deadline around the whole work fires first.
            rebuild_deadline: deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .max(Duration::from_secs(1)),
            ..CANDIDATE_LEASE
        };
        let work =
            self.with_candidate_heartbeat(claim, lease, self.recover_candidate_inner(claim, lease));
        let result = match tokio::time::timeout_at(deadline, work).await {
            Ok(result) => result,
            Err(_) => Err(RecoveryStop::Deadline.into()),
        };
        let Err(error) = &result else {
            return result;
        };
        // Only a confirmed release proves this attempt left the row
        // recoverable. Cleanup is separately bounded; if it fails, the
        // claim may remain until its lease expires.
        let reason = format!("operator recovery stopped: {error:#}");
        let released = tokio::time::timeout(
            lease.timeout,
            self.ledger.release_recovery_claim(claim, &reason),
        )
        .await
        .with_context(|| format!(
            "releasing the recovery claim for {block} timed out after {error:#}; the claim may remain until its lease expires"
        ))?
        .with_context(|| format!(
            "releasing the recovery claim for {block} failed after {error:#}; the claim may remain until its lease expires"
        ))?;
        if !released {
            anyhow::bail!(
                "recovery claim cleanup for {block} did not release this attempt's claim after {error:#}; the candidate may have completed or changed owners; inspect the row before retrying"
            );
        }
        result
    }

    async fn recover_candidate_inner(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
    ) -> Result<()> {
        let candidate = &claim.candidate;
        let block = &candidate.block_hash;
        let height = candidate.found_block.block_height;
        // The chain must hold the block now. There is no offer here, for any
        // state: a block the node does not hold is not this command's.
        let CandidateObservation { active, tip, .. } = self.observe_candidate(claim).await?;
        if !active {
            return Err(RecoveryStop::NotActive(format!(
                "the node's active chain (tip {tip}) does not hold {block} at height {height}"
            ))
            .into());
        }
        // The node's header is the block's identity: its height must be the
        // one the candidate records, and its parent the one in the
        // candidate's block bytes.
        let header = self.rpc.call("getblockheader", json!([block])).await?;
        let node_height = header["height"]
            .as_u64()
            .context("qbit block header has no height")?;
        if node_height != height {
            return Err(RecoveryStop::Refused(format!(
                "the candidate records height {height} but the node holds the block at height {node_height}"
            ))
            .into());
        }
        let node_parent = header["previousblockhash"]
            .as_str()
            .context("qbit block header has no previousblockhash")?;
        let parent = header_parent(&candidate.block_bytes)?;
        if !parent.eq_ignore_ascii_case(node_parent) {
            return Err(RecoveryStop::Refused(format!(
                "the candidate's block names parent {parent} but the node's header names {node_parent}"
            ))
            .into());
        }
        // A pending row is adopted before anything lands, exactly as the
        // pre-offer probe adopts an active pending block: from this commit
        // on, no claim on any frontend offers it, whatever happens next.
        if claim.lifecycle.state == CandidateState::Pending {
            let evidence = crate::ledger::adoption_evidence(block, height, &tip);
            let reason = format!(
                "adopted by operator recovery before any recorded offer: {evidence}; the original offer time is unknown, never offered again"
            );
            tracing::warn!(%block, %reason, "operator recovery is adopting an active pending block");
            self.ledger
                .adopt_active_candidate(claim, &evidence, &reason)
                .await?;
        }
        // The normal post-offer landing, refusals and all.
        match self.land_offered(claim, lease).await? {
            Landing::Landed => {}
            Landing::Refused(reason) => return Err(RecoveryStop::Refused(reason).into()),
            Landing::LeftActiveChain(tip) => {
                return Err(RecoveryStop::NotActive(format!(
                    "the node's active chain (tip {tip}) stopped holding {block} at height {height} while its landing retried a lost payout revision race; nothing landed and the row awaits reconciliation"
                ))
                .into())
            }
        }
        // Finished only on active-chain evidence observed now, at a revision
        // proven now, exactly as the post-offer phase finishes, a lost
        // revision race included (#630). The block is counted only when this
        // commit was its first confirmation: a sibling may have confirmed it
        // first.
        let first_confirmation = through_revision_races(
            block,
            RevisionRacePhase::Settlement,
            &self.metrics,
            |_| async move {
                let CandidateObservation {
                    active,
                    revision,
                    tip,
                    ..
                } = self.observe_candidate(claim).await?;
                if !active {
                    return Err(RecoveryStop::NotActive(format!(
                        "after the landing the node's active chain (tip {tip}) no longer holds {block} at height {height}; the audit is durable and the row awaits reconciliation"
                    ))
                    .into());
                }
                Ok(self
                    .ledger
                    .finish_candidate_counted_at_revision(claim, true, None, revision)
                    .await
                    .map(|(first_confirmation, _)| first_confirmation))
            },
        )
        .await??;
        self.blocks
            .fetch_add(u64::from(first_confirmation), Ordering::Relaxed);
        Ok(())
    }

    /// Whether the block's audit has already landed and, if so, whether the
    /// landed row is the audit of this block: authenticated against the
    /// candidate's block bytes, never read back as a body. `None` when no
    /// audit has landed; `Some(Err(reason))` when one has and it is not this
    /// block's, which is a refusal for the caller to settle, never a rebuild
    /// over the existing evidence. Only database errors propagate.
    async fn landed_audit_authenticated(
        &self,
        claim: &CandidateClaim,
    ) -> Result<Option<Result<(), String>>> {
        let candidate = &claim.candidate;
        let Some(landed) = self.ledger.landed_audit(&candidate.block_hash).await? else {
            return Ok(None);
        };
        if let Err(error) = authenticate_landed_audit(candidate, &landed) {
            return Ok(Some(Err(format!(
                "landed audit for block {} does not authenticate against the candidate's block: {error:#}",
                candidate.block_hash
            ))));
        }
        if landed.found_block_bits.is_none() {
            self.ledger
                .record_landed_audit_bits(
                    &candidate.block_hash,
                    &header_bits_hex(&candidate.block_bytes)?,
                )
                .await?;
        }
        Ok(Some(Ok(())))
    }

    /// The stored builder version and signer keys must be this binary's, or
    /// the reference is never rebuilt here: a rebuild under another builder or
    /// other keys would produce bytes the coinbase does not commit to.
    fn stored_inputs_mismatch(&self, candidate: &Candidate) -> Result<Option<String>> {
        if candidate.audit_builder_version != qbit_prism::AUDIT_BUILDER_VERSION {
            return Ok(Some(format!(
                "candidate was built by audit builder version {} and this binary is version {}; not rebuilding, drain it with a matching frontend",
                candidate.audit_builder_version,
                qbit_prism::AUDIT_BUILDER_VERSION
            )));
        }
        let local = local_signer_keys(&self.config)?;
        if !candidate
            .signer_keys
            .manifest_key_hex
            .eq_ignore_ascii_case(&local.manifest_key_hex)
            || !candidate
                .signer_keys
                .ledger_key_hex
                .eq_ignore_ascii_case(&local.ledger_key_hex)
        {
            return Ok(Some(format!(
                "candidate was signed with keys manifest={} ledger={} and this frontend holds manifest={} ledger={}; not rebuilding, drain it with a frontend that holds those keys",
                candidate.signer_keys.manifest_key_hex,
                candidate.signer_keys.ledger_key_hex,
                local.manifest_key_hex,
                local.ledger_key_hex
            )));
        }
        Ok(None)
    }

    /// Read the candidate's window and rebuild its audit parts, under the
    /// `build_slots` permit and the one rebuild deadline.
    ///
    /// The `build_slots` permit is taken first and moves into the blocking
    /// build, so it is released only when that build finishes. The
    /// `window_reads` permit is taken after it, inside the deadline, and is
    /// held for the read alone. `Ledger::read_window` is awaited on the
    /// runtime; only the builder runs in `spawn_blocking`, and it is the
    /// borrowing builder called directly, never `build_bundle`.
    async fn rebuild_claim_parts(
        &self,
        claim: &CandidateClaim,
        balances: BalanceSource,
        lease: CandidateLease,
    ) -> Result<Result<ClaimParts, RebuildFailure>> {
        let permit = self.build_slots.clone().acquire_owned().await?;
        let candidate = claim.candidate.clone();
        let config = self.config.clone();
        let rebuild = async {
            let window = match self.read_window(&candidate.window, balances).await {
                Ok(window) => window,
                Err(
                    error @ (WindowError::Incomplete { .. }
                    | WindowError::SnapshotDigestMismatch { .. }),
                ) => {
                    // Tell a window this primary no longer holds, after a
                    // promotion lost or reissued its rows (#619), from
                    // pruning or corruption. A failed probe leaves the
                    // original classification: unknown is never "not held".
                    let holding = match self.ledger.acquire().await {
                        Ok(mut connection) => {
                            crate::ledger::probe_window_holding(&mut connection, &candidate.window)
                                .await
                                .ok()
                        }
                        Err(_) => None,
                    };
                    if holding == Some(crate::ledger::WindowHolding::NotHeld) {
                        return Ok(Err(RebuildFailure::Retry(window_not_held_reason(
                            &candidate.window,
                            &error,
                        ))));
                    }
                    return classify_window_error(error).map(Err);
                }
                Err(error) => return classify_window_error(error).map(Err),
            };
            // No await between here and the hand-off: the window moves into
            // the blocking build, which owns it and drops it there.
            let build =
                tokio_util::task::AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let Window {
                        shares,
                        prior_balances,
                        ..
                    } = window;
                    let manifest_key = ManifestSigningKey::from_seed_hex(&config.manifest_seed)?;
                    let ledger_key = ManifestSigningKey::from_seed_hex(&config.ledger_seed)?;
                    build_claim_parts(
                        &candidate,
                        shares,
                        prior_balances,
                        &manifest_key,
                        &ledger_key,
                    )
                }));
            Ok(Ok(build.await??))
        };
        match tokio::time::timeout(lease.rebuild_deadline, rebuild).await {
            Ok(outcome) => outcome,
            Err(_) => Ok(Err(RebuildFailure::Retry(format!(
                "window read and audit rebuild exceeded the {} s deadline",
                lease.rebuild_deadline.as_secs()
            )))),
        }
    }

    /// The reason a rebuild failure gives the row.
    fn rebuild_reason(candidate: &Candidate, failure: RebuildFailure) -> String {
        match failure {
            RebuildFailure::Retry(reason) => reason,
            RebuildFailure::PriorBalancesChanged => format!(
                "as-issued balance snapshot {} is missing and the current balances are no longer the reference's; the audit the block commits to cannot be rebuilt here",
                hex::encode(candidate.window.prior_balances_digest)
            ),
            RebuildFailure::BalanceSnapshotMissing => format!(
                "as-issued balance snapshot {} is missing; pruned or never written",
                hex::encode(candidate.window.prior_balances_digest)
            ),
        }
    }

    /// Land the audit the block commits to, or say why that could not be
    /// done. [`Landing::Landed`] means the audit is durable: an earlier
    /// attempt landed it and the row authenticates against the block, or it
    /// was rebuilt now from the as-issued balances and landed at the
    /// revision observed immediately before the landing transaction. The
    /// builder admission, the rebuild, the signature and coinbase
    /// verification and the landing's own fences all run here, after the
    /// offer. Every refusal is returned as its reason so the caller settles
    /// the row; only node and database errors propagate.
    ///
    /// The rebuild reads `AsIssued`: the snapshot every enqueue writes for
    /// its reference. A row enqueued without one (a bare caller) falls back
    /// to a `Current` read, which proves the current set still hashes to the
    /// reference before returning it, so it is the as-issued set exactly
    /// when it succeeds; if the balances have moved the audit cannot be
    /// rebuilt anywhere and the reason says so.
    ///
    /// The parts are verified once, and only then is the revision observed,
    /// so however long the wait for build capacity and the verification
    /// were, a block that confirmed meanwhile does not fail the fence. Only
    /// the landing's transaction runs again when it loses the revision race
    /// anyway (#630), each time right after a fresh observation, with the
    /// landing phase's own budget. A retry lands only a block the fresh
    /// observation still shows active; one that left the active chain
    /// meanwhile is [`Landing::LeftActiveChain`], with nothing landed.
    async fn land_offered(&self, claim: &CandidateClaim, lease: CandidateLease) -> Result<Landing> {
        let candidate = &claim.candidate;
        match self.landed_audit_authenticated(claim).await? {
            Some(Ok(())) => return Ok(Landing::Landed),
            Some(Err(reason)) => return Ok(Landing::Refused(reason)),
            None => {}
        }
        if let Some(reason) = self.stored_inputs_mismatch(candidate)? {
            return Ok(Landing::Refused(reason));
        }
        let parts = match self
            .rebuild_claim_parts(claim, BalanceSource::AsIssued, lease)
            .await?
        {
            Ok(parts) => parts,
            Err(RebuildFailure::BalanceSnapshotMissing) => {
                match self
                    .rebuild_claim_parts(claim, BalanceSource::Current, lease)
                    .await?
                {
                    Ok(parts) => parts,
                    Err(failure) => {
                        return Ok(Landing::Refused(Self::rebuild_reason(candidate, failure)))
                    }
                }
            }
            Err(failure) => return Ok(Landing::Refused(Self::rebuild_reason(candidate, failure))),
        };
        // The rebuilt window is released off the runtime once the landing
        // and its retries return, whichever way they went. The same
        // blocking thread, holding no lock and no transaction, then trims
        // (#600), so glibc returns the heap the landing freed instead of
        // keeping it.
        let (trimmer, metrics) = (self.landing_trim.clone(), self.metrics.clone());
        let rebuilt = OffRuntime::new(claim.clone().with_parts(parts))
            .then(move || trimmer.after_landing(&metrics));
        let verified = match self
            .ledger
            .verify_landing(&rebuilt, &self.config.ledger_public_key)
            .await
        {
            Ok(verified) => verified,
            Err(error) => return Ok(Landing::Refused(format!("{error:#}"))),
        };
        // A refused landing rolled back before its first write, so a retry
        // lands once; an audit landed meanwhile by anyone else is compared,
        // never written again. The attempts borrow the claim, not the
        // release wrapper around it.
        let (rebuilt_claim, verified): (&CandidateClaim, _) = (&rebuilt, &verified);
        let landed = through_revision_races(
            &candidate.block_hash,
            RevisionRacePhase::Landing,
            &self.metrics,
            |retries| async move {
                let observation = self.observe_candidate(claim).await?;
                if retries > 0 && !observation.active {
                    return Ok(Ok(Landing::LeftActiveChain(observation.tip)));
                }
                Ok(self
                    .ledger
                    .land_verified_at_revision(rebuilt_claim, verified, observation.revision)
                    .await
                    .map(|_| Landing::Landed))
            },
        )
        .await?;
        Ok(landed.unwrap_or_else(|refusal| Landing::Refused(format!("{refusal:#}"))))
    }

    /// `unsent` is the owning attempt's record of an offer reservation it
    /// took and has not sent (see [`claim_release::UnsentOffer`]).
    async fn process_candidate_inner(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
        unsent: &claim_release::UnsentOffer,
    ) -> Result<()> {
        // #291: a frontend with PRISM_BLOCK_SUBMIT_ENABLED off processes no
        // claim. Its submit loop takes none; any other caller is refused here,
        // before the probe, the reservation or a settlement, so the row stays
        // as it is and its block never reaches the node.
        self.config.require_block_submission(format_args!(
            "block {} was not processed",
            claim.candidate.block_hash
        ))?;
        match claim.lifecycle.state {
            CandidateState::Pending => self.offer_candidate(claim, lease, unsent).await,
            // A reservation this or another frontend took and never recorded
            // an outcome for: the call may or may not have been made. Never
            // offered again; reconciled against the chain as unknown. (A
            // holder whose attempt knew it sent nothing returned the row to
            // `pending` itself; one that crashed or lost its claim could not.)
            CandidateState::OfferReserved => {
                let reserved_by = claim
                    .lifecycle
                    .offer
                    .reserved_by
                    .as_deref()
                    .unwrap_or("an unknown instance");
                let reply = format!(
                    "offer reservation recovered from {reserved_by}: the submitblock call may or may not have been made and its outcome was never recorded; delivery unknown"
                );
                self.settle_offered_candidate(claim, lease, OfferOutcome::Unknown, Some(reply))
                    .await
            }
            CandidateState::Offered | CandidateState::Reconciliation => {
                let outcome = claim
                    .lifecycle
                    .offer
                    .outcome
                    .context("offered candidate row records no offer outcome")?;
                let reply = claim.lifecycle.offer.reply.clone();
                self.settle_offered_candidate(claim, lease, outcome, reply)
                    .await
            }
        }
    }

    /// The offer phase of a pending candidate: the minimum before the one
    /// `submitblock` call. The proof was validated in Stratum and the row was
    /// authenticated at claim. An ordinary candidate passes the cached
    /// staleness screen; a leased candidate skips it (#350: its lease covered
    /// the work, and its block is offered before any supersession check).
    /// Then the durable reservation is taken, the strictly-live token is
    /// fenced immediately before the bounded RPC, and the node's answer is
    /// recorded. Builder admission, the rebuild, verification, landing and
    /// confirmation all follow in the post-offer phase.
    ///
    /// `unsent` holds the reservation while nothing has been sent: from the
    /// moment it commits until immediately before the request can leave
    /// ([`Coordinator::submit_block`]), and again once the node's answer
    /// proves the call did not run. However the attempt ends meanwhile (an
    /// error, its heartbeat dropping it, a shutdown), its owner then returns
    /// the reservation to `pending` (`claim_release`).
    async fn offer_candidate(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
        unsent: &claim_release::UnsentOffer,
    ) -> Result<()> {
        let candidate = &claim.candidate;
        let parent = header_parent(&candidate.block_bytes)?;
        if !candidate.leased
            && (self.observed_tip.read().await.as_deref() != Some(parent.as_str())
                || self.ledger.payout_revision().await? != candidate.payout_revision)
        {
            // Backlogged work commonly becomes stale before it is offered.
            // Cached hints only trigger this authoritative probe. A block
            // that is already active needs no offer, only its audit and its
            // confirmation; a superseded one is the one proven pre-offer
            // rejection that may abandon.
            let CandidateObservation {
                active,
                revision,
                tip,
                ..
            } = self.observe_candidate(claim).await?;
            if active {
                return self.adopt_active_candidate(claim, lease, &tip).await;
            }
            // #478 block capture: a superseded payout revision on the
            // still-current tip is not abandoned here. The block is a valid
            // proof on this parent; only the pool's payout snapshot moved. The
            // reservation below holds it to the overpay ceiling, and the
            // post-offer landing lands it as-issued at the observed revision,
            // carrying any payout divergence as debt (`land_offered`,
            // `ledger/blocks.rs`). A genuine parent change abandons, and so
            // does a superseded revision when capture is off.
            if tip != parent {
                self.ledger
                    .finish_candidate_at_revision(claim, false, Some("parent superseded"), revision)
                    .await?;
                return Ok(());
            }
            if self.config.capture_overpay_ceiling_bps == 0 && revision != candidate.payout_revision
            {
                self.ledger
                    .record_capture_disabled(candidate, revision)
                    .await?;
                self.metrics
                    .record_capture_decision(crate::metrics::CaptureDecision::AbandonedDisabled);
                self.ledger
                    .finish_candidate_at_revision(
                        claim,
                        false,
                        Some("payout revision or parent superseded"),
                        revision,
                    )
                    .await?;
                return Ok(());
            }
        }
        // The request is prepared here, before the reservation and the
        // fence, so nothing but the fence and the send itself sits between
        // the strictly-live token check and the node. A wall clock the
        // offer boundary cannot be read from is refused now, while the row
        // is still pending, rather than after the reservation.
        let params = json!([hex::encode(&candidate.block_bytes)]);
        unix_ms_now().context("the first-offer boundary needs the wall clock")?;
        // #578: from here until the node's answer is recorded, a graceful
        // shutdown finishes this attempt's offer instead of dropping it: a
        // committed reservation is never offered again by anyone.
        let section = self.offer_sections.open();
        // The durable reservation: once it commits, no claim on any
        // frontend, this one included after a crash, offers the block again.
        // A block whose payout revision was superseded is held to the
        // overpay ceiling in the same transaction (#478). An unknown bound
        // is an error like any other here: nothing is reserved, nothing is
        // abandoned, and the claim is retried.
        let mut reserved_current = false;
        // The gate as the reservation finds it, at the latest.
        let carry_generation = self.ledger.carry_gate_generation();
        match self
            .ledger
            .reserve_offer_within(claim, Some(self.config.capture_overpay_ceiling_bps))
            .await?
        {
            OfferReservation::Reserved { bound: None } => reserved_current = true,
            OfferReservation::Reserved { bound: Some(bound) } => {
                self.metrics
                    .record_capture_decision(crate::metrics::CaptureDecision::Offered);
                tracing::info!(
                    block = %candidate.block_hash,
                    candidate_revision = candidate.payout_revision,
                    observed_revision = bound.observed_revision,
                    overpay_bound_sats = %bound.bound_sats,
                    overpay_ceiling_sats = %bound.ceiling_sats,
                    "offering a block whose payout revision was superseded: its overpay bound is within the ceiling"
                );
            }
            OfferReservation::Refused(bound) => {
                let decision = if bound.ceiling_bps == 0 {
                    crate::metrics::CaptureDecision::AbandonedDisabled
                } else {
                    crate::metrics::CaptureDecision::AbandonedCeiling
                };
                self.metrics.record_capture_decision(decision);
                // Capture off keeps the pre-#478 reason; a ceiling refusal
                // names its bound and ceiling.
                let reason = if bound.ceiling_bps == 0 {
                    "payout revision or parent superseded".to_owned()
                } else {
                    format!(
                        "capture overpay bound {} sats exceeds the ceiling {} sats ({} bps of the coinbase value)",
                        bound.bound_sats, bound.ceiling_sats, bound.ceiling_bps
                    )
                };
                tracing::warn!(
                    block = %candidate.block_hash,
                    candidate_revision = candidate.payout_revision,
                    observed_revision = bound.observed_revision,
                    overpay_bound_sats = %bound.bound_sats,
                    overpay_ceiling_sats = %bound.ceiling_sats,
                    %reason,
                    "abandoning a block whose payout revision was superseded"
                );
                self.ledger
                    .finish_candidate_at_revision(
                        claim,
                        false,
                        Some(&reason),
                        bound.observed_revision,
                    )
                    .await?;
                return Ok(());
            }
        }
        // The reservation committed and nothing has been sent. Until the
        // send clears this, an attempt that fails, or that its heartbeat or a
        // graceful shutdown drops, has its owner return the reservation to
        // `pending` (`claim_release`). Nothing returns it when the submit
        // loop's task itself is aborted (`server.rs` aborts every task at
        // once on a `FrontendStop`, and any still running once its 30 s
        // shutdown join runs out) or panics: the owner goes with the task,
        // and the row keeps its reservation and recovers as unknown, as
        // after a crash. A reservation whose COMMIT reply was lost is an
        // error above, before this is set: the row may still be `pending`,
        // and it keeps the ordinary release (a committed one then recovers
        // as unknown, as before).
        unsent.hold(
            format!(
                "the attempt holding the reservation taken by {} stopped before its submitblock call was sent",
                self.config.instance_id
            ),
            false,
        );
        // #529: the reservation, and the candidate row before it, reach the
        // failover standby before the block leaves this frontend, within the
        // bound. The wait never holds the block: an unconfirmed one is logged
        // with the block hash, which the post-failover reconciliation reads,
        // and the block is offered anyway. It runs before the strictly-live
        // renewal, so that fence stays immediately before the send. It also
        // widens the reserved-but-unsent window (a crash here is delivery
        // unknown, never offered) to at most the bound; see
        // `ledger/standby_durability.rs`.
        #[cfg(test)]
        Self::probe(&self.offer_reserved_probe).await;
        if let Some(wait) = &self.config.offer_standby {
            self.await_offer_standby(wait, &candidate.block_hash).await;
        }
        // CONTRACT D-19: a dual-writer node has no failover standby. Its peer
        // adopts a block this node found if this node dies (S8), so the peer
        // should hold what adoption needs before the block leaves. Bounded,
        // and the block is offered whatever the wait finds.
        if let Some(wait) = &self.peer_ingest {
            self.await_peer_ingest(wait, candidate).await;
        }
        #[cfg(test)]
        self.offer_probe().await;
        // Renewal failure cancels the attempt even between periodic ticks.
        // Recheck the strictly-live token at the external mutation boundary.
        self.renew_candidate(claim, lease).await?;
        // 3.1 dual writer: the carry gate may have moved since the
        // reservation took this carry-paying block for current work. Then
        // nothing is sent: the reservation goes back to `pending`, due at
        // once, and the next attempt's reservation takes the capture path
        // (the bound, or abandonment with capture off). A leased candidate
        // was reserved without a revision check, as before.
        // The gate is this process's; a `carry-owner release` another
        // process committed reaches it only at the guard's next check, so
        // the journal is read here too. A read that fails is taken as
        // withdrawn: the reservation goes back to `pending` below, whereas
        // an error here would leave it reserved, a call that never ran.
        if reserved_current
            && !candidate.leased
            && (self
                .ledger
                .carry_paying_unsendable(&candidate.window.prior_balances_digest, carry_generation)
                || self
                    .ledger
                    .carry_claim_withdrawn(&candidate.window.prior_balances_digest)
                    .await
                    .unwrap_or_else(|error| {
                        tracing::warn!(block = %candidate.block_hash, error = %format!("{error:#}"), "could not read this node's journal before the offer; not sending this carry-paying block now");
                        true
                    }))
        {
            let reason = format!(
                "{}: the carry gate moved, or this node's journal stopped claiming ownership, after this carry-paying block was reserved as current work; the reservation taken by {} was returned to pending for another attempt",
                crate::ledger::OFFER_NOT_SENT_REASON_PREFIX,
                self.config.instance_id
            );
            // If this write fails, or the heartbeat drops it, the owner's
            // release returns the row instead, still due at once and with
            // this reason; a shutdown leaves the write to finish.
            unsent.returning(
                format!(
                    "the carry gate moved, or this node's journal stopped claiming ownership, after this carry-paying block was reserved as current work by {}, and its reservation was not offered",
                    self.config.instance_id
                ),
                true,
            );
            self.ledger.release_unmade_offer(claim, &reason).await?;
            unsent.returned();
            tracing::warn!(block = %candidate.block_hash, %reason, "the carry gate moved before the offer; the next attempt decides it again, through the capture path");
            return Ok(());
        }
        let (result, offered_at_ms) = self.submit_block(params, unsent).await?;
        // #522, #526: a call whose connection was never established, that
        // the node answered from its warmup, or that it refused with a
        // pre-dispatch 503, provably did not run, so nothing was offered.
        // The reservation goes back to `pending` for another attempt after
        // the ordinary backoff, with no outcome, no call time and no
        // first-offer sample. Every other failure may have run on the node
        // and stays unknown below.
        if let Some(not_run) = offer_not_executed(&result) {
            // Held again before the write: if it fails, or the heartbeat
            // drops it, the owner's release returns the reservation instead;
            // a shutdown leaves the write to finish.
            unsent.returning(
                format!(
                    "{not_run}; the reservation taken by {} was not offered",
                    self.config.instance_id
                ),
                false,
            );
            let reason = format!(
                "{}: {not_run}; the reservation taken by {} was returned to pending for another offer",
                crate::ledger::OFFER_NOT_SENT_REASON_PREFIX,
                self.config.instance_id
            );
            self.ledger.release_unsent_offer(claim, &reason).await?;
            unsent.returned();
            tracing::warn!(block = %candidate.block_hash, %reason, "the node never ran the block offer; it will be offered again");
            return Ok(());
        }
        // The one sample, emitted once the one call has returned, from the
        // start time captured immediately before it: a crash during the call
        // loses the sample (the approved unknown-timing exception), and no
        // sample is ever emitted for a call that never began.
        self.observe_first_offer(claim, offered_at_ms);
        let (outcome, reply) = classify_offer(&result);
        // A definitive acceptance is not an active-chain observation: the
        // block may have lost a tip race. The landing observation below or a
        // later reconcile proof lands it; a proven orphan closes it (#493).
        if outcome == OfferOutcome::Accepted {
            self.metrics
                .accepted_unlanded_block(&candidate.block_hash, candidate.found_block.block_height);
        }
        self.ledger
            .record_offer(claim, offered_at_ms, outcome, reply.as_deref())
            .await?;
        drop(section);
        self.settle_offered_candidate(claim, lease, outcome, reply)
            .await
    }

    /// #529: wait for the failover standby's flush before a found block's
    /// offer, then count and log how the wait ended.
    async fn await_offer_standby(&self, wait: &crate::ledger::OfferStandbyWait, block_hash: &str) {
        let crate::ledger::StandbyWait { waited, durability } =
            self.ledger.await_standby_flush(wait).await;
        let outcome = durability.outcome();
        let (standby, waited_us) = (wait.application_name.as_str(), waited.as_micros() as u64);
        if matches!(durability, crate::ledger::StandbyDurability::Confirmed) {
            tracing::info!(
                block = %block_hash,
                standby,
                outcome = outcome.as_str(),
                waited_us,
                "block offer standby wait confirmed: the failover standby holds the reservation"
            );
        } else {
            tracing::warn!(
                block = %block_hash,
                standby,
                outcome = outcome.as_str(),
                waited_us,
                lag_bytes = durability.lag_bytes(),
                error = durability.error(),
                "block offer standby wait unconfirmed: offering without a confirmed failover copy; reconcile this block after a failover"
            );
        }
        self.metrics.record_offer_standby_wait(outcome);
    }

    /// D-19: wait for the peer to hold this node's shares through the block's
    /// window and the prepared record it was built on, then count and log how
    /// the wait ended.
    async fn await_peer_ingest(
        &self,
        wait: &crate::peer_sync::PeerIngestWait,
        candidate: &crate::ledger::Candidate,
    ) {
        // This node's own read is inside the wait's bound too. If it fails,
        // or the job or its record is gone (pruned while the block waited),
        // nothing proves the peer holds it, and the offer goes unconfirmed at
        // once. The record is the one the block's issued job names, not any
        // other prepared over the same window.
        let needs = async {
            let prepared = match self.ledger.dual_writer_identity() {
                Some(identity) => {
                    self.ledger
                        .own_prepared_sync_seq(identity.node, &candidate.job_id)
                        .await?
                }
                None => None,
            };
            Ok(crate::peer_sync::AdoptionNeeds {
                share_seq: candidate
                    .window
                    .shares
                    .and_then(|range| i64::try_from(range.last_share_seq).ok()),
                first_share_seq: candidate
                    .window
                    .shares
                    .and_then(|range| i64::try_from(range.first_share_seq).ok()),
                prepared_sync_seq: prepared,
            })
        };
        let (waited, outcome, needs) = wait.wait(needs).await;
        let waited_us = waited.as_micros() as u64;
        match &outcome {
            crate::peer_sync::PeerIngest::Confirmed => tracing::info!(
                block = %candidate.block_hash,
                waited_us,
                "block offer peer ingest wait confirmed: the peer holds what adopting the block needs"
            ),
            unconfirmed => tracing::warn!(
                block = %candidate.block_hash,
                outcome = unconfirmed.outcome(),
                // The peer's, or this node's own read of the needs.
                detail = match unconfirmed {
                    crate::peer_sync::PeerIngest::Unreachable(detail) => detail.as_str(),
                    _ => "",
                },
                waited_us,
                needs = ?needs,
                "block offer peer ingest wait unconfirmed: offering before the peer holds what adopting the block needs"
            ),
        }
        self.metrics.record_peer_ingest_wait(outcome.outcome());
    }

    /// A pending block the chain already holds, found by the pre-offer
    /// probe: a frontend offered it and lost the outcome before this
    /// lifecycle existed, or reconciliation confirmed it. It needs no offer.
    /// Before anything lands it is adopted, durably, into the
    /// no-resubmission lifecycle with the node's evidence: a crash after this
    /// point recovers it as a reconciliation row that never offers, a later
    /// reorg cannot abandon it, and its landing runs under the post-offer
    /// rules, as-issued. The original offer's time is unknown and stays so.
    async fn adopt_active_candidate(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
        tip: &str,
    ) -> Result<()> {
        let evidence = crate::ledger::adoption_evidence(
            &claim.candidate.block_hash,
            claim.candidate.found_block.block_height,
            tip,
        );
        let reason = format!(
            "adopted before any recorded offer: {evidence}; the original offer time is unknown, never offered again"
        );
        tracing::warn!(block = %claim.candidate.block_hash, %reason, "adopting an active pending block");
        self.ledger
            .adopt_active_candidate(claim, &evidence, &reason)
            .await?;
        self.settle_offered_candidate(claim, lease, OfferOutcome::Unknown, Some(evidence))
            .await
    }

    /// The post-offer phase, for the attempt that offered and for every
    /// recovery of an offered, reserved or adopted row: observe the chain,
    /// land the audit the block commits to at the observed revision, observe
    /// again, and finish the row as submitted once the block is proven active
    /// now. Nothing here offers, and nothing here abandons: a block that is
    /// not active, a landing that was refused, and a node or database error
    /// after the offer all settle the row in reconciliation with the reason
    /// and keep every piece of evidence, to be retried with read-only chain
    /// observations and never another `submitblock`. Only
    /// when even that settlement cannot be written (the database is
    /// unavailable, or the claim was lost) does the error propagate, and the
    /// row keeps its reservation or offer record for a later recovery. A
    /// write refused only because the payout revision moved after its
    /// observation is not a failure: it is observed and written again, within
    /// its own phase's [`RevisionRetry`] budget (#630), one for the landing
    /// and one for the settlement, and reaches reconciliation only once that
    /// budget is spent.
    async fn settle_offered_candidate(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
        outcome: OfferOutcome,
        reply: Option<String>,
    ) -> Result<()> {
        let block = &claim.candidate.block_hash;
        let offer = describe_offer(outcome, reply.as_deref());
        let error = match self.settle_offered_inner(claim, lease, &offer).await {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        let reason = format!("post-offer processing failed ({offer}): {error:#}");
        match self.ledger.reconcile_candidate(claim, &reason).await {
            Ok(()) => {
                tracing::error!(
                    %block,
                    %reason,
                    "ALERT: offered candidate could not be processed; kept for reconciliation, never offered again"
                );
                Ok(())
            }
            Err(settlement) => Err(error.context(format!(
                "and the row could not be settled in reconciliation either ({settlement:#}); it keeps its offer record for recovery"
            ))),
        }
    }

    async fn settle_offered_inner(
        &self,
        claim: &CandidateClaim,
        lease: CandidateLease,
        offer: &str,
    ) -> Result<()> {
        let block = &claim.candidate.block_hash;
        match self.land_offered(claim, lease).await? {
            Landing::Landed => {}
            Landing::Refused(reason) => {
                let reason = format!(
                    "{} ({offer}): {reason}",
                    crate::ledger::LANDING_FAILED_REASON_PREFIX
                );
                tracing::error!(
                    %block,
                    %reason,
                    "ALERT: offered candidate could not land; kept for reconciliation, never offered again"
                );
                return self.ledger.reconcile_candidate(claim, &reason).await;
            }
            Landing::LeftActiveChain(tip) => {
                let reason = format!(
                    "{} (tip {tip}) while its landing retried a lost payout revision race after the offer ({offer}); nothing landed; kept for reconciliation, never offered again",
                    crate::ledger::LEFT_ACTIVE_CHAIN_REASON_PREFIX
                );
                tracing::warn!(%block, %reason, "offered candidate awaits chain reconciliation");
                return self.ledger.reconcile_candidate(claim, &reason).await;
            }
        }
        // A null reply can still describe a known side-chain block, and the
        // landing may have taken long: only active-chain evidence observed
        // now, at a revision proven now, advances the shared payout state.
        // The landing is durable from here on and is never repeated: a
        // settlement that loses the revision race (#630) observes again and
        // settles from that newer observation, whatever it now shows. A
        // sibling that confirmed the block meanwhile already committed its
        // confirmation and credit; the finish then records only the row's
        // own completion.
        let settled = through_revision_races(
            block,
            RevisionRacePhase::Settlement,
            &self.metrics,
            |_| async move {
                let observation = self.observe_candidate(claim).await?;
                if observation.active {
                    return Ok(self
                        .ledger
                        .finish_candidate_counted_at_revision(
                            claim,
                            true,
                            None,
                            observation.revision,
                        )
                        .await
                        .map(|(first_confirmation, _)| Settled::Finished(first_confirmation)));
                }
                // The proven orphan (#415): the audit above is durable, and
                // this one coherent observation shows a DIFFERENT block
                // active at the candidate's height with the configured
                // confirmations. The row is settled terminal at the observed
                // revision, with the evidence as its reason; a reorg
                // reconciler that confirmed the block meanwhile has bumped
                // that revision, so the settlement is refused and the next
                // observation decides again. An observation that failed
                // never reaches here, so a failed observation never settles.
                if let Some(reason) = self.orphan_evidence(claim, &observation) {
                    return Ok(self
                        .ledger
                        .orphan_candidate_at_revision(claim, &reason, observation.revision)
                        .await
                        .map(|()| Settled::Orphaned(reason)));
                }
                Ok(Ok(Settled::NotActive))
            },
        )
        .await??;
        // Everything below follows a committed settlement only; a refused
        // one reports nothing terminal.
        match settled {
            Settled::Finished(first_confirmation) => {
                self.blocks
                    .fetch_add(u64::from(first_confirmation), Ordering::Relaxed);
                self.wake.notify_one();
                Ok(())
            }
            Settled::Orphaned(reason) => {
                self.metrics.record_candidate_orphaned();
                tracing::warn!(%block, %reason, "offered candidate settled as a proven orphan");
                Ok(())
            }
            Settled::NotActive => {
                let reason = format!(
                    "{} ({offer}); kept for reconciliation, never offered again",
                    crate::ledger::NOT_ACTIVE_AFTER_OFFER_REASON_PREFIX
                );
                tracing::warn!(%block, %reason, "offered candidate awaits chain reconciliation");
                self.ledger.reconcile_candidate(claim, &reason).await
            }
        }
    }

    /// The evidence that settles an offered candidate as a proven orphan, or
    /// `None` while the chain has not proven it: the candidate's own block
    /// is active, no block is active at its height yet (the tip is below
    /// it), or the competitor has fewer than
    /// `PRISM_CANDIDATE_ORPHAN_CONFIRMATIONS` confirmations. Confirmations
    /// are counted from the tip the observation proved coherent
    /// (`tip_height - height + 1` for a block at `height`), so the verdict
    /// and the revision it is written at come from the same observation.
    fn orphan_evidence(
        &self,
        claim: &CandidateClaim,
        observation: &CandidateObservation,
    ) -> Option<String> {
        let height = claim.candidate.found_block.block_height;
        // The candidate's own hash at its height is exactly
        // `observation.active`. The tip height is the node's report: the
        // subtraction stays checked rather than trusting that `at_height` is
        // only ever read at or below it, and the count saturates.
        let competitor = observation.at_height.as_deref()?;
        if competitor == claim.candidate.block_hash {
            return None;
        }
        let confirmations = observation
            .tip_height
            .checked_sub(height)?
            .saturating_add(1);
        let required = self.config.candidate_orphan_confirmations;
        if confirmations < required {
            return None;
        }
        Some(format!(
            "proven orphan: block {competitor} is active at height {height} with {confirmations} confirmations (tip {} at height {}, {required} required) and block {} is not on the active chain; settled terminal with its landed audit kept for a reorg back, never offered again",
            observation.tip, observation.tip_height, claim.candidate.block_hash
        ))
    }

    /// The one proof-to-first-offer sample for a block, emitted by the
    /// attempt that holds the reservation once its `submitblock` call has
    /// returned, from the start time captured immediately before the call,
    /// and never anywhere else: a recovered reservation does not reach this
    /// point, so no second frontend can observe the same offer. Provenance:
    /// `proof_observed_at_ms` is the enqueuing frontend's wall clock and
    /// `offered_at_ms` this frontend's, so the interval spans two hosts' wall
    /// clocks and a negative one is skew, dropped with a warning rather than
    /// clamped to zero. A row without a proof time, written before 011 or by
    /// a bare enqueue, yields no sample. The durable `offered_at_ms` the
    /// outcome commit records is the marker of the sample this process took;
    /// a crash during the call or before that commit loses the sample with
    /// the process, and the recovery records none, which is the approved
    /// at-most-once exception.
    fn observe_first_offer(&self, claim: &CandidateClaim, offered_at_ms: i64) {
        let block = &claim.candidate.block_hash;
        let Some(proof_ms) = claim.lifecycle.proof_observed_at_ms else {
            tracing::info!(
                %block,
                "first offer: the proof observation time is unknown for this row; no latency sample"
            );
            return;
        };
        match u64::try_from(offered_at_ms.saturating_sub(proof_ms)) {
            Ok(millis) => self
                .metrics
                .observe_first_offer(Duration::from_millis(millis)),
            Err(_) => tracing::warn!(
                %block,
                proof_observed_at_ms = proof_ms,
                offered_at_ms,
                "first offer: the offering frontend's wall clock is behind the enqueuing frontend's; skew, no latency sample"
            ),
        }
    }

    #[cfg(test)]
    async fn offer_probe(&self) {
        Self::probe(&self.offer_probe).await;
    }

    #[cfg(test)]
    async fn probe(seam: &std::sync::Mutex<Option<Arc<OfferProbe>>>) {
        let probe = seam.lock().unwrap().clone();
        if let Some(probe) = probe {
            struct Left<'a>(&'a std::sync::atomic::AtomicBool);
            impl Drop for Left<'_> {
                fn drop(&mut self) {
                    self.0.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            let _left = Left(&probe.left);
            probe.entered.notify_one();
            probe.release.notified().await;
        }
    }

    /// The one bounded `submitblock` call of a prepared request. The wall
    /// clock is read immediately before the request is sent, after the token
    /// fence and after the request was prepared: the actual call boundary,
    /// which is what `offered_at_ms` records and where the sample starts.
    /// `unsent` is cleared at the same boundary: from here the request may
    /// leave this process, and the reservation is no longer provably unsent.
    async fn submit_block(
        &self,
        params: Value,
        unsent: &claim_release::UnsentOffer,
    ) -> Result<(Result<Value>, i64)> {
        let offered_at_ms = unix_ms_now()?;
        // Synchronously before the call's future is first polled: nothing of
        // the request is written before that poll.
        unsent.sending();
        let result = self
            .rpc
            .call_timeout(
                "submitblock",
                params,
                Some(self.config.block_submit_timeout),
            )
            .await;
        Ok((result, offered_at_ms))
    }

    pub async fn submit_loop(self: Arc<Self>, shutdown: watch::Receiver<bool>) {
        if !self.config.block_submit_enabled {
            return Self::hold_candidates(shutdown).await;
        }
        self.submit_loop_with(CANDIDATE_LEASE, shutdown).await
    }

    /// `PRISM_BLOCK_SUBMIT_ENABLED` off (#291): claim nothing until shutdown.
    /// Every unfinished row stays as it is, a found block `pending`, counted
    /// by the candidate gauges and left for a frontend with submission
    /// enabled; nothing reaches the node's `submitblock`.
    async fn hold_candidates(mut shutdown: watch::Receiver<bool>) {
        tracing::warn!(
            "{}; the submit loop claims no candidate",
            crate::config::BLOCK_SUBMIT_DISABLED
        );
        // As in the drain, any change or a closed channel ends the hold.
        let _ = shutdown.changed().await;
    }

    async fn submit_loop_with(
        self: Arc<Self>,
        lease: CandidateLease,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // #529: claims whose failed attempt could not be released, retried
        // here until the database answers or their lease ends.
        let mut unreleased = claim_release::Unreleased::default();
        'claims: loop {
            tokio::select! {_=shutdown.changed()=>break,_=tick.tick()=>{}}
            unreleased.retry_one(&self.ledger, lease).await;
            // A shutdown signalled meanwhile claims nothing new.
            if shutdown.has_changed().unwrap_or(true) {
                break;
            }
            let claimed_at = tokio::time::Instant::now();
            match self.ledger.claim_candidate(lease.seconds).await {
                Ok(Some(claim)) => {
                    let attempt = claim_release::Attempt::new(claim, claimed_at, lease);
                    // The running future borrows `attempt`, so it is gone
                    // before anything below releases the claim.
                    let (outcome, stopping) = {
                        let mut running = std::pin::pin!(attempt.run(&self, lease));
                        loop {
                            tokio::select! {
                                _ = shutdown.changed() => {
                                    // #578: an offer in flight is sent and
                                    // recorded before the attempt is dropped.
                                    let stop = unreleased.stop_deadline();
                                    let left =
                                        stop.saturating_duration_since(tokio::time::Instant::now());
                                    let bound = self.offer_section_bound(lease).min(left);
                                    // An attempt that still holds a
                                    // reservation it never sent once only the
                                    // lease's bound of the stop budget is left
                                    // is cut then, so the hand-back below has
                                    // that bound to return it to `pending`.
                                    // One that is sending or recording keeps
                                    // the whole wait, and so does one that is
                                    // returning its unsent reservation itself:
                                    // cut, its write would run on in the
                                    // server holding the row lock that the
                                    // hand-back's same write then waits for.
                                    let cut_at = stop.checked_sub(lease.timeout).unwrap_or(stop);
                                    let unsent_at_cut = async {
                                        tokio::time::sleep_until(cut_at).await;
                                        while !attempt.holds_unsent_offer() {
                                            tokio::time::sleep(Duration::from_millis(20)).await;
                                        }
                                        tracing::warn!(
                                            left_ms = stop
                                                .saturating_duration_since(tokio::time::Instant::now())
                                                .as_millis() as u64,
                                            "shutdown stops waiting for a found block's offer that was never sent, so that its reservation can be returned to pending"
                                        );
                                    };
                                    let driven = async {
                                        tokio::select! {
                                            biased;
                                            result = running.as_mut() => Some(result),
                                            () = unsent_at_cut => None,
                                        }
                                    };
                                    let mut finished = self
                                        .finish_offer_section(std::pin::pin!(driven), bound)
                                        .await
                                        .flatten();
                                    // The section's bound can end inside the
                                    // attempt's own return of its unsent
                                    // reservation. That write is left to
                                    // finish within the stop budget (once it
                                    // is done, the attempt only returns); a
                                    // failed one goes to the failed attempt's
                                    // release below, and one still running at
                                    // the stop is dropped then, leaving the
                                    // hand-back no budget to start another.
                                    if finished.is_none()
                                        && attempt.returns_unsent_offer()
                                        && tokio::time::Instant::now() < stop
                                    {
                                        tracing::warn!(
                                            left_ms = stop
                                                .saturating_duration_since(tokio::time::Instant::now())
                                                .as_millis() as u64,
                                            "shutdown leaves a found block's attempt to finish returning its unsent offer reservation to pending"
                                        );
                                        finished =
                                            tokio::time::timeout_at(stop, running.as_mut()).await.ok();
                                    }
                                    break (finished, true);
                                }
                                result = &mut running => break (Some(result), false),
                                // Deferred releases keep their schedule while
                                // this attempt runs.
                                () = unreleased.retry_when_due(&self.ledger, lease) => {}
                            }
                        }
                    };
                    match outcome {
                        Some(Ok(())) => {}
                        Some(Err(error)) => {
                            unreleased
                                .release(&self.ledger, attempt.failed(error), lease)
                                .await
                        }
                        // #573: dropped mid-attempt by the shutdown.
                        None => {
                            let left = unreleased
                                .stop_deadline()
                                .saturating_duration_since(tokio::time::Instant::now());
                            attempt
                                .hand_back_at_shutdown(&self.ledger, lease.timeout.min(left))
                                .await
                        }
                    }
                    if stopping {
                        break 'claims;
                    }
                }
                Ok(None) => {}
                Err(error) => tracing::warn!(%error,"candidate polling failed"),
            }
        }
        unreleased.release_at_shutdown(&self.ledger, lease).await;
    }

    pub async fn health(&self) -> Value {
        self.health_report().await.0
    }

    /// Close the dual-writer health pool, if any: at shutdown, beside the
    /// ledger's pool.
    pub async fn close_health_pool(&self) {
        if let Some(dual) = &self.dual_writer {
            dual.close().await;
        }
    }

    /// How many dual-writer health refreshes (the writer probe and the health
    /// reads) this frontend has run; `None` for a single writer.
    pub fn dual_writer_health_refreshes(&self) -> Option<u64> {
        self.dual_writer
            .as_ref()
            .map(crate::readiness::dual_writer::DualWriterReadiness::refreshes)
    }

    /// `health`, and in dual-writer mode (3.1) the report it was read with,
    /// for admission and the metrics. A dual-writer frontend is ready only
    /// while its own log is caught up and its writer is local; a single
    /// writer's health is exactly 3.0's.
    pub(crate) async fn health_report(
        &self,
    ) -> (
        Value,
        Option<crate::readiness::dual_writer::DualWriterReport>,
    ) {
        let (poll_age, fee_floor) = {
            let readiness = self.readiness.read().await;
            (
                readiness.last_poll.map(|time| time.elapsed().as_secs_f64()),
                readiness.ctv_fee_floor,
            )
        };
        let prepared = self.prepared.read().await.clone();
        let observed = self.observed_tip.read().await.as_deref().map(str::to_owned);
        // #664: the cluster's hold in the same statement, as last read.
        // 3.1: a dual-writer frontend reads it in its health refresh, on its
        // own health pool beside its writer probe and within the probe's
        // budget, at most one refresh at a time and one per reuse window
        // however many callers ask: a saturated ledger pool never delays it,
        // a flood of Stratum health probes cannot starve it, and a dead or
        // hung database makes this publication within seconds (and withdraws
        // the node) instead of holding it for the ledger pool's whole acquire
        // timeout. Reads that fail or run out of time are a failed read. A
        // single writer reads as in 3.0.
        let (reads, dual) = match &self.dual_writer {
            Some(dual) => {
                let (report, reads) = dual.report(&self.ledger.pool, self.peer_sync.get()).await;
                (
                    reads.context("the health reads failed or ran out of time"),
                    Some(report),
                )
            }
            None => (self.ledger.health_reads().await, None),
        };
        let (revision, hold) = match reads {
            Ok((revision, hold)) => (revision, Some(hold)),
            Err(_) => (None, None),
        };
        let hold = self.submission_hold.observe(hold);
        let ready = prepared.as_ref().is_some_and(|work| {
            work.template["previousblockhash"].as_str() == observed.as_deref()
                && Some(work.snapshot.payout_revision) == revision
                && (!self.config.ctv_enabled
                    || work
                        .fee
                        .zip(fee_floor)
                        .is_some_and(|(fee, floor)| validate_fee_floor(fee, floor).is_ok()))
        }) && poll_age
            .is_some_and(|age| age < self.config.health_timeout.as_secs_f64());
        let ready = ready
            && dual
                .as_ref()
                .is_none_or(crate::readiness::dual_writer::DualWriterReport::serving);
        let status = if ready {
            "ok"
        } else {
            dual.as_ref()
                .and_then(crate::readiness::dual_writer::DualWriterReport::status)
                .unwrap_or("unavailable")
        };
        let Value::Object(mut fields) = json!({"ok":ready,"status":status,"backend":"postgres","instance_id":self.config.instance_id,"runtime_workers":self.config.runtime_workers,"block_submission_enabled":self.config.block_submit_enabled,"block_submission_hold":submission_hold_report(hold.as_ref()),"tip_poll_age_seconds":poll_age,"accepted_share_count":self.accepted.load(Ordering::Relaxed),"found_block_count":self.blocks.load(Ordering::Relaxed),"template_generation":prepared.as_ref().map(|p|p.generation),"template_age_seconds":prepared.as_ref().map(|p|p.created.elapsed().as_secs_f64()),"observed_tip":observed,"payout_state_generation":prepared.as_ref().map(|p|p.snapshot.payout_revision)})
        else {
            unreachable!("coordinator health fields are an object");
        };
        if let Some(dual) = &dual {
            fields.insert("dual_writer".into(), dual.value.clone());
        }
        (HeartbeatHealth::new(ready, fields).into_value(), dual)
    }
}

/// The cluster's block submission hold (#664) as this frontend last read it:
/// unknown until a read succeeds, then the latest successful read. A failed
/// read keeps that, so a database outage does not report every frontend as
/// held; nothing enforces the hold from here, since every claim and
/// reservation reads it itself.
#[derive(Default)]
struct SubmissionHoldView(std::sync::Mutex<Option<Option<crate::ledger::SubmissionHold>>>);

impl SubmissionHoldView {
    /// Record a read, `None` when it failed, and return the hold as last
    /// read. A change is logged once, where the operator who set or cleared
    /// it looks.
    fn observe(
        &self,
        read: Option<Option<crate::ledger::SubmissionHold>>,
    ) -> Option<Option<crate::ledger::SubmissionHold>> {
        let mut known = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(current) = read else {
            return known.clone();
        };
        if known.as_ref() != Some(&current) {
            match &current {
                Some(hold) => tracing::warn!(
                    reason = %hold.reason,
                    set_at = %hold.set_at,
                    set_by = %hold.set_by,
                    "the cluster holds block submission: no frontend claims a candidate, offers a block or sends a CTV fanout until `qbit-prism-server submission-hold clear`"
                ),
                None if matches!(*known, Some(Some(_))) => tracing::warn!(
                    "the cluster's block submission hold was cleared: frontends with submission enabled offer pending candidates again"
                ),
                None => {}
            }
            *known = Some(current);
        }
        known.clone()
    }
}

/// The cluster's block submission hold as health and the heartbeat report
/// it (#664): `held` is null until the frontend has read it.
fn submission_hold_report(read: Option<&Option<crate::ledger::SubmissionHold>>) -> Value {
    let hold = read.and_then(Option::as_ref);
    json!({
        "held": read.map(Option::is_some),
        "reason": hold.map(|hold| &hold.reason),
        "set_at": hold.map(|hold| &hold.set_at),
        "set_by": hold.map(|hold| &hold.set_by),
    })
}

/// Job preparation found the authority its work was read with retired: a
/// payout revision or balance change, a tip its parent lost, a lease or
/// publication the work no longer matches, or a window this primary does not
/// hold (#619). It reads as the refusal's own context, as the log always has.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct WorkRetired(&'static str);

/// The job's CTV fee is below the live relay floor, or the floor is unknown.
/// Displays as the refusal it carries, so the deferral's log line is unchanged.
#[derive(Debug)]
struct JobFeeRefused(anyhow::Error);

impl std::fmt::Display for JobFeeRefused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, formatter)
    }
}

impl std::error::Error for JobFeeRefused {}

/// The first check that refused a job preparation (#622), for its counter.
fn job_deferral(error: &anyhow::Error) -> crate::metrics::JobDeferral {
    use crate::metrics::JobDeferral;
    use tip_observation::TipRefusal;
    match error.downcast_ref::<TipRefusal>() {
        Some(TipRefusal::PollingStale) => JobDeferral::TipPollingStale,
        Some(TipRefusal::PollingUnavailable) => JobDeferral::TipPollingUnavailable,
        Some(TipRefusal::NewTipPending) => JobDeferral::NewTipPending,
        None if error.is::<WorkRetired>() => JobDeferral::WorkRetired,
        None if error.is::<JobFeeRefused>() => JobDeferral::FeeFloor,
        None => JobDeferral::Other,
    }
}

/// The 32-byte P2MR program, as hex, that a pool-fee address pays, checked
/// through the node; shared by the frontend and the `carry-owner` scan.
pub(crate) async fn pool_fee_address_program(rpc: &Rpc, address: &str) -> Result<String> {
    let validation = rpc.call("validateaddress", json!([address])).await?;
    let script = validation["scriptPubKey"]
        .as_str()
        .context("pool fee address has no script")?;
    ensure!(
        validation["isvalid"] == true
            && script.starts_with("5220")
            && hex::decode(script)?.len() == 34,
        "pool fee address must be P2MR"
    );
    Ok(script[4..].into())
}

fn header_parent(block: &[u8]) -> Result<String> {
    let bytes = block.get(4..36).context("truncated block header")?;
    Ok(hex::encode(bytes.iter().rev().copied().collect::<Vec<_>>()))
}

impl MiningBackend for Coordinator {
    async fn observed_tip_hint(&self) -> Option<crate::stratum::RetentionTip> {
        self.observed_tip.read().await.retention_hint()
    }
    async fn published_work_hint(&self) -> Option<(String, i64)> {
        let prepared = self.prepared.read().await.clone()?;
        let parent = prepared.template["previousblockhash"].as_str()?.to_owned();
        Some((parent, prepared.snapshot.payout_revision))
    }
    type Context = JobContext;

    async fn health_ready(&self) -> bool {
        self.health().await["ready"] == true
    }

    async fn worker_difficulty(
        &self,
        listener: &str,
        worker: &Worker,
        ttl_seconds: u64,
    ) -> Result<Option<(f64, Duration)>> {
        let hint = self
            .ledger
            .worker_difficulty(listener, &worker.username, ttl_seconds)
            .await?;
        Ok(hint.map(|hint| (hint.difficulty, Duration::from_millis(hint.age_ms))))
    }

    /// Refused: the coordinator writes hints only through
    /// [`MiningBackend::write_difficulty_hint`], whose statements PostgreSQL
    /// ends by the writer's deadline (#872). The trait's default here would
    /// silently write nothing, and the ledger's own calls write unbounded, so
    /// a caller that reaches this fails, and its hint counts as `failed`.
    async fn remember_worker_difficulty(
        &self,
        _listener: &str,
        _worker: &Worker,
        _difficulty: f64,
        _share_id: Option<&str>,
        _downward_only: bool,
    ) -> Result<()> {
        anyhow::bail!("the coordinator writes difficulty hints only under the writer's deadline, through write_difficulty_hint")
    }

    async fn write_difficulty_hint(
        &self,
        listener: &str,
        worker: &Worker,
        difficulty: f64,
        share_id: Option<&str>,
        ttl_seconds: u64,
        deadline: crate::ledger::HintDeadline,
    ) -> Result<Option<(f64, Duration)>> {
        if let Some(share_id) = share_id {
            ensure!(
                share_id.starts_with(&format!("{}:", worker.username)),
                "difficulty evidence belongs to another worker"
            );
        }
        let hint = self
            .ledger
            .write_worker_difficulty_hint(
                listener,
                &worker.username,
                difficulty,
                share_id,
                ttl_seconds,
                deadline,
            )
            .await?;
        Ok(hint.map(|hint| (hint.difficulty, Duration::from_millis(hint.age_ms))))
    }

    async fn new_session_id(&self) -> Result<crate::ledger::SessionId, StratumError> {
        // #655: allocation is a ledger statement, so a session timeout that
        // passes while it waits is the database's.
        on_database(self.ledger.new_session_id())
            .await
            .map_err(|error| {
                if error.is::<crate::ledger::SessionAllocationExhausted>() {
                    protocol_error("session-allocation-exhausted", &error.to_string())
                } else {
                    protocol_error(DATABASE_UNAVAILABLE, "database unavailable")
                }
            })
    }

    async fn authorize(&self, username: &str) -> Result<Worker, StratumError> {
        if username.is_empty() || username.len() > 512 || username.chars().any(char::is_control) {
            return Err(protocol_error("unauthorized-worker", "invalid username"));
        }
        let (address, worker_name) = username
            .split_once('.')
            .map_or((username, None), |(address, worker)| {
                (address, Some(worker.to_string()))
            });
        let worker = |identity: payout_identity::PayoutIdentity| Worker {
            username: username.into(),
            payout_address: identity.payout_address,
            worker_name: worker_name.clone(),
            p2mr_program_hex: identity.p2mr_program_hex,
        };
        // Only the address decides the payout, so a new worker suffix on a
        // known address costs no node RPC (#823).
        if let Some(identity) = self.identities.cached(address) {
            return Ok(worker(identity));
        }
        // A session behind another's validation of the same address reads
        // its result instead of repeating it. That wait and the wait for a
        // validation slot share one bound.
        let deadline = tokio::time::Instant::now() + payout_identity::VALIDATION_WAIT;
        let flight = self.identities.flight(address);
        let _flight = tokio::time::timeout_at(deadline, flight.lock())
            .await
            .map_err(|_| self.identities.refuse(&self.metrics))?;
        if let Some(identity) = self.identities.cached(address) {
            return Ok(worker(identity));
        }
        // One slot covers the address and, when the node refuses it, the
        // fallback, so a definitive refusal is never lost to a second wait
        // under the spent bound.
        let slot = self
            .identities
            .validation_slot(deadline)
            .await
            .ok_or_else(|| self.identities.refuse(&self.metrics))?;
        // #933: a validation that does not complete is counted, by reason,
        // with its unchanged answer.
        use crate::metrics::AuthorizeFailureReason::{NodeAnswerInvalid, NodeUnavailable};
        let incomplete = |reason, message| {
            payout_identity::payout_validation_incomplete(&self.metrics, reason, message)
        };
        let resolve = |address: String| async move {
            let validation = self
                .rpc
                .call("validateaddress", json!([address]))
                .await
                .map_err(|_| {
                    incomplete(NodeUnavailable, "payout address validation unavailable")
                })?;
            match validation["isvalid"].as_bool() {
                Some(false) => return Ok(None),
                Some(true) => {}
                None => {
                    return Err(incomplete(
                        NodeAnswerInvalid,
                        "invalid address validation response",
                    ))
                }
            }
            let script = validation["scriptPubKey"].as_str().ok_or_else(|| {
                incomplete(NodeAnswerInvalid, "address validation has no payout script")
            })?;
            let script = hex::decode(script).map_err(|_| {
                incomplete(
                    NodeAnswerInvalid,
                    "address validation has an invalid payout script",
                )
            })?;
            if script.len() == 34 && script.starts_with(&[0x52, 0x20]) {
                return Ok(Some((address, hex::encode(&script[2..]))));
            }
            // Preserve fallback for complete standard address scripts that
            // Prism cannot pay, but not malformed or unrecognized RPC output.
            let unsupported = (script.len() == 25
                && script.starts_with(&[0x76, 0xa9, 0x14])
                && script.ends_with(&[0x88, 0xac]))
                || (script.len() == 23
                    && script.starts_with(&[0xa9, 0x14])
                    && script.ends_with(&[0x87]))
                || (script.len() == 22 && script.starts_with(&[0x00, 0x14]))
                || (script.len() == 34 && script.starts_with(&[0x00, 0x20]))
                || ((4..=42).contains(&script.len())
                    && (0x51..=0x60).contains(&script[0])
                    && usize::from(script[1]) == script.len() - 2);
            if unsupported {
                Ok(None)
            } else {
                Err(incomplete(
                    NodeAnswerInvalid,
                    "address validation has an unrecognized payout script",
                ))
            }
        };
        let (payout_address, p2mr_program_hex) = match resolve(address.into()).await? {
            Some(identity) => identity,
            // Only a definitive invalid/unsupported address uses alias fallback.
            // RPC failures must never redirect or cache a miner's payout identity.
            None => match &self.config.username_fallback {
                Some(fallback) => resolve(fallback.clone()).await?.ok_or_else(|| {
                    protocol_error("unauthorized-worker", "invalid P2MR payout address")
                })?,
                None => {
                    return Err(protocol_error(
                        "unauthorized-worker",
                        "invalid P2MR payout address",
                    ))
                }
            },
        };
        drop(slot);
        let identity = payout_identity::PayoutIdentity {
            payout_address,
            p2mr_program_hex,
        };
        self.identities.remember(address, identity.clone());
        Ok(worker(identity))
    }

    async fn build_job(
        &self,
        worker: &Worker,
        extranonce1: &str,
        difficulty: f64,
        minimum_difficulty: f64,
    ) -> Result<MiningJob<JobContext>, StratumError> {
        let build = async {
            // Admission starts from the view the work was read with. A later
            // same-tip publication that keeps its parent, revision and fee
            // no longer discards it (#598); anything else still does.
            let initial = self.authority_view().await;
            let prepared = initial
                .prepared
                .as_ref()
                .cloned()
                .context("no current template")?;
            let mut issuance_authority =
                tip_observation::IssuanceAuthority::fresh(&prepared, &initial)?;
            drop(initial);
            self.revalidate_issuance_authority(&mut issuance_authority, None)
                .await?
                .ok_or_else(|| WorkRetired(issuance_authority.refusal_context()))?;
            self.ensure_job_fee_current(prepared.fee)
                .await
                .map_err(JobFeeRefused)?;
            let (base, bundle, bootstrap_share) = self
                .materialize_wire(
                    prepared.clone(),
                    worker.clone(),
                    self.config.extranonce2_size,
                )
                .await?;
            let id = format!(
                "{}-{}",
                self.config.instance_id,
                uuid::Uuid::new_v4().simple()
            );
            let mut wire = base.reassign(id, extranonce1, difficulty, minimum_difficulty)?;
            wire.refresh_generation = prepared.generation;
            wire.payout_revision = prepared.snapshot.payout_revision;
            #[cfg(test)]
            Self::probe(&self.build_job_probe).await;
            self.revalidate_issuance_authority(&mut issuance_authority, None)
                .await?
                .ok_or_else(|| WorkRetired(issuance_authority.refusal_context()))?;
            Ok::<_, anyhow::Error>(MiningJob {
                wire,
                context: Arc::new(JobContext {
                    prepared,
                    worker: worker.clone(),
                    bundle,
                    bootstrap_share,
                    issuance_authority: Some(Arc::new(issuance_authority)),
                }),
            })
        };
        build.await.map_err(|error| {
            tracing::warn!(%error,"job preparation deferred");
            self.metrics
                .record_job_preparation_deferral(job_deferral(&error));
            protocol_error("pool-closed", "current work temporarily unavailable")
        })
    }

    async fn persist_issued_job(
        &self,
        worker: &Worker,
        job: &MiningJob<JobContext>,
        version_mask: u32,
        ttl: Duration,
    ) -> Result<(), StratumError> {
        // #655: its ledger steps (the clock and revision reads, the batch
        // and repair writes) are marked where they run, so a session timeout
        // that passes during one is the database's, and one that passes while
        // a compact repair waits for its lock or admission, or encodes, is not.
        let save = self.save_issued_record(worker, job, version_mask, ttl);
        save.await.map_err(|error| {
            tracing::warn!(error = format!("{error:#}"), "job persistence deferred");
            // #581: an expiry is the database's, whichever of the deadline
            // and the statement it cut short failed first; decided here, by
            // the deadline, never by the race.
            if error
                .downcast_ref::<prepared_storage::IssuedPersistenceExpired>()
                .is_some()
            {
                protocol_error(DATABASE_UNAVAILABLE, "job persistence unavailable")
            } else {
                backend_refusal(&error, "job persistence unavailable")
            }
        })
    }

    async fn resume_job(
        &self,
        worker: &Worker,
        job_id: &str,
    ) -> Result<Option<MiningJob<JobContext>>, StratumError> {
        let resume = async {
            let initial = self.authority_view().await;
            let readiness_epoch = initial.readiness.generation;
            let published_tip = initial.tip.publication_stamp();
            let published_payout = initial.prepared.as_ref().map(|prepared| {
                (
                    prepared.template["previousblockhash"].clone(),
                    prepared.snapshot.payout_revision,
                )
            });
            drop(initial);
            if job_id.len() > 256 || job_id.starts_with("prepared:") {
                return Ok(None);
            }
            // #655: each ledger step is the database's when the session's
            // timeout passes during it; the reconstruction below follows its
            // shared flight's own steps.
            let Some(payload) = on_database(self.work_ledger.job(job_id)).await? else {
                return Ok(None);
            };
            let stored: StoredJob = serde_json::from_value(payload)?;
            ensure!(
                stored.extranonce2_size > 0 && stored.extranonce2_size <= 32,
                "invalid stored extranonce2 size"
            );
            if stored.worker.username != worker.username
                || stored.worker.payout_address != worker.payout_address
                || stored.worker.p2mr_program_hex != worker.p2mr_program_hex
            {
                return Ok(None);
            }
            prepared_storage::compact::prepared_dependency_key(&stored.prepared_key)?;
            let clock_started = tokio::time::Instant::now();
            let deadline = publication_authority::AbsoluteDeadline::from_database(
                on_database(self.work_ledger.now_ms()).await?,
                clock_started,
                stored.expires_at_ms,
            )?;
            if !deadline.live() {
                return Ok(None);
            }
            // This is the same absolute child deadline translated before
            // any coalescer, permit or reconstruction wait. An expired waiter
            // releases only its own shared handle; siblings keep their proof.
            let recovery = async {
                let flight = self
                    .resume_flights
                    .join(self, &stored.prepared_key, stored.extranonce2_size)
                    .await;
                let Some(metadata) = on_database(flight.metadata.clone()).await? else {
                    return Ok(None);
                };
                let (published_parent, published_revision) =
                    published_payout.as_ref().context("no current template")?;
                let identity = tip_observation::PreparedIdentity::from_compact(
                    &stored.prepared_key,
                    &metadata.record,
                );
                let Ok(mut issuance_authority) = self
                    .begin_issuance_authority(identity, readiness_epoch, Some(stored.expires_at_ms))
                    .await?
                else {
                    return Ok(None);
                };
                // Preserve ordinary resume's publication compatibility. A
                // current database revision alone does not prove this frontend
                // has published that payout. Exact identity remains the
                // separate, stricter requirement for a replacement lease.
                if published_parent.as_str() != Some(metadata.record.parent_hash.as_str())
                    || *published_revision != metadata.record.payout_revision
                {
                    return Ok(None);
                }
                // Coalescer/metadata waits precede the identity-specific
                // proof. They cannot borrow a publication that superseded the
                // operation's original admission while those waits ran.
                if self.observed_tip.read().await.publication_stamp() != published_tip {
                    return Ok(None);
                }
                if !deadline.live() {
                    return Ok(None);
                }
                self.ensure_job_fee_current(metadata.record.fee).await?;
                let prepared = waiting::follow(
                    flight.waiting(),
                    flight.reconstruction(
                        self,
                        stored.prepared_key.clone(),
                        metadata,
                        stored.extranonce2_size,
                    ),
                )
                .await?;
                if !deadline.live()
                    || self
                        .revalidate_issuance_authority(
                            &mut issuance_authority,
                            Some(stored.expires_at_ms),
                        )
                        .await?
                        .is_none()
                {
                    return Ok(None);
                }
                let target =
                    num_bigint::BigUint::parse_bytes(stored.share_target_hex.as_bytes(), 16)
                        .context("invalid stored share target")?;
                ensure!(
                    target.bits() > 0 && target.bits() <= 256,
                    "stored target out of range"
                );
                ensure!(
                    stored.share_difficulty.is_finite() && stored.share_difficulty > 0.0,
                    "invalid stored difficulty"
                );
                ensure!(
                    stored.extranonce1.len() == 8 && hex::decode(&stored.extranonce1)?.len() == 4,
                    "invalid stored extranonce1"
                );
                let (base, bundle, bootstrap_share) = self
                    .materialize_wire(
                        prepared.clone(),
                        stored.worker.clone(),
                        stored.extranonce2_size,
                    )
                    .await?;
                let mut wire = base.reassign(
                    job_id.into(),
                    &stored.extranonce1,
                    stored.share_difficulty,
                    0.0,
                )?;
                wire.clean_jobs = false;
                wire.share_target = target;
                wire.share_difficulty = stored.share_difficulty;
                wire.version_mask = stored.version_mask;
                wire.refresh_generation = prepared.generation;
                wire.payout_revision = prepared.snapshot.payout_revision;
                if !deadline.live()
                    || self
                        .revalidate_issuance_authority(
                            &mut issuance_authority,
                            Some(stored.expires_at_ms),
                        )
                        .await?
                        .is_none()
                {
                    return Ok(None);
                }
                if !deadline.live() {
                    return Ok(None);
                }
                wire.resume_expires_at = Some(
                    issuance_authority
                        .deadline()
                        .map_or(deadline.instant(), |original| {
                            original.min(deadline.instant())
                        }),
                );
                Ok(Some(MiningJob {
                    wire,
                    context: Arc::new(JobContext {
                        prepared,
                        worker: stored.worker,
                        bundle,
                        bootstrap_share,
                        issuance_authority: Some(Arc::new(issuance_authority)),
                    }),
                }))
            };
            match tokio::time::timeout_at(deadline.instant().into(), recovery).await {
                Ok(result) => result,
                Err(_) => Ok(None), // the original issued lease expired
            }
        };
        resume.await.map_err(|error| {
            tracing::warn!(%error,"job resume unavailable");
            backend_refusal(&error, "job resume unavailable")
        })
    }

    async fn submit(
        &self,
        worker: &Worker,
        job: &MiningJob<JobContext>,
        submission: codec::Submission,
        stale_grace: StaleGrace,
    ) -> Result<(), StratumError> {
        self.submit_share(worker, job, submission, stale_grace)
            .await
    }
}

#[cfg(test)]
mod submission_hold_view_tests {
    use super::SubmissionHoldView;
    use crate::ledger::SubmissionHold;

    /// #664: the hold is unknown until a read succeeds. After that a failed
    /// read keeps the last one, so a database outage does not turn every
    /// frontend's gauge to -1 and page it as held, and a change is taken at
    /// the next successful read.
    #[test]
    fn a_failed_read_keeps_the_hold_last_read() {
        let view = SubmissionHoldView::default();
        let hold = SubmissionHold {
            reason: "rehearsal".into(),
            set_at: "2026-10-05T20:00:00+00:00".into(),
            set_by: "operator".into(),
        };
        assert_eq!(view.observe(None), None, "unknown before any read");
        assert_eq!(view.observe(Some(None)), Some(None));
        assert_eq!(view.observe(None), Some(None), "a failed read cleared it");
        assert_eq!(
            view.observe(Some(Some(hold.clone()))),
            Some(Some(hold.clone()))
        );
        assert_eq!(
            view.observe(None),
            Some(Some(hold)),
            "a failed read released it"
        );
        assert_eq!(view.observe(Some(None)), Some(None));
    }
}

#[cfg(test)]
mod fee_estimate_tests {
    use super::*;

    fn assert_number_and_string(decimal: &str, expected: u64) {
        let number: Value = serde_json::from_str(decimal).unwrap();
        assert_eq!(fee_estimate_bits(&number).unwrap(), expected, "{decimal}");
        assert_eq!(
            fee_estimate_bits(&Value::String(decimal.into())).unwrap(),
            expected,
            "string {decimal}"
        );
    }

    #[test]
    fn exact_fee_estimate_does_not_round_an_integer_bit_up() {
        assert_number_and_string("0.00001", 1000);
        assert_number_and_string("0.00000001", 1);
        assert_number_and_string("0.000010000000000000000001", 1001);
        assert_number_and_string("0.0000100000000000000000000001", 1001);
        assert_number_and_string("184467440737.09551615", u64::MAX);
        assert_number_and_string("184467440737.095516150", u64::MAX);
    }

    #[test]
    fn exact_fee_estimate_handles_scientific_and_sub_bit_values() {
        assert_number_and_string("1e-5", 1000);
        assert_number_and_string("1E-5", 1000);
        assert_number_and_string("1e+0", 100_000_000);
        assert_number_and_string("1.000000001e-5", 1001);
        assert_number_and_string("1e-9", 1);
        assert_number_and_string("9.999999999e-9", 1);
        assert_number_and_string("1e-1000000", 1);
    }

    #[test]
    fn exact_fee_estimate_rejects_overflow_including_fractional_ceiling() {
        for decimal in [
            "184467440737.0955161501",
            "184467440737.09551616",
            "1e1000000",
            "1e9999999999999999999999999999999999999",
        ] {
            let number: Value = serde_json::from_str(decimal).unwrap();
            assert!(fee_estimate_bits(&number).is_err(), "{decimal}");
            assert!(
                fee_estimate_bits(&Value::String(decimal.into())).is_err(),
                "string {decimal}"
            );
        }
    }

    #[test]
    fn exact_fee_estimate_rejects_zero_negative_and_malformed_values() {
        for value in [
            Value::Null,
            json!(true),
            json!([]),
            json!({}),
            json!(0),
            json!(-1),
        ] {
            assert!(fee_estimate_bits(&value).is_err(), "{value}");
        }
        for decimal in [
            "",
            "0",
            "0.000000000",
            "0e1000000",
            "-0",
            "-0.00001",
            "NaN",
            "Infinity",
            "+1",
            ".1",
            "1.",
            "01",
            "1e",
            "1e+",
            "1e2e3",
            r#"{"$serde_json::private::Number":"0.00001"}"#,
        ] {
            assert!(
                fee_estimate_bits(&Value::String(decimal.into())).is_err(),
                "{decimal}"
            );
        }
        assert!(fee_estimate_bits(&Value::String("1".repeat(4097))).is_err());
    }
}

#[cfg(test)]
mod fee_policy_tests;

#[cfg(test)]
mod candidate_lease_tests;

#[cfg(test)]
pub(crate) mod miner_tests;

#[cfg(test)]
mod compact_decode_tests;

#[cfg(test)]
mod d2_below_target_tests;

#[cfg(test)]
mod commit_reconcile_tests;

#[cfg(test)]
mod clocked_revision_tests;

#[cfg(test)]
mod d2_bootstrap_tests;

#[cfg(test)]
mod first_job_lane_tests;

#[cfg(test)]
mod d2_test_support;
#[cfg(test)]
mod test_serial;

#[cfg(test)]
mod same_tip_republish_tests;

#[cfg(test)]
mod window_ref_tests;

#[cfg(test)]
mod window_switch_tests;

#[cfg(test)]
mod window_incident_tests;

#[cfg(test)]
mod storm_evidence_tests;

#[cfg(test)]
mod offer_not_executed_tests;

/// What invalidated the published work, from the same inputs the reuse test
/// in `refresh_once_inner` reads, ranked by [`classify_refresh`]'s precedence
/// (tip, revision, balances, reanchor, shares, fee, then template) when
/// several changed on one poll; the reuse test checks them in another order.
/// The revision, balances digest and share sequence are the ledger probe's
/// on a same-template poll and the admitted window's on a new template.
/// `peer_rows` says whether a dual-writer window's peer rows may have moved
/// without the share sequence: the probe's peer mark against the cached
/// window's, or the admitted window's cut against the published one's. A
/// missing cached window with published work is labelled `reanchor`. A
/// label for the refresh metric and log, never a decision input.
#[allow(clippy::too_many_arguments)]
fn refresh_trigger(
    current: Option<&Prepared>,
    parent: &str,
    timeline: crate::ledger::WriterTimeline,
    payout_revision: i64,
    prior_balances_digest: [u8; 32],
    share_seq: u64,
    peer_rows: bool,
    window_within_reanchor: bool,
    fee: &Option<FanoutFeeRatePolicy>,
) -> RefreshTrigger {
    let Some(current) = current else {
        return RefreshTrigger::Initial;
    };
    classify_refresh(RefreshChanges {
        writer_timeline: current.timeline != Some(timeline),
        tip: current.template["previousblockhash"].as_str() != Some(parent),
        revision: current.snapshot.payout_revision != payout_revision,
        balances: current.window.prior_balances_digest != prior_balances_digest,
        window_within_reanchor,
        shares: current.bundle.is_none() && (current.snapshot.share_seq != share_seq || peer_rows),
        fee: current.fee != *fee,
    })
}

/// Which of the published work's inputs a refresh found changed.
#[derive(Clone, Copy, Debug, Default)]
struct RefreshChanges {
    writer_timeline: bool,
    tip: bool,
    revision: bool,
    balances: bool,
    window_within_reanchor: bool,
    shares: bool,
    fee: bool,
}

/// The trigger label's precedence over what changed, with `template` for
/// everything else: a changed fingerprint, an aged template, or a cached
/// window that no longer matches the published reference.
fn classify_refresh(changes: RefreshChanges) -> RefreshTrigger {
    // A promotion invalidates the published window whatever else moved with
    // it, so it is named first (#619).
    if changes.writer_timeline {
        RefreshTrigger::WriterTimeline
    } else if changes.tip {
        RefreshTrigger::Tip
    } else if changes.revision {
        RefreshTrigger::Revision
    } else if changes.balances {
        RefreshTrigger::Balances
    } else if !changes.window_within_reanchor {
        RefreshTrigger::Reanchor
    } else if changes.shares {
        RefreshTrigger::Shares
    } else if changes.fee {
        RefreshTrigger::Fee
    } else {
        RefreshTrigger::Template
    }
}
