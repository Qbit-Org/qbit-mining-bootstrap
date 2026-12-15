//! The block-candidate outbox after migration 007 (#265): a slim document that
//! references the payout window instead of copying it, an insert of prepared
//! bytes under `ORDER_LOCK`, and a claim that authenticates the row before any
//! window is read.
use super::blocks::compact_size;
use super::*;
use qbit_pool_builder::ManifestSigningKey;
use qbit_prism::{
    AuditBundleBody, FanoutFeeRatePolicy, FoundBlock, PayoutPolicy, SettlementModeConfig,
};
use serde_json::json;
use std::sync::Arc;

use super::claim_observer::ClaimVersion;

/// The public keys the building frontend signed with. The seeds stay local;
/// these are stored so a claim can refuse to rebuild under other keys.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignerKeys {
    pub manifest_key_hex: String,
    pub ledger_key_hex: String,
}

impl SignerKeys {
    /// The public keys of a pair of signing seeds.
    pub fn of(manifest_key: &ManifestSigningKey, ledger_key: &ManifestSigningKey) -> Self {
        Self {
            manifest_key_hex: manifest_key.public_key_hex(),
            ledger_key_hex: ledger_key.public_key_hex(),
        }
    }

    fn matches(&self, other: &SignerKeys) -> bool {
        self.manifest_key_hex
            .eq_ignore_ascii_case(&other.manifest_key_hex)
            && self
                .ledger_key_hex
                .eq_ignore_ascii_case(&other.ledger_key_hex)
    }
}

/// The CTV settlement inputs a job was built with, stored verbatim. Its
/// presence is what selects the CTV builder at a rebuild, in place of the
/// building frontend's `ctv_enabled` flag.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateCtv {
    pub direct_floor_sats: u64,
    pub settlement_config: SettlementModeConfig,
    #[serde(default)]
    pub fanout_fee_policy: Option<FanoutFeeRatePolicy>,
}

/// A found block waiting in `qbit_block_candidate_outbox`.
///
/// The serialized form is the row's `candidate` JSONB document, which
/// `candidate_sha256` covers. It holds the window **reference** and every
/// builder input except the window, all O(1), so the row stays small however
/// large the payout window is. The one input that scales with anything is the
/// block, and it scales with consensus, not the window: it is kept out of the
/// document, in the `block_bytes` column, and authenticated by `block_sha256`.
///
/// A rebuild reads no local configuration for any field that reaches the
/// signed bundle: `found_block`, `payout_policy`, `ctv`, `bootstrap_share`,
/// `coinbase_suffix_hex`, `audit_builder_version` and `signer_keys` all come
/// from here; the shares come from `Ledger::read_window` and the witness
/// leaves from the block itself.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Candidate {
    pub block_hash: String,
    /// SHA-256 of `block_bytes`, lowercase hex. Covered by `candidate_sha256`,
    /// so the `bytea` column is authenticated through the document.
    pub block_sha256: String,
    pub job_id: String,
    /// The revision the job was issued at; the claim's fence, never replaced
    /// by the revision a window read observes.
    pub payout_revision: i64,
    pub window: WindowRef,
    /// The synthetic share a candidate found on an empty window was built
    /// over. Present exactly when `window.shares` is `None`; it is never in
    /// the ledger, so it cannot be referenced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap_share: Option<AcceptedShare>,
    pub found_block: FoundBlock,
    pub payout_policy: PayoutPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ctv: Option<CandidateCtv>,
    pub audit_builder_version: u16,
    pub signer_keys: SignerKeys,
    /// Set by B's replacement lease (#273) when the lease covered the work the
    /// block was found on. A leased candidate is submitted before any
    /// terminal disposition and rebuilt only from its as-issued balances.
    #[serde(default)]
    pub leased: bool,
    pub coinbase_suffix_hex: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred_share: Option<AcceptedShare>,
    /// The assembled block. Never part of the document: it goes to the
    /// `block_bytes` column, and a claim fills it from there.
    #[serde(skip)]
    pub block_bytes: Vec<u8>,
    /// The as-issued prior balances an enqueue writes back to
    /// `qbit_prism_balance_snapshots` when they hash to
    /// `window.prior_balances_digest`, which a `leased` candidate's must.
    /// Never part of the document, consumed by the enqueue's preparation
    /// (sorted, digested and encoded once, off the runtime), and empty on a
    /// claimed candidate.
    #[serde(skip)]
    pub as_issued_balances: Vec<CarryForwardBalance>,
}

impl Candidate {
    /// `block_sha256` for `block_bytes`: the value the document must carry.
    pub fn block_digest_hex(block_bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(block_bytes))
    }
}

/// The rebuilt audit, as parts: the body the borrowing builder produced and
/// the window it was built over. Landing verifies and stores these and never
/// assembles an `AuditBundle`, so the window exists once, inside the `Arc`.
#[derive(Clone, Debug)]
pub struct ClaimParts {
    pub body: Arc<AuditBundleBody>,
    pub shares: Arc<Vec<AcceptedShare>>,
}

/// Where an outbox row is in the offer-before-landing lifecycle (migration
/// 011). Every variant is unfinished: the row keeps its document, its block
/// bytes and its window reference, and a claim can hold it. The terminal
/// states, `submitted`, `abandoned` and `orphaned` (migration 015), are
/// never claimed and have no variant here; see [`ORPHANED_STATE`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CandidateState {
    /// Never offered. The only state a claim may offer from, and the only
    /// state that may still be abandoned, on a proven pre-offer supersession.
    #[default]
    Pending,
    /// The durable reservation taken before the one `submitblock` call. A
    /// claim that finds a row here did not take the reservation: the call
    /// may or may not have happened, so it never offers. Only the attempt
    /// that holds the reservation may return it to `pending`, and only when
    /// its call provably never ran on the node (#522, #526, see
    /// [`Ledger::release_unsent_offer`]).
    OfferReserved,
    /// The node's answer is recorded; the audit is still to be landed.
    Offered,
    /// Offered, and automation could not finish it: an ambiguous answer, a
    /// lost call, a node rejection, or a landing failure after acceptance.
    /// Retried with read-only chain observations only: never another
    /// `submitblock`, never abandoned.
    Reconciliation,
}

/// The terminal processing disposition of a proven orphan (#415, migration
/// 015): an offered row whose block the chain has proven not to be on the
/// active chain, a DIFFERENT block being active at its height with at least
/// `Config::candidate_orphan_confirmations` confirmations, observed on one
/// coherent tip after the row's audit landed. It records why processing
/// stopped, not a permanent chain fact: the block's chain state stays in
/// `qbit_pool_blocks`, which a later reorg may still move to `confirmed`.
/// Terminal like `submitted` and `abandoned`: never claimed again, never
/// offered again, and no longer counted by the pending-candidate gauges. Like
/// those two it releases its document, its block bytes and its window
/// reference; it keeps its offer record and its reason, so an operator
/// reading the outbox (#268) sees what was offered and why it was settled.
/// The block itself keeps its landed audit and its `qbit_pool_blocks` row,
/// marked `inactive`: a later reorg that reactivates the block is confirmed
/// and credited by the ordinary reorg reconciler from that evidence, deferred
/// share included, and this row never reopens. Written by
/// [`Ledger::orphan_candidate_at_revision`] only.
pub const ORPHANED_STATE: &str = "orphaned";

/// The `offer_reply` prefix of a row adopted on the node's evidence that its
/// block is already active (the pre-offer probe or operator recovery): its
/// outcome is `unknown` because no offer was recorded, but the node holds
/// the block, so the candidate collector does not count it as
/// unacknowledged (#493). Ceiling: this is the one classification the
/// collector reads from prose rather than from the row's typed columns;
/// [`adoption_evidence`] is the only writer, and a typed adoption outcome
/// would need a migration.
pub const ADOPTED_OFFER_REPLY_PREFIX: &str = "node reports block ";

/// The `offer_reply` of an adopted row: the node's evidence, in the one
/// form the collector recognises.
pub fn adoption_evidence(block_hash: &str, height: u64, tip: &str) -> String {
    format!("{ADOPTED_OFFER_REPLY_PREFIX}{block_hash} active at height {height} with tip {tip}")
}

/// The `last_error` prefix a row carries while its audit landing was refused
/// after the offer. The candidate collector reports the oldest such row
/// together with every reconciliation row whose landing never committed
/// (no pool-block row), so a won block whose ledger landing fails is never
/// silent, even after a transient retry failure or a refused operator
/// recovery overwrites this reason (#493).
pub const LANDING_FAILED_REASON_PREFIX: &str = "landing failed after the offer";

/// The `last_error` prefix of a reconciliation row whose audit landed and
/// whose block the chain observation after the offer did not find active,
/// and nothing else failed. A block-only proof whose block was refused with a
/// side-chain reply and carries this reason lost a tip race, and is answered
/// `stale-job` (#885); any other reason (a landing refusal, a post-offer
/// error) keeps the strict answer.
pub const NOT_ACTIVE_AFTER_OFFER_REASON_PREFIX: &str =
    "block is not on the active chain after the offer";

/// The `last_error` prefix of a reconciliation row whose landing, run again
/// after a lost payout-revision race, found the block no longer active and
/// landed nothing. For a side-chain reply this is the same lost tip race as
/// [`NOT_ACTIVE_AFTER_OFFER_REASON_PREFIX`] (#885).
pub const LEFT_ACTIVE_CHAIN_REASON_PREFIX: &str = "block left the active chain";

/// The `last_error` prefix of a `pending` row whose reservation was returned
/// because its `submitblock` call provably never ran on the node: the
/// connection the request would have been written to was never established
/// (#522), or the node answered it from its warmup, before dispatching it
/// (#526). Such a row was never offered; its offer columns are empty again,
/// and the next claim offers it after the ordinary pending backoff.
pub const OFFER_NOT_SENT_REASON_PREFIX: &str = "offer not sent";

/// The node's definitive replies that describe a side-chain block rather
/// than an invalid one: a tip race lost to a block that arrived first. Every
/// other rejection reply means the pool offered a block the node refused,
/// and the candidate collector keeps it in the paging age (#493).
pub const SIDE_CHAIN_REPLIES: &[&str] = &["inconclusive", "duplicate", "duplicate-inconclusive"];

impl CandidateState {
    /// The SQL list of every unfinished state, for `state IN` predicates.
    /// Every other state is terminal, so `state NOT IN` this list is the
    /// terminal test.
    pub const UNFINISHED_SQL: &'static str =
        "('pending','offer_reserved','offered','reconciliation')";

    /// The SQL list of the three offer states, for `state IN` predicates:
    /// the unfinished states a block may already have reached the node from,
    /// which only reconciliation or a terminal chain verdict may settle.
    pub const OFFERED_SQL: &'static str = "('offer_reserved','offered','reconciliation')";

    /// Why a settlement that must hold a live claim on an offered row wrote
    /// nothing.
    pub(super) const OFFERED_CLAIM_LOST: &'static str =
        "candidate claim was lost or expired, or the row was never offered";

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::OfferReserved => "offer_reserved",
            Self::Offered => "offered",
            Self::Reconciliation => "reconciliation",
        }
    }

    pub(super) fn parse(state: &str) -> Result<Self> {
        Ok(match state {
            "pending" => Self::Pending,
            "offer_reserved" => Self::OfferReserved,
            "offered" => Self::Offered,
            "reconciliation" => Self::Reconciliation,
            other => {
                bail!("claimed candidate row is in state {other:?}, which no claim lane selects")
            }
        })
    }
}

/// How the one `submitblock` call ended, as the outbox records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OfferOutcome {
    /// The node answered `null`: it accepted the block, on some chain.
    Accepted,
    /// The node answered a reason string, kept as the offer reply.
    Rejected,
    /// The call's result is not known: a transport failure or timeout after
    /// the request may have been sent, or an outcome lost with the frontend
    /// that took the reservation.
    Unknown,
}

impl OfferOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
            Self::Unknown => "unknown",
        }
    }

    fn parse(outcome: &str) -> Result<Self> {
        Ok(match outcome {
            "accepted" => Self::Accepted,
            "rejected" => Self::Rejected,
            "unknown" => Self::Unknown,
            other => bail!("claimed candidate row records offer outcome {other:?}"),
        })
    }
}

/// What the outbox remembers about a row's one offer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OfferRecord {
    /// The instance that took the reservation.
    pub reserved_by: Option<String>,
    /// The actual `submitblock` call time on the offering frontend's wall
    /// clock, UNIX milliseconds. `None` when the outcome commit was lost:
    /// the reservation time is never substituted for it.
    pub offered_at_ms: Option<i64>,
    pub outcome: Option<OfferOutcome>,
    /// The node's rejection reason, when it gave one.
    pub reply: Option<String>,
}

/// The lifecycle columns of a claimed row, beside the candidate itself.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClaimLifecycle {
    pub state: CandidateState,
    /// The enqueuing frontend's wall clock (UNIX ms) when the locally
    /// validated proof reached the coordinator; `None` for rows written
    /// before 011. Provenance for the proof-to-first-offer histogram, whose
    /// other boundary is the offering frontend's own wall clock.
    pub proof_observed_at_ms: Option<i64>,
    pub offer: OfferRecord,
}

#[derive(Clone, Debug)]
pub struct CandidateClaim {
    pub candidate: Candidate,
    pub claim_token: String,
    /// `None` until the claim's rebuild fills it. Landing reads the parts
    /// here; a claim without them cannot land.
    pub parts: Option<ClaimParts>,
    /// The row's lifecycle state and offer record as the claim found them.
    pub lifecycle: ClaimLifecycle,
}

impl CandidateClaim {
    pub fn with_parts(mut self, parts: ClaimParts) -> Self {
        self.parts = Some(parts);
        self
    }

    /// The claim with the parts of an already-built bundle: the bundle is
    /// split, never copied, and nothing assembles one again. For callers
    /// that hold the bundle the candidate was found on, such as tests that
    /// land through `Ledger::land_candidate` without the coordinator.
    pub fn with_bundle(self, bundle: AuditBundle) -> Self {
        let (body, shares) = bundle.into_parts();
        self.with_parts(ClaimParts {
            body: Arc::new(body),
            shares: Arc::new(shares),
        })
    }
}

/// Rebuild a candidate's audit parts from its stored inputs and the window
/// [`Ledger::read_window`] returned.
///
/// **Synchronous, whole-window work**: the builder walks every share, so a
/// caller runs this inside its own `spawn_blocking`, under the `build_slots`
/// permit it holds. It never calls the coordinator's `build_bundle`, which
/// takes a permit of its own and reads configuration for signed fields, and
/// it reads no configuration itself: the shares are `window`'s (or the stored
/// bootstrap share for an empty window), the witness leaves come from the
/// block, and every other input is the candidate's.
///
/// `manifest_key` and `ledger_key` are the caller's local seeds, the signer;
/// they must be the pair the candidate stores, or the rebuilt bytes could not
/// match the coinbase the block commits to.
pub fn build_claim_parts(
    candidate: &Candidate,
    shares: Vec<AcceptedShare>,
    prior_balances: Vec<CarryForwardBalance>,
    manifest_key: &ManifestSigningKey,
    ledger_key: &ManifestSigningKey,
) -> Result<ClaimParts> {
    let local = SignerKeys::of(manifest_key, ledger_key);
    ensure!(
        candidate.signer_keys.matches(&local),
        "candidate {} was signed with keys {:?}, not this frontend's {:?}; it must not be rebuilt here",
        candidate.block_hash,
        candidate.signer_keys,
        local
    );
    let shares = match (&candidate.window.shares, &candidate.bootstrap_share) {
        (None, Some(bootstrap)) => {
            ensure!(
                shares.is_empty(),
                "an empty-window candidate was given {} ledger shares",
                shares.len()
            );
            vec![bootstrap.clone()]
        }
        (Some(range), None) => {
            ensure!(
                u64::try_from(shares.len())? == range.share_count,
                "candidate window holds {} shares, its reference names {}",
                shares.len(),
                range.share_count
            );
            shares
        }
        _ => bail!("candidate bootstrap share disagrees with its window reference"),
    };
    let witnesses = crate::codec::witness_merkle_leaves_from_block(&candidate.block_bytes)?;
    // The cut the coinbase committed: the reference's for a dual-writer
    // window, none for a single writer's or the bootstrap window's, whose one
    // share is synthetic (`coordinator/bundle_build.rs` builds the same).
    let window_cut = candidate.window.shares.and(candidate.window.cut);
    let body = if let Some(ctv) = &candidate.ctv {
        qbit_prism::build_audit_bundle_body_with_ctv_settlement_options_parallel(
            &shares,
            candidate.found_block.clone(),
            window_cut,
            prior_balances,
            candidate.payout_policy.clone(),
            ctv.direct_floor_sats,
            ctv.settlement_config,
            ctv.fanout_fee_policy,
            Some(candidate.coinbase_suffix_hex.clone()),
            witnesses,
            manifest_key,
            ledger_key,
            qbit_prism::Parallelism::serial(),
        )?
    } else {
        qbit_prism::build_audit_bundle_body_with_coinbase_options_parallel(
            &shares,
            candidate.found_block.clone(),
            window_cut,
            prior_balances,
            candidate.payout_policy.clone(),
            Some(candidate.coinbase_suffix_hex.clone()),
            witnesses,
            manifest_key,
            ledger_key,
            qbit_prism::Parallelism::serial(),
        )?
    };
    Ok(ClaimParts {
        body: Arc::new(body),
        shares: Arc::new(shares),
    })
}

/// A candidate serialized, digested and checked **before** any transaction
/// opens, so the append and enqueue transactions insert prepared bytes only.
/// Owns the candidate: the preparation is whole-set work that runs off the
/// runtime, and what it produced is all the transaction writes.
pub(super) struct PreparedCandidate {
    candidate: Candidate,
    document: Value,
    sha256: String,
    deferred: Option<(Value, String)>,
    /// The canonical stored encoding of the candidate's as-issued balances,
    /// when that set is the one its window reference names: written back to
    /// `qbit_prism_balance_snapshots` under the reference's digest at
    /// enqueue. `None` when the set does not hash to the reference (a caller
    /// that built the candidate by hand), which a leased candidate is
    /// refused for. The set itself was consumed by the preparation: the
    /// transaction sees these bytes and nothing that scales with recipients.
    snapshot: Option<Vec<u8>>,
    /// The proof-observation wall clock the row records, see
    /// [`ClaimLifecycle::proof_observed_at_ms`].
    proof_observed_at_ms: Option<i64>,
    /// The same candidate as a #478 capture, prepared beside the credited
    /// form for a fenced share append (#657). The append writes it instead
    /// when the payout revision moved after the share's submit check.
    capture: Option<PreparedCapture>,
}

/// What a capture's outbox row writes differently from the credited form:
/// the document and digest with the solver share set as `deferred_share`, and
/// that share's deferred row. They are exactly what an enqueue of the
/// candidate with `deferred_share` set writes, which is what a capture at
/// the submit check (`capture_stale`) enqueues. The block, the window
/// reference and the as-issued snapshot are shared with the credited form.
struct PreparedCapture {
    document: Value,
    sha256: String,
    deferred: (Value, String),
}

/// The outbox row one enqueue of a prepared candidate writes: its credited
/// or block-only form, or its capture form (#657).
struct CandidateRow<'a> {
    document: &'a Value,
    sha256: &'a str,
    deferred: Option<&'a (Value, String)>,
    share_id: Option<&'a str>,
}

impl PreparedCandidate {
    pub(super) fn block_hash(&self) -> &str {
        &self.candidate.block_hash
    }

    /// Whether this candidate was prepared with a capture form.
    pub(super) fn has_capture(&self) -> bool {
        self.capture.is_some()
    }
}

/// The stored payload and digest of a deferred solver share: the digest
/// `credit_deferred_share` checks at confirmation.
fn deferred_share_row(share: &AcceptedShare) -> Result<(Value, String)> {
    Ok((
        serde_json::to_value(share)?,
        hex::encode(Sha256::digest(serde_json::to_vec(share)?)),
    ))
}

/// Serialize, digest and validate a candidate on the blocking pool,
/// recording when its proof was observed. The document is O(1); the block
/// digest scales with the block, which consensus bounds; and the as-issued
/// balance set scales with the window's recipients and is sorted, digested
/// and encoded exactly once, by [`prepare_candidate_blocking`]. None of it
/// runs on a runtime thread, and the caller holds no transaction or lock
/// while it waits: it opens its transaction only with the prepared bytes in
/// hand. A caller cancelled while waiting leaves nothing behind: no
/// transaction has opened, and the task drops the candidate on its own
/// thread.
pub(super) async fn prepare_candidate_observed(
    candidate: Candidate,
    proof_observed_at_ms: Option<i64>,
) -> Result<PreparedCandidate> {
    tokio::task::spawn_blocking(move || {
        prepare_candidate_blocking(candidate, proof_observed_at_ms, None)
    })
    .await
    .context("candidate preparation task failed")?
}

/// [`prepare_candidate_observed`] for the candidate of a fenced share
/// append, with its capture form for `share` (#657, see
/// [`PreparedCandidate::capture`]): one more O(1) document, so the append's
/// transaction still only inserts prepared bytes, whichever form it writes.
pub(super) async fn prepare_fenced_candidate(
    candidate: Candidate,
    proof_observed_at_ms: Option<i64>,
    share: AcceptedShare,
) -> Result<PreparedCandidate> {
    tokio::task::spawn_blocking(move || {
        prepare_candidate_blocking(candidate, proof_observed_at_ms, Some(share))
    })
    .await
    .context("candidate preparation task failed")?
}

/// [`prepare_candidate_observed`]'s work: synchronous, whole-set, and never
/// on a runtime thread. With `capture_share`, also the capture form.
fn prepare_candidate_blocking(
    mut candidate: Candidate,
    proof_observed_at_ms: Option<i64>,
    capture_share: Option<AcceptedShare>,
) -> Result<PreparedCandidate> {
    let block = &candidate.block_bytes;
    ensure!(block.len() > 80, "candidate block is truncated");
    let mut hash = Sha256::digest(Sha256::digest(&block[..80])).to_vec();
    hash.reverse();
    ensure!(
        hex::encode(hash) == candidate.block_hash,
        "candidate header hash mismatch"
    );
    ensure!(
        Candidate::block_digest_hex(block) == candidate.block_sha256,
        "candidate block digest mismatch"
    );
    ensure!(
        !candidate.coinbase_suffix_hex.is_empty()
            && hex::decode(&candidate.coinbase_suffix_hex).is_ok(),
        "candidate coinbase suffix must be non-empty hex"
    );
    check_reference_invariants(&candidate)?;
    // The as-issued set is what the block's coinbase commits to, and after
    // 011 every landing rebuilds from it, so every enqueue whose candidate
    // carries the set the reference names writes it back. The set is taken
    // from the candidate here, sorted into its stored order, digested once
    // and, when the digest is the reference's, encoded once: the digest
    // decides whether this is the referenced set (the vector's order is
    // immaterial), and the encoding is what the transaction inserts. A
    // leased candidate must carry it; any other candidate that does not (a
    // caller that built the candidate by hand) is enqueued without a
    // snapshot and can only land while the current balances still hash to
    // its reference. The vector is dropped here, on this thread, whatever
    // its size.
    let balances = std::mem::take(&mut candidate.as_issued_balances);
    let snapshot = super::window::canonical_as_issued_snapshot(
        balances,
        candidate.window.prior_balances_digest,
    )?;
    ensure!(
        snapshot.is_some() || !candidate.leased,
        "leased candidate's as-issued balances do not hash to its window reference"
    );
    let document = serde_json::to_value(&candidate)?;
    let sha256 = hex::encode(Sha256::digest(serde_json::to_vec(&candidate)?));
    let deferred = candidate
        .deferred_share
        .as_ref()
        .map(deferred_share_row)
        .transpose()?;
    // The capture form differs only by `deferred_share`, which the document
    // serializes; the block and the balance set are skipped fields. So it is
    // the same candidate serialized once more with the share set, then unset.
    let capture = match capture_share {
        Some(share) => {
            ensure!(
                candidate.deferred_share.is_none(),
                "a fenced append's candidate already carries a deferred share"
            );
            let deferred = deferred_share_row(&share)?;
            candidate.deferred_share = Some(share);
            let encoded = serde_json::to_value(&candidate)
                .and_then(|document| Ok((document, serde_json::to_vec(&candidate)?)));
            candidate.deferred_share = None;
            let (document, bytes) = encoded?;
            Some(PreparedCapture {
                document,
                sha256: hex::encode(Sha256::digest(bytes)),
                deferred,
            })
        }
        None => None,
    };
    Ok(PreparedCandidate {
        candidate,
        document,
        sha256,
        deferred,
        snapshot,
        proof_observed_at_ms,
        capture,
    })
}

/// The two invariants that tie the stored inputs to the reference, checked at
/// enqueue and again at claim decode.
fn check_reference_invariants(candidate: &Candidate) -> Result<()> {
    ensure!(
        candidate.bootstrap_share.is_some() == candidate.window.shares.is_none(),
        "candidate bootstrap share disagrees with its window reference"
    );
    if let Some(share) = &candidate.bootstrap_share {
        ensure!(
            share.share_id == "bootstrap-share" && share.job_id == "bootstrap-job",
            "candidate bootstrap share is not the synthetic bootstrap share"
        );
    }
    ensure!(
        candidate.found_block.anchor_job_issued_at_ms == candidate.window.anchor_ms,
        "candidate found block anchor disagrees with its window reference"
    );
    Ok(())
}

impl Ledger {
    pub async fn enqueue_candidate(&self, candidate: Candidate) -> Result<()> {
        self.enqueue_candidate_once(candidate).await.map(|_| ())
    }

    /// Enqueue a block-only candidate. The row is serialized and digested
    /// before the transaction opens, off the runtime; under `ORDER_LOCK` the
    /// transaction only runs the writer fence, re-establishes what the
    /// candidate references and inserts the prepared bytes.
    pub async fn enqueue_candidate_once(&self, candidate: Candidate) -> Result<bool> {
        self.enqueue_candidate_observed(candidate, None).await
    }

    /// [`Ledger::enqueue_candidate_once`], recording the wall-clock time the
    /// locally validated proof was observed (see
    /// [`ClaimLifecycle::proof_observed_at_ms`]).
    pub async fn enqueue_candidate_observed(
        &self,
        candidate: Candidate,
        proof_observed_at_ms: Option<i64>,
    ) -> Result<bool> {
        self.enqueue_candidate_gated_observed(candidate, proof_observed_at_ms, &|| true)
            .await
    }

    /// [`Ledger::enqueue_candidate_observed`] with a last-moment veto over
    /// the COMMIT that writes the row, as the share append's
    /// (`append_at_revision_gated`): `pre_commit` is called at most once,
    /// after every statement has succeeded, while `ORDER_LOCK` is held, and
    /// immediately before that COMMIT. If it returns `false`, COMMIT is never
    /// sent: the transaction is rolled back and the call fails with
    /// [`CommitGateClosed`]. So a caller whose gate never let COMMIT be sent
    /// knows that a failed enqueue wrote nothing (#932).
    ///
    /// A node whose own log was lost (D-8, D-9) writes no row: that is
    /// checked again right before the gate, so an enqueue already past its
    /// lock when the frontend stops rolls back with [`OwnLogLost`] (#884).
    pub async fn enqueue_candidate_gated_observed(
        &self,
        candidate: Candidate,
        proof_observed_at_ms: Option<i64>,
        pre_commit: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<bool> {
        let prepared = prepare_candidate_observed(candidate, proof_observed_at_ms).await?;
        let mut tx = self.begin().await?;
        let _order = self
            .lock_order(&mut tx, crate::metrics::OrderLockHolder::CandidateInsert)
            .await?;
        writable(&mut tx).await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM qbit_block_candidate_outbox WHERE block_hash=$1)",
        )
        .bind(prepared.block_hash())
        .fetch_one(&mut *tx)
        .await?;
        if exists {
            // #932: nothing to commit, so no COMMIT is sent without the gate:
            // a gate left open by an enqueue that failed always means no
            // COMMIT was sent. A failed ROLLBACK leaves nothing behind
            // either; the connection is dropped and the row stays recorded.
            if let Err(error) = tx.rollback().await {
                tracing::debug!(%error, "rollback after an already enqueued candidate failed");
            }
            return Ok(false);
        }
        let inserted = self
            .persist_prepared_candidate(&mut tx, &prepared, None)
            .await?;
        // #884 before #932's gate: a refusal rolls back before COMMIT, and
        // releases ORDER_LOCK before it is observed.
        let refusal: Option<anyhow::Error> = if self.own_log_lost() {
            Some(OwnLogLost.into())
        } else if !pre_commit() {
            Some(CommitGateClosed.into())
        } else {
            None
        };
        if let Some(refusal) = refusal {
            if let Err(error) = tx.rollback().await {
                tracing::debug!(%error, "rollback after a refused candidate enqueue failed");
            }
            return Err(refusal);
        }
        tx.commit().await?;
        Ok(inserted)
    }

    /// Insert a prepared candidate inside the caller's `ORDER_LOCK`
    /// transaction. In order: the writer fence, the as-issued balance
    /// snapshot, the window holding probe (which refuses a window this
    /// primary does not hold, #619), then the insert of the prepared
    /// bytes. Nothing here serializes, sorts, digests or encodes anything of
    /// the candidate.
    pub(super) async fn persist_prepared_candidate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        prepared: &PreparedCandidate,
        share_id: Option<&str>,
    ) -> Result<bool> {
        let row = CandidateRow {
            document: &prepared.document,
            sha256: &prepared.sha256,
            deferred: prepared.deferred.as_ref(),
            share_id,
        };
        self.persist_candidate_row(tx, prepared, row).await
    }

    /// [`Ledger::persist_prepared_candidate`] with the candidate's capture
    /// form (#657): no crediting share, the solver share deferred. The same
    /// fence, snapshot and window probe guard it, and it writes the rows a
    /// capture at the submit check would. Fails if the candidate was not
    /// prepared with a capture form.
    pub(super) async fn persist_prepared_capture(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        prepared: &PreparedCandidate,
    ) -> Result<bool> {
        let capture = prepared
            .capture
            .as_ref()
            .context("candidate was prepared without a capture form")?;
        let row = CandidateRow {
            document: &capture.document,
            sha256: &capture.sha256,
            deferred: Some(&capture.deferred),
            share_id: None,
        };
        self.persist_candidate_row(tx, prepared, row).await
    }

    async fn persist_candidate_row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        prepared: &PreparedCandidate,
        row: CandidateRow<'_>,
    ) -> Result<bool> {
        let CandidateRow {
            document,
            sha256,
            deferred,
            share_id,
        } = row;
        let candidate = &prepared.candidate;
        // The writer fence. `FOR SHARE` conflicts with `configure`'s `FOR
        // UPDATE`, so a fingerprint reset and this write cannot interleave:
        // either the write commits first and the reset's refusal sees it, or
        // the reset does and this compares against the new value. A frontend
        // that never pinned a fingerprint (a bare `Ledger` in tests and
        // tooling) has nothing to fence against and still takes the lock.
        let stored: Option<String> = sqlx::query_scalar(
            "SELECT config_fingerprint FROM qbit_prism_cluster WHERE singleton FOR SHARE",
        )
        .fetch_one(&mut **tx)
        .await?;
        if let Some(local) = self.config_fingerprint() {
            if stored.as_deref() != Some(local) {
                let stored = stored.as_deref().unwrap_or("NULL (reset)");
                tracing::error!(
                    block = %candidate.block_hash,
                    stored_fingerprint = stored,
                    local_fingerprint = local,
                    "ALERT: cluster configuration fingerprint is not this frontend's; refusing to enqueue the candidate, stop this frontend"
                );
                bail!(
                    "cluster configuration fingerprint {stored} is not this frontend's pinned {local}; refusing to enqueue candidate {}",
                    candidate.block_hash
                );
            }
        }
        if let Some(snapshot) = &prepared.snapshot {
            // The as-issued set is written back, or found already present
            // and byte-identical, so the post-offer landing can read
            // `AsIssued` whatever the current balances have become by then.
            // A prune may have removed the job row and its snapshot between
            // the submission's expiry check and this lock, which is why every
            // enqueue re-establishes it rather than only a leased one. The
            // bytes are the canonical encoding the preparation produced off
            // the runtime, of the set it proved hashes to the reference, so
            // the reference's digest keys them.
            super::window::put_canonical_balance_snapshot(
                tx,
                candidate.window.prior_balances_digest,
                snapshot,
            )
            .await?;
        }
        if let Some(range) = candidate.window.shares {
            // Revalidate, on the primary that would hold the candidate and in
            // the transaction that writes it, that this primary holds the
            // window the coinbase pays (#619). After an asynchronous promotion
            // the window's end can be lost, its numbers reissued to other
            // shares, while every other check of the work still passes. Such
            // a block could never land here: it is refused before any offer,
            // and the share it carries is rolled back with it.
            #[cfg(test)]
            if faults::take(&candidate.block_hash, |fault| {
                *fault == Fault::WindowProbeIoError
            })
            .is_some()
            {
                return Err(WindowError::Database(sqlx::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "injected window holding probe failure",
                )))
                .into());
            }
            match super::window::probe_window_holding(tx, &candidate.window).await? {
                WindowHolding::Held => {}
                WindowHolding::NotHeld => {
                    let refused = WindowNotHeld {
                        block_hash: candidate.block_hash.clone(),
                        first_share_seq: range.first_share_seq,
                        last_share_seq: range.last_share_seq,
                        anchor_ms: candidate.window.anchor_ms,
                    };
                    tracing::warn!(
                        block = %candidate.block_hash,
                        first_share_seq = range.first_share_seq,
                        last_share_seq = range.last_share_seq,
                        anchor_ms = candidate.window.anchor_ms,
                        "block refused stale-job before its offer: this primary does not hold the window its coinbase pays, which a promotion lost or reissued (#619); not enqueued, not offered, its share not credited"
                    );
                    // Counted here, at the one decision, so a refusal that
                    // finishes after the miner's acknowledgement deadline
                    // (answered `ledger-outcome-unknown`) is still counted,
                    // and none is counted twice.
                    if let Some(metrics) = self.metrics.as_deref() {
                        metrics.record_stale_job_rejection(
                            crate::metrics::StaleJobCause::WindowNotHeld,
                        );
                    }
                    return Err(refused.into());
                }
                // Retention removes only a prefix, and the last row is the
                // window's own, so this is retention. Shares cannot be written
                // back, so it is not repaired: the block must still reach the
                // node, and the claim then meets `Incomplete`, which #268
                // recovers.
                WindowHolding::PrefixPruned => {
                    tracing::error!(
                        block = %candidate.block_hash,
                        first_share_seq = range.first_share_seq,
                        "ALERT: the candidate's window prefix row is missing; enqueueing anyway so the block reaches the node, its claim will fail to rebuild"
                    );
                }
            }
        }
        let (first, last, count, snapshot) = match candidate.window.shares {
            Some(range) => (
                Some(i64::try_from(range.first_share_seq)?),
                Some(i64::try_from(range.last_share_seq)?),
                Some(i64::try_from(range.share_count)?),
                Some(hex::encode(range.snapshot_sha256)),
            ),
            None => (None, None, None, None),
        };
        let inserted = sqlx::query("INSERT INTO qbit_block_candidate_outbox(block_hash,share_id,candidate,candidate_sha256,block_bytes,window_anchor_ms,window_prior_balances_sha256,window_first_share_seq,window_last_share_seq,window_share_count,window_snapshot_sha256,proof_observed_at_ms) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT(block_hash) DO NOTHING")
            .bind(&candidate.block_hash).bind(share_id).bind(document).bind(sha256).bind(&candidate.block_bytes)
            .bind(candidate.window.anchor_ms).bind(hex::encode(candidate.window.prior_balances_digest)).bind(first).bind(last).bind(count).bind(snapshot)
            .bind(prepared.proof_observed_at_ms)
            .execute(&mut **tx).await?.rows_affected();
        if inserted == 0 {
            let same: bool = sqlx::query_scalar("SELECT candidate_sha256=$2 AND share_id IS NOT DISTINCT FROM $3 FROM qbit_block_candidate_outbox WHERE block_hash=$1").bind(&candidate.block_hash).bind(sha256).bind(share_id).fetch_one(&mut **tx).await?;
            ensure!(same, "candidate identity conflict");
        }
        if let Some((payload, digest)) = deferred {
            sqlx::query("INSERT INTO qbit_prism_deferred_shares(block_hash,share,share_sha256) VALUES($1,$2,$3) ON CONFLICT DO NOTHING")
                .bind(&candidate.block_hash).bind(payload).bind(digest).execute(&mut **tx).await?;
            let same:bool = sqlx::query_scalar("SELECT share=$2 AND share_sha256=$3 FROM qbit_prism_deferred_shares WHERE block_hash=$1")
                .bind(&candidate.block_hash).bind(payload).bind(digest).fetch_one(&mut **tx).await?;
            ensure!(same, "deferred share identity conflict");
        }
        Ok(inserted == 1)
    }

    pub async fn claim_candidate(&self, lease_seconds: i64) -> Result<Option<CandidateClaim>> {
        ensure!(
            (1..=600).contains(&lease_seconds),
            "invalid candidate lease duration"
        );
        let token = Uuid::new_v4().to_string();
        let mut tx = self.begin().await?;
        // #664: nothing is claimed, by any frontend, while the cluster holds
        // block submission.
        if writable_unless_held(&mut tx, false).await?.is_some() {
            tx.rollback().await?;
            return Ok(None);
        }
        // #581: time every claim on this process's clock, and take over the
        // first one it has watched unrenewed for its whole lease, before
        // any new work. A takeover consumes no scheduling slot.
        let claims = self.survey_claims(&mut tx).await?;
        let mut row = None;
        for claim in self.claim_observer.takeable(&claims) {
            row = take_over_claim(&mut tx, claim, &token, &self.instance_id, lease_seconds).await?;
            if row.is_some() {
                tracing::warn!(
                    block = %claim.key,
                    holder = claim.instance_id.as_deref().unwrap_or("unknown"),
                    lease_seconds = claim.lease().as_secs(),
                    "took over a candidate claim this frontend watched go unrenewed for its whole lease"
                );
                break;
            }
        }
        // Empty polling does not use a scheduling slot. A racing SKIP LOCKED
        // selection can still leave a gap; this weighting is deliberately an
        // approximate service ratio rather than a global serialization point.
        let slot: Option<i64> = if row.is_some() {
            None
        } else {
            sqlx::query_scalar(&Self::due_work_probe_sql())
                .fetch_optional(&mut *tx)
                .await?
        };
        if let Some(slot) = slot {
            if slot % 8 != 0 {
                row = claim_candidate_lane(&mut tx, true, &token, &self.instance_id, lease_seconds)
                    .await?;
            }
            if row.is_none() {
                row =
                    claim_candidate_lane(&mut tx, false, &token, &self.instance_id, lease_seconds)
                        .await?;
            }
        }
        // Decode by storage version. A v1 row carries its JSONB candidate; a
        // #258 v2 row carries NULL and a chunk body this server does not
        // import, and a later version is unknown. Those are parked inside the
        // claim transaction so the due lane never offers them again.
        let mut claimed = None;
        if let Some(row) = row {
            let block_hash: String = row.try_get("block_hash")?;
            let state: String = row.try_get("state")?;
            let storage_version: i32 = row.try_get("storage_version")?;
            let candidate: Option<Value> = row.try_get("candidate")?;
            match (storage_version, candidate) {
                // Kept whole rather than reduced to its document: the decode
                // below also authenticates the block bytes against
                // `block_sha256`, and that digest scales with the block.
                (1, Some(_)) => claimed = Some((row, block_hash, state)),
                (version, candidate) => {
                    let reason = if version == 1 {
                        "unfinished storage_version 1 candidate has no JSONB body".to_owned()
                    } else {
                        format!("candidate storage_version {version} is not supported by this server; only version 1 JSONB candidates are (a #258 chunked body must be drained by the 2.x.x release)")
                    };
                    park_candidate(&mut tx, &block_hash, &token, &state, &reason).await?;
                    tracing::warn!(block=%block_hash, storage_version=version, has_body=candidate.is_some(), "parked a candidate this server cannot decode; operator action required");
                }
            }
        }
        tx.commit().await?;
        let Some((row, block_hash, state)) = claimed else {
            return Ok(None);
        };
        // The document is O(1), but the block digest scales with the block,
        // so the decode stays off the runtime thread that renews leases. The
        // row's database hash, the token and the state the claim selected
        // stay here: a validation failure parks exactly the claim this
        // attempt took, never whatever the decoded document names.
        let decode_token = token.clone();
        #[cfg(test)]
        let decode_fault = faults::take(&block_hash, |fault| {
            matches!(
                fault,
                Fault::PanicInDecode
                    | Fault::TransientDecodeDatabaseError
                    | Fault::UnclassifiedDecodeError
            )
        });
        let decoded = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            faults::before_decode(decode_fault)?;
            decode_claimed_row(&row, decode_token)
        })
        .await?;
        let error = match decoded {
            Ok(claim) => return Ok(Some(claim)),
            Err(error) => error,
        };
        #[cfg(test)]
        faults::after_decode(&self.pool, &block_hash).await?;
        // Only a positively identified malformed row is parked. Any other
        // decode failure, a column extraction or serialization error among
        // them, proves nothing about the stored data: its claim is left to
        // expire and be retried like any failed attempt.
        let Some(&InvalidCandidate(kind)) = error.downcast_ref::<InvalidCandidate>() else {
            return Err(error);
        };
        Err(self
            .park_invalid_candidate(&block_hash, &token, &state, kind, error)
            .await)
    }

    /// Park a claimed row whose persisted input failed validation, in a
    /// writable transaction of its own after the claim committed and the
    /// decode returned. [`park_candidate`] fences it on the claim's database
    /// block hash, token and selected state, so a replacement owner's claim
    /// and a row that has since moved on are never touched.
    ///
    /// Returns the original validation error, its chain intact, with the
    /// parking outcome as context: parked only once exactly one row was
    /// updated and the commit succeeded; not parked when anything before the
    /// commit failed; unknown when the commit itself returned an error, whose
    /// reply may have been lost after the row was durably parked.
    async fn park_invalid_candidate(
        &self,
        block_hash: &str,
        token: &str,
        state: &str,
        kind: ValidationKind,
        error: anyhow::Error,
    ) -> anyhow::Error {
        let reason = parking_reason(block_hash, kind, &error);
        let staged = async {
            let mut tx = self.begin().await?;
            writable(&mut tx).await?;
            park_candidate(&mut tx, block_hash, token, state, &reason).await?;
            #[cfg(test)]
            ensure!(
                faults::take(block_hash, |fault| *fault == Fault::FailBeforeParkCommit).is_none(),
                "injected failure before the parking commit"
            );
            Ok::<_, anyhow::Error>(tx)
        }
        .await;
        let committed = match staged {
            Ok(tx) => {
                let committed = tx.commit().await;
                #[cfg(test)]
                let committed = committed.and_then(|()| faults::commit_reply(block_hash));
                committed.map_err(ParkOutcome::Unknown)
            }
            Err(refused) => Err(ParkOutcome::NotParked(refused)),
        };
        let chain = format!("{error:#}");
        match committed {
            Ok(()) => {
                tracing::warn!(block=%block_hash, validation=kind.as_str(), error=%chain, "parked a candidate that failed validation; operator action required");
                error.context(format!(
                    "candidate {block_hash} failed validation and was parked; operator action required"
                ))
            }
            Err(ParkOutcome::NotParked(failure)) => {
                tracing::error!(block=%block_hash, validation=kind.as_str(), error=%chain, parking_error=%format!("{failure:#}"), "a candidate failed validation and was not parked");
                error.context(format!(
                    "candidate {block_hash} failed validation and was not parked: {failure:#}"
                ))
            }
            Err(ParkOutcome::Unknown(failure)) => {
                tracing::error!(block=%block_hash, validation=kind.as_str(), error=%chain, commit_error=%failure, "a candidate failed validation and whether it was parked is unknown; inspect the row");
                error.context(format!(
                    "candidate {block_hash} failed validation and whether it was parked is unknown: the parking commit failed: {failure}"
                ))
            }
        }
    }

    /// The landed audit row for a block, if an earlier claim already landed
    /// it. Read-only and O(1): it never reads the window or the body, so it
    /// can run on the submit loop. The caller authenticates it against the
    /// candidate's block with [`authenticate_landed_audit`].
    pub async fn landed_audit(&self, block_hash: &str) -> Result<Option<LandedAudit>> {
        let row = sqlx::query("SELECT coinbase_tx_hex,audit_commitment_leaves_hex,share_snapshot_sha256,found_block_bits FROM qbit_pool_audit_bundles WHERE block_hash=$1")
            .bind(block_hash).fetch_optional(&mut *self.acquire().await?).await?;
        row.map(|row| {
            let leaves: Option<Value> = row.try_get("audit_commitment_leaves_hex")?;
            Ok(LandedAudit {
                coinbase_tx_hex: row.try_get("coinbase_tx_hex")?,
                audit_commitment_leaves_hex: leaves
                    .map(serde_json::from_value)
                    .transpose()?
                    .unwrap_or_default(),
                share_snapshot_sha256: row.try_get("share_snapshot_sha256")?,
                found_block_bits: row.try_get("found_block_bits")?,
            })
        })
        .transpose()
    }

    /// Record the header's compact bits on a landed audit row that predates
    /// the column, exactly as an idempotent landing does.
    pub async fn record_landed_audit_bits(&self, block_hash: &str, bits: &str) -> Result<()> {
        sqlx::query("UPDATE qbit_pool_audit_bundles SET found_block_bits=$2 WHERE block_hash=$1 AND found_block_bits IS NULL")
            .bind(block_hash).bind(bits).execute(&mut *self.acquire().await?).await?;
        Ok(())
    }

    /// Keep a live processing attempt owned while it waits for build capacity
    /// or performs expensive verification. Fenced on the token alone (#581):
    /// a token past its database-clock expiry renews, because the lease is
    /// the caller's own monotonic deadline; a token another frontend took
    /// over never does.
    pub async fn renew_candidate_claim(
        &self,
        claim: &CandidateClaim,
        lease_seconds: i64,
    ) -> Result<()> {
        ensure!(
            (1..=600).contains(&lease_seconds),
            "invalid candidate lease duration"
        );
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        // Take the row lock first, so the token is compared once any
        // takeover that was waiting has committed. NO KEY UPDATE is
        // compatible with the processing transaction's KEY SHARE lock, so
        // audit persistence cannot block its own heartbeat.
        sqlx::query("SELECT block_hash FROM qbit_block_candidate_outbox WHERE block_hash=$1 FOR NO KEY UPDATE")
            .bind(&claim.candidate.block_hash).fetch_optional(&mut *tx).await?;
        // #581: fenced on the token alone. Whether the lease is still live is
        // the caller's own monotonic deadline (`with_tracked_heartbeat`),
        // never the database clock; a takeover replaces the token. The
        // renewal count makes this a new version, which every observer times
        // afresh.
        let updated = sqlx::query(&format!("UPDATE qbit_block_candidate_outbox SET claim_expires_at=clock_timestamp()+$3*interval '1 second',claim_lease_seconds=$3::integer,claim_renewals=claim_renewals+1,updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state IN {}", CandidateState::UNFINISHED_SQL))
            .bind(&claim.candidate.block_hash).bind(&claim.claim_token).bind(lease_seconds).execute(&mut *tx).await?.rows_affected();
        ensure!(updated == 1, "candidate claim was lost or expired");
        tx.commit().await?;
        Ok(())
    }

    /// Release the claim and reschedule the row in whatever unfinished state
    /// it is in. A pending or offered row backs off `min(60, attempt_count)`
    /// seconds; a reconciliation row, which is retried without another
    /// `submitblock` until its block is proven active or an operator
    /// resolves it, backs off `min(3600, 10 * attempt_count)`.
    pub async fn retry_candidate(&self, claim: &CandidateClaim, error: &str) -> Result<()> {
        ensure!(
            self.release_candidate_claim(claim, error).await?,
            "candidate claim was lost or expired"
        );
        Ok(())
    }

    /// [`Ledger::retry_candidate`]'s release, reporting instead of failing
    /// when this claim no longer holds the row: `false` means the token was
    /// replaced, the lease expired, or the row finished, and nothing changed.
    /// An error means the database did not answer; the claim may still hold
    /// the row (or, after a lost COMMIT reply, may already be released).
    pub async fn release_candidate_claim(
        &self,
        claim: &CandidateClaim,
        error: &str,
    ) -> Result<bool> {
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        lock_candidate_row(&mut tx, claim).await?;
        let result = sqlx::query(&format!("UPDATE qbit_block_candidate_outbox SET claim_token=NULL,claim_instance_id=NULL,claim_expires_at=NULL,claim_lease_seconds=NULL,claim_renewals=0,last_error=$3,next_attempt_at=clock_timestamp()+(CASE WHEN state='reconciliation' THEN LEAST(3600,10*attempt_count) ELSE LEAST(60,attempt_count) END)*interval '1 second',updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state IN {}", CandidateState::UNFINISHED_SQL))
            .bind(&claim.candidate.block_hash).bind(&claim.claim_token).bind(error).execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            return Ok(false);
        }
        tx.commit().await?;
        Ok(true)
    }
    /// Record how the reserved row's one `submitblock` call ended, moving it
    /// to `offered`. `offered_at_ms` is the offering frontend's wall clock
    /// immediately before the call, never the reservation time.
    pub async fn record_offer(
        &self,
        claim: &CandidateClaim,
        offered_at_ms: i64,
        outcome: OfferOutcome,
        reply: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        sqlx::query("SELECT block_hash FROM qbit_block_candidate_outbox WHERE block_hash=$1 FOR NO KEY UPDATE")
            .bind(&claim.candidate.block_hash).fetch_optional(&mut *tx).await?;
        let recorded = sqlx::query("UPDATE qbit_block_candidate_outbox SET state='offered',offered_at_ms=$3,offer_outcome=$4,offer_reply=$5,updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state='offer_reserved'")
            .bind(&claim.candidate.block_hash).bind(&claim.claim_token).bind(offered_at_ms).bind(outcome.as_str()).bind(reply).execute(&mut *tx).await?.rows_affected();
        ensure!(
            recorded == 1,
            "candidate claim was lost or expired while recording the offer outcome"
        );
        tx.commit().await?;
        Ok(())
    }

    /// Return the reservation this live claim holds to `pending` when its
    /// one `submitblock` call provably never ran on the node. The offering
    /// attempt writes it when the node's answer proves that: no byte of the
    /// request left the frontend (`rpc::RpcNotSentError`), because the
    /// connection it would have been written to was never established (#522)
    /// or the HTTP client handed it back unwritten (#816); the node answered
    /// it from its warmup (`RPC_IN_WARMUP`, #526); or the node refused it
    /// with one of its two pre-dispatch HTTP 503 replies
    /// (`rpc::RpcNotDispatchedError`, 3.1.2). Since 3.1.2 the attempt's owner
    /// writes it too (`coordinator::claim_release`), retrying it until the
    /// database answers or the claim's lease ends, when the attempt failed
    /// or was dropped holding a reservation it had not sent: after the
    /// reservation committed and before the request could leave, or when
    /// the attempt's own write of this return failed. The reservation and
    /// every offer column are cleared, because no offer was made, and
    /// `pending` is again what it always means: never offered. The attempt
    /// is recorded in `last_error` under [`OFFER_NOT_SENT_REASON_PREFIX`],
    /// the claim is released, and the row backs off `min(60, attempt_count)`
    /// seconds like any pending retry. The next claim runs the pre-offer
    /// phase again: an ordinary candidate whose parent was superseded
    /// meanwhile is abandoned there and never offered, and a leased candidate
    /// is offered without that screen, as every leased candidate is (#350).
    ///
    /// One transaction, fenced on the live token and on a reservation that
    /// recorded no call. Only this and [`Ledger::release_unmade_offer`]
    /// return a reservation. A crash, an aborted or panicked submit-loop
    /// task, a lost claim, or an owner whose return never got through before
    /// the lease ended (logged as an `ALERT`) leaves `offer_reserved`, which
    /// recovery treats as delivery unknown and never offers again, because
    /// nothing durable proves that the call was not made.
    pub async fn release_unsent_offer(&self, claim: &CandidateClaim, reason: &str) -> Result<()> {
        self.release_unsent(claim, reason, true).await
    }

    /// [`Ledger::release_unsent_offer`] with the row due again at once, not
    /// after a backoff. A 3.1 dual-writer attempt writes it for an offer it
    /// did not make because the carry gate moved after its reservation:
    /// nothing transient held it back, and a found block cannot wait. The
    /// attempt's owner (`coordinator::claim_release`) writes it when such a
    /// return failed, and for every return it makes while the frontend is
    /// shutting down (the hand-back, and the releases once the submit loop is
    /// stopping), so the row is claimable at once, as the ordinary shutdown
    /// release keeps it.
    pub async fn release_unmade_offer(&self, claim: &CandidateClaim, reason: &str) -> Result<()> {
        self.release_unsent(claim, reason, false).await
    }

    async fn release_unsent(
        &self,
        claim: &CandidateClaim,
        reason: &str,
        backoff: bool,
    ) -> Result<()> {
        ensure!(
            reason.starts_with(OFFER_NOT_SENT_REASON_PREFIX),
            "an unsent offer's reason must start with {OFFER_NOT_SENT_REASON_PREFIX:?}"
        );
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        lock_candidate_row(&mut tx, claim).await?;
        let released = sqlx::query("UPDATE qbit_block_candidate_outbox SET state='pending',offer_reserved_at=NULL,offer_reserved_by=NULL,last_error=$3,claim_token=NULL,claim_instance_id=NULL,claim_expires_at=NULL,claim_lease_seconds=NULL,claim_renewals=0,next_attempt_at=clock_timestamp()+CASE WHEN $4 THEN LEAST(60,attempt_count) ELSE 0 END*interval '1 second',updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state='offer_reserved' AND offered_at_ms IS NULL AND offer_outcome IS NULL")
            .bind(&claim.candidate.block_hash).bind(&claim.claim_token).bind(reason).bind(backoff).execute(&mut *tx).await?.rows_affected();
        ensure!(
            released == 1,
            "candidate claim was lost or expired before the unsent offer was returned to pending; the reservation stays and recovers as delivery unknown"
        );
        tx.commit().await?;
        Ok(())
    }

    /// Adopt a pending row whose block the node already proves active into
    /// the no-resubmission lifecycle, before anything lands: it becomes a
    /// reconciliation row with the node's evidence as its reply, an unknown
    /// outcome (the call that put the block on the chain, if there was one,
    /// is not this attempt's, and its time is unknown, never fabricated),
    /// the reason recorded, and the claim kept so this attempt lands and
    /// confirms it. From here no claim on any frontend offers the block, and
    /// no supersession can abandon it.
    pub async fn adopt_active_candidate(
        &self,
        claim: &CandidateClaim,
        evidence: &str,
        reason: &str,
    ) -> Result<()> {
        ensure!(
            !reason.trim().is_empty() && !evidence.trim().is_empty(),
            "an adoption needs its reason and the node's evidence"
        );
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        sqlx::query("SELECT block_hash FROM qbit_block_candidate_outbox WHERE block_hash=$1 FOR NO KEY UPDATE")
            .bind(&claim.candidate.block_hash).fetch_optional(&mut *tx).await?;
        let adopted = sqlx::query("UPDATE qbit_block_candidate_outbox SET state='reconciliation',offer_reserved_at=clock_timestamp(),offer_reserved_by=$3,offer_outcome='unknown',offer_reply=$4,last_error=$5,updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state='pending'")
            .bind(&claim.candidate.block_hash).bind(&claim.claim_token).bind(&self.instance_id).bind(evidence).bind(reason).execute(&mut *tx).await?.rows_affected();
        ensure!(
            adopted == 1,
            "candidate claim was lost or expired before the active block was adopted"
        );
        tx.commit().await?;
        Ok(())
    }

    /// Move an offered row this claim holds into `reconciliation`, with the
    /// reason, and release the claim with the reconciliation backoff. A
    /// recovered `offer_reserved` row, whose call may or may not have
    /// happened, records the `unknown` outcome here; an `offered` row keeps
    /// the outcome it recorded. Never abandons and never clears evidence.
    pub async fn reconcile_candidate(&self, claim: &CandidateClaim, reason: &str) -> Result<()> {
        ensure!(
            !reason.trim().is_empty(),
            "a reconciliation row needs a reason"
        );
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        lock_candidate_row(&mut tx, claim).await?;
        let moved = sqlx::query(&format!("UPDATE qbit_block_candidate_outbox SET state='reconciliation',offer_outcome=COALESCE(offer_outcome,'unknown'),last_error=$3,claim_token=NULL,claim_instance_id=NULL,claim_expires_at=NULL,claim_lease_seconds=NULL,claim_renewals=0,next_attempt_at=clock_timestamp()+LEAST(3600,10*attempt_count)*interval '1 second',updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state IN {}", CandidateState::OFFERED_SQL))
            .bind(&claim.candidate.block_hash).bind(&claim.claim_token).bind(reason).execute(&mut *tx).await?.rows_affected();
        ensure!(moved == 1, CandidateState::OFFERED_CLAIM_LOST);
        tx.commit().await?;
        Ok(())
    }

    pub async fn candidate_revision_valid(&self, candidate: &Candidate) -> Result<bool> {
        Ok(candidate.payout_revision == self.payout_revision().await?)
    }
}

/// The columns of a landed `qbit_pool_audit_bundles` row a recovered claim
/// authenticates against its block, every check O(1).
#[derive(Clone, Debug)]
pub struct LandedAudit {
    pub coinbase_tx_hex: String,
    pub audit_commitment_leaves_hex: Vec<String>,
    pub share_snapshot_sha256: Option<String>,
    pub found_block_bits: Option<String>,
}

/// The compact bits of a block's header, as `qbit_pool_audit_bundles` stores
/// them.
pub fn header_bits_hex(block: &[u8]) -> Result<String> {
    let bits = block.get(72..76).context("truncated block header")?;
    Ok(format!(
        "{:08x}",
        u32::from_le_bytes(bits.try_into().expect("four bytes"))
    ))
}

/// Authenticate a landed audit row against the block the candidate found,
/// instead of a stored digest: the candidate keeps no expected
/// `audit_bundle_sha256`, because computing one at submit would serialize the
/// whole bundle on the share path. The block is the expectation:
///
/// * the landed `coinbase_tx_hex` is exactly the block's first transaction,
///   parsed segwit-aware;
/// * the audit commitment root over the landed leaves equals that coinbase's
///   witness reserved value, which the builder sets to the root;
/// * `share_snapshot_sha256` equals the reference's `snapshot_sha256`, or
///   the digest `persist_audit_snapshot` writes for the stored bootstrap
///   share when the window is empty;
/// * `found_block_bits`, when recorded, matches the header.
///
/// Only then may a claim treat landing as done. It still never finishes only
/// because an audit exists: it continues to observe, renew and submit.
pub fn authenticate_landed_audit(candidate: &Candidate, landed: &LandedAudit) -> Result<()> {
    let block = &candidate.block_bytes;
    ensure!(block.len() > 80, "candidate block is truncated");
    let (tx_count, count_bytes) = compact_size(&block[80..])?;
    ensure!(tx_count > 0, "candidate has no coinbase");
    let coinbase = hex::decode(&landed.coinbase_tx_hex)?;
    let start = 80 + count_bytes;
    ensure!(
        block.get(start..start + coinbase.len()) == Some(coinbase.as_slice()),
        "landed audit coinbase differs from the candidate's block"
    );
    let reserved = coinbase_witness_reserved_value(&coinbase)?;
    let root = qbit_prism::audit_commitment_root_hex(&landed.audit_commitment_leaves_hex)?;
    ensure!(
        root.eq_ignore_ascii_case(&hex::encode(reserved)),
        "landed audit commitment root {root} is not the block's coinbase witness reserved value {}",
        hex::encode(reserved)
    );
    let expected = match (candidate.window.shares, &candidate.bootstrap_share) {
        (Some(range), _) => hex::encode(range.snapshot_sha256),
        (None, Some(share)) => hex::encode(Sha256::digest(serde_json::to_vec(
            std::slice::from_ref(share),
        )?)),
        (None, None) => bail!("candidate bootstrap share disagrees with its window reference"),
    };
    ensure!(
        landed.share_snapshot_sha256.as_deref() == Some(expected.as_str()),
        "landed audit share snapshot {:?} is not the candidate's window {expected}",
        landed.share_snapshot_sha256
    );
    let bits = header_bits_hex(block)?;
    if let Some(stored) = &landed.found_block_bits {
        ensure!(
            stored.eq_ignore_ascii_case(&bits),
            "landed audit bits {stored} differ from the candidate header's {bits}"
        );
    }
    Ok(())
}

/// The witness reserved value of a coinbase: the single item of its only
/// input's witness stack. The whole transaction is walked, segwit-aware, and
/// must end where the bytes end.
pub fn coinbase_witness_reserved_value(tx: &[u8]) -> Result<[u8; 32]> {
    let at = |offset: usize, len: usize| -> Result<&[u8]> {
        tx.get(
            offset
                ..offset
                    .checked_add(len)
                    .context("coinbase length overflow")?,
        )
        .context("truncated coinbase transaction")
    };
    let count = |offset: usize| -> Result<(usize, usize)> {
        let (value, len) =
            compact_size(tx.get(offset..).context("truncated coinbase transaction")?)?;
        Ok((usize::try_from(value)?, len))
    };
    ensure!(
        at(4, 2)? == [0, 1],
        "landed coinbase is not a witness transaction"
    );
    let mut offset = 6;
    let (inputs, len) = count(offset)?;
    offset += len;
    ensure!(inputs == 1, "coinbase must have exactly one input");
    offset += 36;
    let (script, len) = count(offset)?;
    offset += len + script + 4;
    let (outputs, len) = count(offset)?;
    offset += len;
    for _ in 0..outputs {
        offset += 8;
        let (script, len) = count(offset)?;
        offset += len + script;
    }
    let (items, len) = count(offset)?;
    offset += len;
    ensure!(
        items == 1,
        "coinbase witness must hold exactly the reserved value"
    );
    let (size, len) = count(offset)?;
    offset += len;
    ensure!(
        size == 32,
        "coinbase witness reserved value must be 32 bytes"
    );
    let reserved: [u8; 32] = at(offset, 32)?.try_into().expect("32 bytes");
    offset += 32 + 4;
    ensure!(offset == tx.len(), "landed coinbase has trailing bytes");
    Ok(reserved)
}

/// The closed set of deterministic reasons a claimed row's persisted input is
/// not a candidate this server may offer. Only [`decode_claimed_row`] names
/// one, at the checks that positively identify malformed persisted data; a
/// database, executor, column extraction or serialization error never does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ValidationKind {
    /// A persisted lifecycle state or offer outcome no variant names.
    Lifecycle,
    /// No window reference: a row a pre-007 frontend wrote.
    WindowReference,
    /// An inline pre-007 document, or JSON that is not a supported `Candidate`.
    Document,
    /// `candidate_sha256` is not the document's canonical digest.
    DocumentDigest,
    /// The document names a block other than the row's `block_hash`.
    DocumentIdentity,
    /// The window columns disagree with the document, or cannot hold its range.
    WindowColumns,
    /// Block bytes missing, truncated, or not hashing to the document's digests.
    Block,
    /// An empty or non-hex coinbase suffix.
    CoinbaseSuffix,
    /// The stored inputs contradict the window reference.
    ReferenceInvariants,
}

impl ValidationKind {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Lifecycle => "lifecycle",
            Self::WindowReference => "window_reference",
            Self::Document => "document",
            Self::DocumentDigest => "document_digest",
            Self::DocumentIdentity => "document_identity",
            Self::WindowColumns => "window_columns",
            Self::Block => "block",
            Self::CoinbaseSuffix => "coinbase_suffix",
            Self::ReferenceInvariants => "reference_invariants",
        }
    }
}

/// The typed context that marks a decode error as a validation failure. It is
/// attached directly over the original diagnosis, which stays in the chain,
/// and a claim finds it with `downcast_ref`, never by matching error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct InvalidCandidate(pub(super) ValidationKind);

impl std::fmt::Display for InvalidCandidate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "validation {}", self.0.as_str())
    }
}

/// How the follow-up parking transaction ended when it did not commit.
enum ParkOutcome {
    /// Nothing was committed: the transaction could not begin, the writer
    /// fence refused, the claim was no longer held, or it failed before its
    /// commit and rolled back.
    NotParked(anyhow::Error),
    /// The commit returned an error; the row may or may not be parked.
    Unknown(sqlx::Error),
}

/// The bound on the reason a parked row records in `last_error`, in bytes.
pub(super) const PARKING_REASON_MAX_BYTES: usize = 1024;

/// `candidate <database block hash>: validation <kind>: <diagnosis>`, at most
/// [`PARKING_REASON_MAX_BYTES`] bytes of UTF-8. The identity and the kind come
/// first, so only the diagnosis is truncated, on a character boundary and
/// marked with an ellipsis. `error` is the decode's error, whose outermost
/// context is the [`InvalidCandidate`] marker the kind already spells out.
pub(super) fn parking_reason(
    block_hash: &str,
    kind: ValidationKind,
    error: &anyhow::Error,
) -> String {
    let mut reason = format!("candidate {block_hash}: validation {}: ", kind.as_str());
    for (index, cause) in error.chain().skip(1).enumerate() {
        if index > 0 {
            reason.push_str(": ");
        }
        reason.push_str(&cause.to_string());
    }
    if reason.len() > PARKING_REASON_MAX_BYTES {
        let mut end = PARKING_REASON_MAX_BYTES - '…'.len_utf8();
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        reason.truncate(end);
        reason.push('…');
    }
    reason
}

/// The four range columns of an outbox row, as the claim reads them.
type RangeColumns = (Option<i64>, Option<i64>, Option<i64>, Option<String>);

/// The range columns a document's range must be stored as.
fn range_columns(range: ShareRange) -> Result<RangeColumns> {
    Ok((
        Some(i64::try_from(range.first_share_seq)?),
        Some(i64::try_from(range.last_share_seq)?),
        Some(i64::try_from(range.share_count)?),
        Some(hex::encode(range.snapshot_sha256)),
    ))
}

/// Mark an error as the validation failure `kind`, keeping it as the source.
fn invalid(kind: ValidationKind) -> impl FnOnce(anyhow::Error) -> anyhow::Error {
    move |error| error.context(InvalidCandidate(kind))
}

/// `ensure!` for a persisted-input check: the failure carries its kind.
macro_rules! ensure_valid {
    ($kind:expr, $condition:expr, $($message:tt)+) => {
        if !$condition {
            return Err(anyhow::anyhow!($($message)+).context(InvalidCandidate($kind)));
        }
    };
}

/// Decode a claimed row into the candidate the row authenticates.
///
/// After 007 there is no compatibility decode: a pending row with a NULL
/// `window_anchor_ms` is a pre-007 row, and the error tells the operator to
/// stop that frontend. Every disagreement between the document and its
/// columns, digest or block is surfaced as corruption, marked with its
/// [`ValidationKind`]; a failure to read a column or to serialize the parsed
/// document is left unmarked, because it is not evidence about the row.
fn decode_claimed_row(row: &PgRow, token: String) -> Result<CandidateClaim> {
    let block_hash: String = row.try_get("block_hash")?;
    let state = CandidateState::parse(row.try_get::<String, _>("state")?.as_str())
        .map_err(invalid(ValidationKind::Lifecycle))?;
    let outcome = row
        .try_get::<Option<String>, _>("offer_outcome")?
        .as_deref()
        .map(OfferOutcome::parse)
        .transpose()
        .map_err(invalid(ValidationKind::Lifecycle))?;
    let lifecycle = ClaimLifecycle {
        state,
        proof_observed_at_ms: row.try_get("proof_observed_at_ms")?,
        offer: OfferRecord {
            reserved_by: row.try_get("offer_reserved_by")?,
            offered_at_ms: row.try_get("offered_at_ms")?,
            outcome,
            reply: row.try_get("offer_reply")?,
        },
    };
    let anchor: Option<i64> = row.try_get("window_anchor_ms")?;
    let Some(anchor) = anchor else {
        return Err(anyhow::anyhow!(
            "pending candidate {block_hash} carries no window reference: it was written by a pre-007 frontend. \
             Stop every pre-007 frontend and drain the outbox with it before running the post-007 binary"
        )
        .context(InvalidCandidate(ValidationKind::WindowReference)));
    };
    let document: Value = row.try_get("candidate")?;
    ensure_valid!(
        ValidationKind::Document,
        document.get("bundle").is_none() && document.get("block_hex").is_none(),
        "pending candidate {block_hash} is an inline pre-007 document on a post-007 schema"
    );
    let mut candidate: Candidate = serde_json::from_value(document)
        .context("invalid persisted candidate")
        .map_err(invalid(ValidationKind::Document))?;
    let digest: String = row.try_get("candidate_sha256")?;
    // Serializing the parsed document is not a check of the row: its failure
    // stays unmarked.
    let canonical = serde_json::to_vec(&candidate)?;
    ensure_valid!(
        ValidationKind::DocumentDigest,
        hex::encode(Sha256::digest(canonical)) == digest,
        "persisted candidate digest mismatch"
    );
    ensure_valid!(
        ValidationKind::DocumentIdentity,
        candidate.block_hash == block_hash,
        "persisted candidate names block {} in row {block_hash}",
        candidate.block_hash
    );
    // The typed columns are the document's duplicate; any disagreement,
    // including a range in the document with NULL range columns, is corruption.
    ensure_valid!(
        ValidationKind::WindowColumns,
        anchor == candidate.window.anchor_ms,
        "candidate window anchor column disagrees with the document"
    );
    let prior: String = row.try_get("window_prior_balances_sha256")?;
    ensure_valid!(
        ValidationKind::WindowColumns,
        prior == hex::encode(candidate.window.prior_balances_digest),
        "candidate window balances digest column disagrees with the document"
    );
    let columns: RangeColumns = (
        row.try_get("window_first_share_seq")?,
        row.try_get("window_last_share_seq")?,
        row.try_get("window_share_count")?,
        row.try_get("window_snapshot_sha256")?,
    );
    match candidate.window.shares {
        Some(range) => {
            let expected = range_columns(range)
                .context("candidate window range is not representable in the range columns")
                .map_err(invalid(ValidationKind::WindowColumns))?;
            ensure_valid!(
                ValidationKind::WindowColumns,
                columns == expected,
                "candidate window range columns disagree with the document"
            );
        }
        None => ensure_valid!(
            ValidationKind::WindowColumns,
            columns == (None, None, None, None),
            "candidate window range columns are set for an empty-window document"
        ),
    }
    let block: Option<Vec<u8>> = row.try_get("block_bytes")?;
    let Some(block) = block else {
        return Err(
            anyhow::anyhow!("pending candidate row carries no block bytes")
                .context(InvalidCandidate(ValidationKind::Block)),
        );
    };
    ensure_valid!(
        ValidationKind::Block,
        Candidate::block_digest_hex(&block) == candidate.block_sha256,
        "candidate block bytes do not hash to the document's block_sha256"
    );
    ensure_valid!(
        ValidationKind::Block,
        block.len() > 80,
        "candidate block is truncated"
    );
    let mut hash = Sha256::digest(Sha256::digest(&block[..80])).to_vec();
    hash.reverse();
    ensure_valid!(
        ValidationKind::Block,
        hex::encode(hash) == candidate.block_hash,
        "candidate block header does not hash to block_hash"
    );
    ensure_valid!(
        ValidationKind::CoinbaseSuffix,
        !candidate.coinbase_suffix_hex.is_empty()
            && hex::decode(&candidate.coinbase_suffix_hex).is_ok(),
        "candidate coinbase suffix must be non-empty hex"
    );
    // Shared with the enqueue, whose errors stay unmarked: only this
    // persisted-decode boundary classifies them.
    check_reference_invariants(&candidate).map_err(invalid(ValidationKind::ReferenceInvariants))?;
    candidate.block_bytes = block;
    Ok(CandidateClaim {
        candidate,
        claim_token: token,
        parts: None,
        lifecycle,
    })
}

async fn lock_candidate_row(
    tx: &mut Transaction<'_, Postgres>,
    claim: &CandidateClaim,
) -> Result<()> {
    sqlx::query(
        "SELECT block_hash FROM qbit_block_candidate_outbox WHERE block_hash=$1 FOR UPDATE",
    )
    .bind(&claim.candidate.block_hash)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(())
}

impl Ledger {
    /// The due-work probe [`Ledger::claim_candidate`] issues first: a
    /// dispatch slot is consumed only while some unfinished row is due and
    /// unclaimed, so empty polling never advances the sequence. Public so a
    /// test can EXPLAIN the statement the server runs rather than a copy.
    pub fn due_work_probe_sql() -> String {
        // An ordered LIMIT 1 derived query lets the existing unfinished index
        // serve polls with large retained history. LIMIT 1 also bounds the
        // outer nextval to one call; both advancing clock predicates remain.
        format!("SELECT nextval('qbit_prism_candidate_dispatch_sequence') FROM (SELECT 1 FROM qbit_block_candidate_outbox WHERE state IN {} AND next_attempt_at<=clock_timestamp() AND claim_token IS NULL ORDER BY next_attempt_at,created_at,block_hash LIMIT 1) AS due", CandidateState::UNFINISHED_SQL)
    }

    /// The row selection of one claim lane, exactly as
    /// [`Ledger::claim_candidate`] issues it inside its claiming statement.
    /// The fresh lane (`fresh`) offers new blocks first: a never-attempted
    /// pending row, newest first. The oldest-due lane serves everything
    /// unfinished, the offered rows waiting for their landing or
    /// reconciliation included, by due time, so no unfinished row is ever
    /// stranded by continuous new work. Public so a test can EXPLAIN the
    /// statement the server runs rather than a copy.
    pub fn claim_lane_sql(fresh: bool) -> String {
        let (states, ordering) = if fresh {
            (
                "('pending')",
                "AND attempt_count=0 ORDER BY created_at DESC,block_hash",
            )
        } else {
            (
                CandidateState::UNFINISHED_SQL,
                "ORDER BY next_attempt_at,created_at,block_hash",
            )
        };
        format!("SELECT block_hash FROM qbit_block_candidate_outbox WHERE state IN {states} AND next_attempt_at<=clock_timestamp() AND claim_token IS NULL {ordering} FOR UPDATE SKIP LOCKED LIMIT 1")
    }
}

/// The operator candidate commands (#268). Both are deliberately narrow:
/// `list` is an inventory that cannot write, and `abandon` applies to a
/// `pending` row only, because `pending` is the one unfinished state from
/// which no `submitblock` can yet have been made. Neither reads a node, a
/// signing key or anything beyond the stored-data configuration.
impl Ledger {
    /// The statement [`Ledger::list_candidates`] issues, without its bind.
    /// Public so a test can describe the statement the command runs rather
    /// than a copy, and prove what it projects.
    ///
    /// Neither payload column is selected: the height is extracted to a
    /// scalar server-side, so the row the operator sees costs eight bytes
    /// instead of a block and a document. The extraction is guarded by a
    /// digit pattern rather than a bare cast, so a row an unknown writer
    /// left behind renders with an unknown height instead of failing the
    /// whole inventory.
    pub fn candidate_list_sql() -> String {
        format!(
            "SELECT o.block_hash,o.state,\
             CASE WHEN o.candidate->'found_block'->>'block_height' ~ '^[0-9]{{1,18}}$' \
             THEN (o.candidate->'found_block'->>'block_height')::bigint END AS block_height,\
             o.attempt_count,o.storage_version,o.last_error,o.created_at,o.updated_at,\
             o.next_attempt_at='infinity'::timestamptz AS parked,\
             CASE WHEN o.next_attempt_at='infinity'::timestamptz THEN NULL \
             ELSE o.next_attempt_at END AS next_attempt_at,\
             o.claim_instance_id,o.claim_expires_at,\
             o.claim_expires_at>clock_timestamp() AS claim_live,\
             o.proof_observed_at_ms,o.offer_reserved_by,o.offered_at_ms,o.offer_outcome,o.offer_reply \
             FROM qbit_block_candidate_outbox o WHERE o.state IN {} \
             ORDER BY o.next_attempt_at,o.created_at,o.block_hash LIMIT $1",
            CandidateState::UNFINISHED_SQL
        )
    }

    /// Up to `limit` unfinished candidates and whether more exist, oldest due
    /// first: the oldest-due claim lane's own ordering, so the row a server works next prints first and
    /// parked (`infinity`) rows sort last.
    ///
    /// The pool is the read-only shape [`Ledger::inspect_fatal_state`] uses.
    /// `default_transaction_read_only=on` is what makes "takes no claim" a
    /// property PostgreSQL enforces rather than one a reviewer checks, and
    /// no write guard runs, so the inventory keeps working while the cluster
    /// is halted: precisely when an operator needs it.
    pub async fn list_candidates(url: &str, limit: i64) -> Result<(Vec<Value>, bool)> {
        ensure!(
            (1..=10_000).contains(&limit),
            "--limit must be between 1 and 10000"
        );
        let pool = read_only_pool(url).await?;
        let rows = sqlx::query(&Self::candidate_list_sql())
            .bind(limit + 1)
            .fetch_all(&pool)
            .await;
        // Released on the failure path too: an inventory that cannot finish
        // must not leave a connection behind for the next command.
        pool.close().await;
        let rows = rows?;
        let truncated = rows.len() > limit as usize;
        let candidates = rows
            .iter()
            .take(limit as usize)
            .map(candidate_summary)
            .collect::<Result<Vec<_>>>()?;
        Ok((candidates, truncated))
    }

    /// Abandon one candidate, as the single statement whose `WHERE` *is* the
    /// safety property: `pending` (never offered, so no `submitblock` can
    /// have been made for it), supported storage version 1, a document this
    /// release wrote itself, no live claim, and no landed block. The
    /// column list is the supersession path's
    /// (`policy_transition.rs`), with the operator's reason taking
    /// `last_error`'s place; `next_attempt_at` is left untouched there and
    /// here, because no lane selects a terminal row and an `infinity` left
    /// in it is the evidence that the row had been parked.
    ///
    /// `storage_version = 1` alone does not mean native (#425). The native
    /// claim lane parks a pre-migration 2.x.x v1 document at that version
    /// rather than rewriting it, so the version guard by itself would let an
    /// operator destroy the very evidence the legacy drain still needs. The
    /// shape predicate here is the migrator's own, from
    /// `migration::refuse_undrained_outbox`: a row this server wrote carries
    /// `payout_revision` and `block_hash` beside either an inline `bundle`
    /// (pre-007) or a `window` reference (007 and later). A `candidate` that
    /// is not that shape — a legacy document, or a `NULL` an unknown writer
    /// left on a pending row — keeps every column, and the diagnosis below
    /// names the legacy drain as its remedy.
    ///
    /// The state is a predicate, never a preceding `SELECT`: a row can move
    /// between a check and a write. When the predicate refuses, the
    /// diagnosis below runs read-only in the same transaction, for the
    /// operator's message and exit status alone.
    ///
    /// A claim is over as the recovery claim decides it (#581). With
    /// [`RecoveryTakeover::Observed`], only once this process has watched
    /// its version go unrenewed for the claim's whole lease: the call that
    /// first sees a version is refused `claimed` with the time left in
    /// `lease_remaining_ms`, and a call once that much time has passed
    /// abandons the row by compare and set on that version. A holder's
    /// writes are fenced on its token alone, so a `claim_expires_at` the
    /// database clock has passed does not say the holder stopped, and a
    /// forward step would otherwise abandon a row its live holder is about
    /// to offer. [`RecoveryTakeover::DatabaseClock`] is the pre-021 rule.
    pub async fn abandon_candidate(
        &self,
        block_hash: &str,
        reason: &str,
        takeover: RecoveryTakeover,
    ) -> Result<Value> {
        let mut tx = self.begin().await?;
        // Landing keeps FOR KEY SHARE so its owner can renew the lease. That
        // row lock also permits this non-key UPDATE after the lease expires.
        // Take landing's settlement lock first, in a separate statement: the
        // UPDATE must see accounting committed while we waited for the lock.
        self.lock(&mut tx, SETTLEMENT_LOCK).await?;
        // The write guard, kept even though the one-shot tool connection has
        // already refused a halted cluster: it is what refuses a live legacy
        // Python writer lease, so an operator abandon never races the 2.x.x
        // writer during a cutover.
        writable(&mut tx).await?;
        // The claim decision and its later explanation must use the same
        // instant, even if a lease expires between these statements. Capture
        // database time after waiting for settlement, not transaction start.
        let claim_at: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await?;
        // #581: the holder's claim, timed on this process's clock. Only the
        // version watched for its whole lease is taken; until then the
        // statement abandons an unclaimed row alone.
        let taken = match takeover {
            RecoveryTakeover::Observed => self
                .watch_recovery_claim(&mut tx, block_hash)
                .await?
                .filter(|held| held.left.is_zero())
                .map(|held| held.claim),
            RecoveryTakeover::DatabaseClock => None,
        };
        let claimable = match takeover {
            RecoveryTakeover::Observed => {
                "(o.claim_token IS NULL OR (o.claim_token=$3 AND o.claim_renewals=$4))"
            }
            RecoveryTakeover::DatabaseClock => {
                "(o.claim_expires_at IS NULL OR o.claim_expires_at<=$3)"
            }
        };
        let query = format!(
            "UPDATE qbit_block_candidate_outbox o SET state='abandoned',candidate=NULL,block_bytes=NULL,window_anchor_ms=NULL,window_prior_balances_sha256=NULL,window_first_share_seq=NULL,window_last_share_seq=NULL,window_share_count=NULL,window_snapshot_sha256=NULL,completed_at=clock_timestamp(),updated_at=clock_timestamp(),last_error=$2,claim_token=NULL,claim_instance_id=NULL,claim_expires_at=NULL,claim_lease_seconds=NULL,claim_renewals=0 WHERE o.block_hash=$1 AND o.state='pending' AND o.storage_version=1 AND o.candidate ?& ARRAY['payout_revision','block_hash'] AND (o.candidate ? 'bundle' OR o.candidate ? 'window') AND {claimable} AND NOT EXISTS(SELECT 1 FROM qbit_pool_blocks b WHERE b.block_hash=o.block_hash) RETURNING o.block_hash"
        );
        let statement = sqlx::query_scalar(&query).bind(block_hash).bind(reason);
        let statement = match takeover {
            RecoveryTakeover::Observed => statement
                .bind(taken.as_ref().map(|claim| claim.token.clone()))
                .bind(taken.as_ref().map(|claim| claim.renewals)),
            RecoveryTakeover::DatabaseClock => statement.bind(claim_at),
        };
        let abandoned: Option<String> = statement.fetch_optional(&mut *tx).await?;
        let outcome = match abandoned {
            Some(hash) => json!({"outcome":"abandoned","block_hash":hash}),
            None => {
                let mut refusal = diagnose_abandon_refusal(&mut tx, block_hash, claim_at).await?;
                // A claim not yet watched for its whole lease, or one the
                // compare and set lost to (a renewal, or a frontend's
                // takeover), is timed, so the refusal says how long this
                // command must watch it, not when the database clock thinks
                // it ends.
                if takeover == RecoveryTakeover::Observed && refusal["outcome"] == "claimed" {
                    if let Some(held) = self.watch_recovery_claim(&mut tx, block_hash).await? {
                        refusal = held.refusal();
                    }
                }
                refusal
            }
        };
        tx.commit().await?;
        Ok(outcome)
    }
}

/// One outbox row as the operator commands report it. Every unknown value
/// stays JSON `null`: an absent height, an unrecorded proof observation and
/// an offer record an older binary never wrote are all distinct from zero.
fn candidate_summary(row: &PgRow) -> Result<Value> {
    let time = |name: &str| -> Result<Value> {
        Ok(row
            .try_get::<Option<DateTime<Utc>>, _>(name)?
            .map_or(Value::Null, |at| json!(at.to_rfc3339())))
    };
    Ok(json!({
        "block_hash": row.try_get::<String, _>("block_hash")?,
        "state": row.try_get::<String, _>("state")?,
        "block_height": row.try_get::<Option<i64>, _>("block_height")?,
        "attempt_count": row.try_get::<i32, _>("attempt_count")?,
        "storage_version": row.try_get::<i32, _>("storage_version")?,
        "last_error": row.try_get::<Option<String>, _>("last_error")?,
        "created_at": time("created_at")?,
        "updated_at": time("updated_at")?,
        "parked": row.try_get::<bool, _>("parked")?,
        "next_attempt_at": time("next_attempt_at")?,
        "claim_instance_id": row.try_get::<Option<String>, _>("claim_instance_id")?,
        "claim_expires_at": time("claim_expires_at")?,
        "claim_live": row.try_get::<Option<bool>, _>("claim_live")?.unwrap_or(false),
        "proof_observed_at_ms": row.try_get::<Option<i64>, _>("proof_observed_at_ms")?,
        "offer_reserved_by": row.try_get::<Option<String>, _>("offer_reserved_by")?,
        "offered_at_ms": row.try_get::<Option<i64>, _>("offered_at_ms")?,
        "offer_outcome": row.try_get::<Option<String>, _>("offer_outcome")?,
        "offer_reply": row.try_get::<Option<String>, _>("offer_reply")?,
    }))
}

/// Why the abandon statement changed no row, read after it and never before
/// it. This gates no write: the refusal is already decided.
///
/// `native` restates the statement's shape predicate rather than a copy of
/// its reasoning, so a `storage_version = 1` row holding a pre-migration
/// 2.x.x document is reported as the legacy row it is instead of falling
/// through to the `bail!` below.
async fn diagnose_abandon_refusal(
    tx: &mut Transaction<'_, Postgres>,
    block_hash: &str,
    claim_at: DateTime<Utc>,
) -> Result<Value> {
    let Some(facts) = refusal_facts(tx, block_hash, claim_at).await? else {
        return Ok(json!({"outcome":"missing"}));
    };
    let state = facts.state.as_str();
    Ok(match state {
        "submitted" | "abandoned" | "orphaned" => json!({"outcome":"terminal","state":state}),
        "offer_reserved" | "offered" | "reconciliation" => {
            json!({"outcome":"offered","state":state})
        }
        // A landed block is reported ahead of a live claim: the claim expires
        // on its own, and the accounting does not.
        "pending" if facts.landed => json!({"outcome":"landed"}),
        "pending" if facts.storage_version != 1 => json!({
            "outcome": "unsupported_storage_version",
            "storage_version": facts.storage_version,
        }),
        // Reported ahead of a claim for the same reason as the version above:
        // a claim expires by itself, and a document this release cannot
        // replay never becomes replayable by waiting.
        "pending" if !facts.native => json!({"outcome": "legacy_candidate"}),
        // A holder whose database expiry has passed is still a holder to an
        // observed takeover (#581) until this command has watched it for its
        // whole lease.
        "pending" if facts.claim_live || facts.claim_instance_id.is_some() => facts.claimed(),
        // Unfinished business, never "nothing to do": the row is pending,
        // unclaimed and unlanded, so the statement should have taken it, and
        // something changed it under this transaction.
        other => bail!(
            "candidate {block_hash} is {other} and unclaimed but the abandon statement changed no row; re-read the row before retrying"
        ),
    })
}

/// What a refusal is explained with: the row's state, storage version and
/// document shape, whether its block has landed, and its claim as of one
/// database instant. Read after the refusing statement in the same
/// transaction, never before it, by both operator commands that write.
struct RefusalFacts {
    state: String,
    storage_version: i32,
    landed: bool,
    /// The same shape predicate the refusing statement tested, read back in
    /// the same transaction.
    native: bool,
    claim_live: bool,
    claim_instance_id: Option<String>,
    claim_expires_at: Option<DateTime<Utc>>,
}

impl RefusalFacts {
    /// The `claimed` outcome, naming the holder and its expiry.
    fn claimed(&self) -> Value {
        json!({
            "outcome": "claimed",
            "claim_instance_id": self.claim_instance_id,
            "claim_expires_at": self
                .claim_expires_at
                .map_or(Value::Null, |at| json!(at.to_rfc3339())),
        })
    }
}

async fn refusal_facts(
    tx: &mut Transaction<'_, Postgres>,
    block_hash: &str,
    claim_at: DateTime<Utc>,
) -> Result<Option<RefusalFacts>> {
    let Some(row) = sqlx::query(
        "SELECT o.state,o.storage_version,o.claim_instance_id,o.claim_expires_at,o.claim_expires_at>$2 AS claim_live,EXISTS(SELECT 1 FROM qbit_pool_blocks b WHERE b.block_hash=o.block_hash) AS landed,COALESCE((o.candidate ?& ARRAY['payout_revision','block_hash']) AND (o.candidate ? 'bundle' OR o.candidate ? 'window'),false) AS native FROM qbit_block_candidate_outbox o WHERE o.block_hash=$1")
        .bind(block_hash).bind(claim_at).fetch_optional(&mut **tx).await?
    else {
        return Ok(None);
    };
    Ok(Some(RefusalFacts {
        state: row.try_get("state")?,
        storage_version: row.try_get("storage_version")?,
        landed: row.try_get("landed")?,
        native: row.try_get("native")?,
        claim_live: row
            .try_get::<Option<bool>, _>("claim_live")?
            .unwrap_or(false),
        claim_instance_id: row.try_get("claim_instance_id")?,
        claim_expires_at: row.try_get("claim_expires_at")?,
    }))
}

/// A one-connection pool on which PostgreSQL itself refuses every write
/// (`default_transaction_read_only=on`), in the shape
/// [`Ledger::inspect_fatal_state`] uses: what makes "takes no claim" a
/// property the database enforces for the inventory and the recovery plan,
/// and what keeps both working while the cluster is halted.
pub(super) async fn read_only_pool(url: &str) -> Result<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(15))
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SELECT set_config('default_transaction_read_only','on',false),set_config('statement_timeout','15s',false),set_config('lock_timeout','5s',false)")
                    .execute(&mut *connection).await?;
                Ok(())
            })
        })
        .connect(url)
        .await?)
}

/// One listed hash as the recovery plan reads it (#418): the outbox row's
/// lifecycle facts beside what has landed for its block. No payload column
/// is in the projection; the stored height is extracted server-side exactly
/// as the inventory does it, and stays `None` when the document holds none.
#[derive(Clone, Debug)]
pub struct RecoveryRow {
    pub block_hash: String,
    pub state: String,
    pub stored_height: Option<i64>,
    pub storage_version: i32,
    pub claim_instance_id: Option<String>,
    pub claim_expires_at: Option<DateTime<Utc>>,
    pub claim_live: bool,
    /// The migrator's shape test, as `abandon` applies it: a document this
    /// release wrote. Always `false` for a terminal row, whose document was
    /// released; the plan never asks it of one.
    pub native: bool,
    pub landed_height: Option<i64>,
    pub landed_parent: Option<String>,
    pub landed_chain_state: Option<String>,
    pub has_audit: bool,
}

/// The read-only side of the recovery command: the plan's reads, on the
/// pool [`read_only_pool`] opens. It cannot claim, and it loads no payload.
pub struct RecoveryReader {
    pool: PgPool,
}

impl RecoveryReader {
    pub async fn open(url: &str) -> Result<Self> {
        Ok(Self {
            pool: read_only_pool(url).await?,
        })
    }

    /// The statement [`RecoveryReader::rows`] issues, without its bind.
    /// Public so a test can describe the statement the command runs rather
    /// than a copy, and prove that neither `candidate` nor `block_bytes` is
    /// a selected column.
    pub fn sql() -> String {
        "SELECT o.block_hash,o.state,\
         CASE WHEN o.candidate->'found_block'->>'block_height' ~ '^[0-9]{1,18}$' \
         THEN (o.candidate->'found_block'->>'block_height')::bigint END AS stored_height,\
         o.storage_version,o.claim_instance_id,o.claim_expires_at,o.claim_expires_at>clock_timestamp() AS claim_live,\
         COALESCE((o.candidate ?& ARRAY['payout_revision','block_hash']) AND (o.candidate ? 'bundle' OR o.candidate ? 'window'),false) AS native,\
         b.block_height AS landed_height,b.parent_hash AS landed_parent,b.chain_state AS landed_chain_state,\
         EXISTS(SELECT 1 FROM qbit_pool_audit_bundles a WHERE a.block_hash=o.block_hash) AS has_audit \
         FROM qbit_block_candidate_outbox o LEFT JOIN qbit_pool_blocks b ON b.block_hash=o.block_hash \
         WHERE o.block_hash=ANY($1::text[])"
            .to_owned()
    }

    /// The rows for `hashes`, in no particular order; a hash with no row is
    /// simply absent, for the plan to refuse.
    pub async fn rows(&self, hashes: &[String]) -> Result<Vec<RecoveryRow>> {
        sqlx::query(&Self::sql())
            .bind(hashes)
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|row| {
                Ok(RecoveryRow {
                    block_hash: row.try_get("block_hash")?,
                    state: row.try_get("state")?,
                    stored_height: row.try_get("stored_height")?,
                    storage_version: row.try_get("storage_version")?,
                    claim_instance_id: row.try_get("claim_instance_id")?,
                    claim_expires_at: row.try_get("claim_expires_at")?,
                    claim_live: row
                        .try_get::<Option<bool>, _>("claim_live")?
                        .unwrap_or(false),
                    native: row.try_get("native")?,
                    landed_height: row.try_get("landed_height")?,
                    landed_parent: row.try_get("landed_parent")?,
                    landed_chain_state: row.try_get("landed_chain_state")?,
                    has_audit: row.try_get("has_audit")?,
                })
            })
            .collect()
    }

    /// Which of `hashes` are unfinished outbox rows, with their states: the
    /// parent rule's read. A parent that is terminal or unknown to the outbox
    /// is no obstacle; an unfinished one must land first.
    pub async fn unfinished_states(&self, hashes: &[String]) -> Result<Vec<(String, String)>> {
        Ok(sqlx::query_as(&format!(
            "SELECT block_hash,state FROM qbit_block_candidate_outbox WHERE block_hash=ANY($1::text[]) AND state IN {}",
            CandidateState::UNFINISHED_SQL
        ))
        .bind(hashes)
        .fetch_all(&self.pool)
        .await?)
    }

    /// Released on every path, so a plan that cannot finish leaves no
    /// connection behind for the next command.
    pub async fn close(self) {
        self.pool.close().await;
    }
}

/// How a by-hash recovery claim ended (#418).
#[derive(Debug)]
pub enum RecoveryClaim {
    /// The row is held by this process's token, decoded and authenticated
    /// exactly as the claim lane authenticates a row, with its lifecycle as
    /// the claim found it. Boxed: the claim carries the block.
    Claimed(Box<CandidateClaim>),
    /// The claim statement changed no row, or the claimed row could not be
    /// decoded and its claim was released again. The outcome document names
    /// why, in the vocabulary the operator commands share (`missing`,
    /// `terminal`, `claimed`, `unsupported_storage_version`,
    /// `legacy_candidate`), plus `invalid` for a row this binary cannot
    /// authenticate, whose reason is in `reason`.
    Refused(Value),
}

/// How the two operator commands that take a claimed row, the recovery
/// claim and `candidates abandon`, decide that another holder's claim is
/// over (#581).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryTakeover {
    /// Only once this process has itself watched the claim go unrenewed for
    /// its whole lease, on its own monotonic clock, as a frontend does. The
    /// default.
    Observed,
    /// Once `claim_expires_at` is before the database clock: the pre-021
    /// rule, wrong by the size of any database clock step (a forward step
    /// takes a live holder's row). `--unsafe-database-clock-expiry`.
    DatabaseClock,
}

/// The bound on the reason a recovery attempt records in `last_error`, in
/// bytes: the same bound a parked row's reason has.
fn bounded_reason(reason: &str) -> String {
    if reason.len() <= PARKING_REASON_MAX_BYTES {
        return reason.to_owned();
    }
    let mut end = PARKING_REASON_MAX_BYTES - '…'.len_utf8();
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &reason[..end])
}

/// The operator recovery command's writes (#418): a durable, token-fenced
/// claim on one named row, and its release. Everything between the two is
/// the coordinator's ordinary post-offer landing, driven by
/// `Coordinator::recover_candidate`.
impl Ledger {
    /// Claim one unfinished row by hash, through the claim mechanism every
    /// frontend uses: the same token, holder, expiry and attempt count the
    /// lanes write, so a live frontend's claim lane skips the row while
    /// this process holds it and the ordinary heartbeat renews it. The
    /// statement's `WHERE` is the safety property: an unfinished state, no
    /// live claim, `storage_version = 1` and a document this release wrote
    /// (the shape test `abandon` applies). Unlike a lane it ignores
    /// `next_attempt_at`: a parked row is exactly the operator work this
    /// command exists for, and its schedule is left as it is.
    ///
    /// Another holder's claim is over, with [`RecoveryTakeover::Observed`],
    /// only once this process has watched its version go unrenewed for the
    /// claim's whole lease (#581): the first call starts the clock and is
    /// refused `claimed` with the time left in `lease_remaining_ms`, and a
    /// call once that much time has passed takes the row over by compare and
    /// set on that version. [`RecoveryTakeover::DatabaseClock`] is the
    /// pre-021 rule, `claim_expires_at` before the database clock, for an
    /// operator who knows the holder is gone and the clock has not stepped.
    ///
    /// The claimed row is decoded and authenticated as the lane does it. A
    /// row that fails is not parked: its claim is released with the reason,
    /// and the refusal reports it, because the operator asked for this row
    /// by name and decides what to do with it. The caller supplies a fresh
    /// token and retains it to release a claim after cancellation, including
    /// when COMMIT succeeded but its acknowledgement was not received.
    pub async fn claim_candidate_for_recovery(
        &self,
        block_hash: &str,
        lease_seconds: i64,
        token: &str,
        takeover: RecoveryTakeover,
    ) -> Result<RecoveryClaim> {
        ensure!(
            (1..=600).contains(&lease_seconds),
            "invalid candidate lease duration"
        );
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        // The claim decision and its explanation use one database instant,
        // as the abandon statement's do.
        let claim_at: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await?;
        // #581: the holder's claim, timed on this process's clock. Only the
        // version watched for its whole lease is taken over.
        let mut taken: Option<ClaimVersion> = None;
        if takeover == RecoveryTakeover::Observed {
            if let Some(held) = self.watch_recovery_claim(&mut tx, block_hash).await? {
                if !held.left.is_zero() {
                    tx.commit().await?;
                    return Ok(RecoveryClaim::Refused(held.refusal()));
                }
                taken = Some(held.claim);
            }
        }
        let claimable = match takeover {
            RecoveryTakeover::Observed => {
                "(o.claim_token IS NULL OR (o.claim_token=$5 AND o.claim_renewals=$6))"
            }
            RecoveryTakeover::DatabaseClock => {
                "(o.claim_expires_at IS NULL OR o.claim_expires_at<=$5)"
            }
        };
        let query = format!(
            "UPDATE qbit_block_candidate_outbox o SET claim_token=$2,claim_instance_id=$3,claim_expires_at=clock_timestamp()+$4*interval '1 second',claim_lease_seconds=$4::integer,claim_renewals=0,attempt_count=attempt_count+1,updated_at=clock_timestamp() WHERE o.block_hash=$1 AND o.state IN {} AND {claimable} AND o.storage_version=1 AND o.candidate ?& ARRAY['payout_revision','block_hash'] AND (o.candidate ? 'bundle' OR o.candidate ? 'window') RETURNING {CLAIMED_COLUMNS}",
            CandidateState::UNFINISHED_SQL
        );
        let statement = sqlx::query(&query)
            .bind(block_hash)
            .bind(token)
            .bind(&self.instance_id)
            .bind(lease_seconds);
        let statement = match takeover {
            RecoveryTakeover::Observed => statement
                .bind(taken.as_ref().map(|claim| claim.token.clone()))
                .bind(taken.as_ref().map(|claim| claim.renewals)),
            RecoveryTakeover::DatabaseClock => statement.bind(claim_at),
        };
        let row = statement.fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            let mut refusal = diagnose_recovery_refusal(&mut tx, block_hash, claim_at).await?;
            // A claim the compare and set lost to (a renewal, or another
            // taker) is a new version: time it, so the refusal says how long
            // this command must watch it, not when the database clock thinks
            // it ends.
            if takeover == RecoveryTakeover::Observed && refusal["outcome"] == "claimed" {
                if let Some(held) = self.watch_recovery_claim(&mut tx, block_hash).await? {
                    refusal = held.refusal();
                }
            }
            tx.commit().await?;
            return Ok(RecoveryClaim::Refused(refusal));
        };
        tx.commit().await?;
        // The document is O(1) but the block digest scales with the block:
        // off the runtime, as the lane keeps it.
        let decode_token = token.to_owned();
        let decoded =
            tokio::task::spawn_blocking(move || decode_claimed_row(&row, decode_token)).await?;
        match decoded {
            Ok(claim) => Ok(RecoveryClaim::Claimed(Box::new(claim))),
            Err(error) => {
                let reason = format!("operator recovery could not authenticate the row: {error:#}");
                self.release_recovery_token(block_hash, token, &reason)
                    .await
                    .context("releasing the recovery claim of a row that failed validation")?;
                Ok(RecoveryClaim::Refused(
                    json!({"outcome": "invalid", "reason": format!("{error:#}")}),
                ))
            }
        }
    }

    /// Release this process's claim on a row whose recovery stopped, with the
    /// reason in `last_error`, leaving everything else as it is: the state
    /// (a row adopted into `reconciliation` stays there), the document, the
    /// block bytes, the window columns, the offer record and, unlike
    /// `retry_candidate`, the schedule, so a parked row stays parked. The
    /// one exception (#581): a schedule further ahead than the row's own
    /// backoff, which a backward database clock step leaves, is pulled in to
    /// that backoff. Fenced
    /// on the token: a claim that a terminal commit has already cleared, or
    /// that a later owner replaced, is not touched, and `false` says so.
    ///
    /// The row lock is `NO KEY UPDATE`, compatible with the `KEY SHARE` a
    /// landing transaction holds, so a release after a deadline never waits
    /// behind the very transaction the deadline cut short.
    pub async fn release_recovery_claim(
        &self,
        claim: &CandidateClaim,
        reason: &str,
    ) -> Result<bool> {
        self.release_recovery_token(&claim.candidate.block_hash, &claim.claim_token, reason)
            .await
    }

    pub(crate) async fn release_recovery_token(
        &self,
        block_hash: &str,
        token: &str,
        reason: &str,
    ) -> Result<bool> {
        let reason = bounded_reason(reason);
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        sqlx::query("SELECT block_hash FROM qbit_block_candidate_outbox WHERE block_hash=$1 FOR NO KEY UPDATE")
            .bind(block_hash).fetch_optional(&mut *tx).await?;
        // #581: the schedule is kept, but never further ahead than the row's
        // own backoff: a schedule written before a backward clock step would
        // otherwise wait out the step once this write's `updated_at` hides
        // the step from every claim poll. A parked row stays parked.
        let released = sqlx::query(&format!("UPDATE qbit_block_candidate_outbox SET claim_token=NULL,claim_instance_id=NULL,claim_expires_at=NULL,claim_lease_seconds=NULL,claim_renewals=0,last_error=$3,next_attempt_at=CASE WHEN next_attempt_at='infinity'::timestamptz THEN next_attempt_at ELSE LEAST(next_attempt_at,clock_timestamp()+{BACKOFF_BOUND_SQL}) END,updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state IN {}", CandidateState::UNFINISHED_SQL))
            .bind(block_hash).bind(token).bind(&reason).execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        Ok(released == 1)
    }
}

/// A claim the operator recovery command or `candidates abandon` found on
/// its row (#581), as this process times it.
struct WatchedRecoveryClaim {
    claim: ClaimVersion,
    left: std::time::Duration,
    expires_at: Option<DateTime<Utc>>,
}

impl WatchedRecoveryClaim {
    /// The `claimed` refusal, with how long the command must still watch the
    /// claim and the version it watches.
    fn refusal(&self) -> Value {
        json!({
            "outcome": "claimed",
            "claim_instance_id": self.claim.instance_id,
            "claim_expires_at": self.expires_at.map_or(Value::Null, |at| json!(at.to_rfc3339())),
            "lease_remaining_ms": u64::try_from(self.left.as_millis()).unwrap_or(u64::MAX),
            "claim_version": format!("{}#{}", self.claim.token, self.claim.renewals),
        })
    }
}

impl Ledger {
    /// Read the claim on `block_hash`, if any, and time it on this process's
    /// clock from the reply that showed it.
    async fn watch_recovery_claim(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        block_hash: &str,
    ) -> Result<Option<WatchedRecoveryClaim>> {
        let held = sqlx::query(&format!("SELECT o.claim_token,o.claim_renewals,o.claim_lease_seconds,o.claim_instance_id,o.claim_expires_at FROM qbit_block_candidate_outbox o WHERE o.block_hash=$1 AND o.state IN {} AND o.claim_token IS NOT NULL", CandidateState::UNFINISHED_SQL))
            .bind(block_hash)
            .fetch_optional(&mut **tx)
            .await?;
        let replied = tokio::time::Instant::now();
        let Some(held) = held else {
            return Ok(None);
        };
        let claim = ClaimVersion {
            key: block_hash.to_owned(),
            token: held.try_get("claim_token")?,
            renewals: held.try_get("claim_renewals")?,
            lease_seconds: held.try_get("claim_lease_seconds")?,
            instance_id: held.try_get("claim_instance_id")?,
            due: true,
        };
        self.claim_observer.watch(&claim, replied);
        let left = self
            .claim_observer
            .remaining(&claim, tokio::time::Instant::now())
            .unwrap_or_else(|| claim.lease());
        Ok(Some(WatchedRecoveryClaim {
            claim,
            left,
            expires_at: held.try_get("claim_expires_at")?,
        }))
    }
}

/// Why the recovery claim changed no row, read after it and never before it.
/// Every unfinished state is claimable here, so there is no `offered`
/// refusal, and a landed block is no refusal either: an idempotent landing
/// is exactly what reuses it.
async fn diagnose_recovery_refusal(
    tx: &mut Transaction<'_, Postgres>,
    block_hash: &str,
    claim_at: DateTime<Utc>,
) -> Result<Value> {
    let Some(facts) = refusal_facts(tx, block_hash, claim_at).await? else {
        return Ok(json!({"outcome":"missing"}));
    };
    let state = facts.state.as_str();
    Ok(match state {
        "submitted" | "abandoned" | "orphaned" => json!({"outcome":"terminal","state":state}),
        _ if facts.storage_version != 1 => json!({
            "outcome": "unsupported_storage_version",
            "storage_version": facts.storage_version,
        }),
        // Ahead of the claim, as for abandon: a claim expires by itself, and
        // a document this release cannot replay never becomes replayable by
        // waiting.
        _ if !facts.native => json!({"outcome": "legacy_candidate"}),
        // A holder whose database expiry has passed is still a holder to
        // an observed takeover (#581), which changed no row because the
        // version moved on since it was timed.
        _ if facts.claim_live || facts.claim_instance_id.is_some() => facts.claimed(),
        other => bail!(
            "candidate {block_hash} is {other} and unclaimed but the recovery claim changed no row; re-read the row before retrying"
        ),
    })
}

/// The columns a claiming statement returns, the ones [`decode_claimed_row`]
/// reads: the row's identity, document, block and window columns, and its
/// lifecycle and offer record. Shared by the two lanes and the by-hash
/// recovery claim, so a decode never meets a projection it did not expect.
const CLAIMED_COLUMNS: &str = "o.block_hash,o.storage_version,o.candidate,o.candidate_sha256,o.block_bytes,o.window_anchor_ms,o.window_prior_balances_sha256,o.window_first_share_seq,o.window_last_share_seq,o.window_share_count,o.window_snapshot_sha256,o.state,o.proof_observed_at_ms,o.offer_reserved_by,o.offered_at_ms,o.offer_outcome,o.offer_reply";

/// Revoke candidate claims (#581): end the lease of `block_hash`'s claim, or
/// of every claim with `None`, as if its holder had stopped renewing it a
/// whole lease ago. `claim_lease_seconds` becomes 0, so the next frontend to
/// read the claim takes it over at once, by compare and set on the version
/// it read, and `claim_expires_at` moves into the past so the database
/// clock's estimate agrees. The token stays: the holder may still renew or
/// write until a takeover replaces it. With `due_now` the row's retry
/// schedule is due at once as well.
///
/// The one hook the lease tests use where waiting out a real lease is not
/// deterministic. An operator may run the same statement only once the
/// holder is known to be gone.
pub async fn revoke_candidate_claims<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    block_hash: Option<&str>,
    due_now: bool,
) -> Result<u64> {
    Ok(sqlx::query("UPDATE qbit_block_candidate_outbox SET claim_lease_seconds=CASE WHEN claim_token IS NULL THEN NULL ELSE 0 END,claim_expires_at=CASE WHEN claim_expires_at IS NULL THEN NULL ELSE LEAST(claim_expires_at,clock_timestamp()-interval '1 second') END,next_attempt_at=CASE WHEN $2 THEN clock_timestamp() ELSE next_attempt_at END WHERE $1::text IS NULL OR block_hash=$1")
        .bind(block_hash)
        .bind(due_now)
        .execute(executor)
        .await?
        .rows_affected())
}

/// Whether an unclaimed row's retry schedule was written before the
/// database clock stepped back (#581). Every statement that schedules a
/// retry writes `updated_at` from the same clock, so a row whose last write
/// is later than the clock now proves the step: its deadline is due at once
/// instead of waiting out the step. A backward step therefore delays a retry
/// by less than its own backoff, never by the step; a forward step only
/// makes it due early, which paces nothing a retry needs. A parked row
/// (`infinity`) is never due.
const STEPPED_SQL: &str =
    "(o.next_attempt_at<>'infinity'::timestamptz AND o.updated_at>clock_timestamp())";

/// Whether a claimed row may be taken over once its lease is over (#581):
/// whatever its schedule, unless it is parked for the operator. A claimed
/// row's `next_attempt_at` is the one it had when it was claimed, on the
/// clock of that moment, and nothing rewrites it while the claim lasts,
/// while every renewal rewrites `updated_at`: after a backward step and one
/// renewal neither says the row is due, though the claim's holder died. The
/// lanes claim only due rows, so only a recovery claim of a row still in
/// backoff is taken over early, and its retry runs no sooner than that
/// recovery could have.
const TAKEOVER_SQL: &str = "(o.next_attempt_at<>'infinity'::timestamptz)";

/// A retry's own backoff, as the statement that scheduled it computed it
/// (`release_candidate_claim`, `release_unsent_offer`, `reconcile_candidate`):
/// `min(3600, 10 * attempt_count)` seconds for a reconciliation row,
/// `min(60, attempt_count)` for any other. A claim only raises
/// `attempt_count`, so a schedule written without a clock step is never
/// further than this ahead of the clock.
const BACKOFF_BOUND_SQL: &str = "(CASE WHEN state='reconciliation' THEN LEAST(3600,10*attempt_count) ELSE LEAST(60,attempt_count) END)*interval '1 second'";

impl Ledger {
    /// The statement every claim poll opens with (#581), in one round trip:
    /// it reschedules, as due now, every unclaimed unfinished row whose
    /// schedule `STEPPED_SQL` shows the clock stepped back over, so the
    /// dispatch probe and the claim lanes keep comparing `next_attempt_at`
    /// with the clock as they always have; and it reads every claimed
    /// unfinished row's version for the [`ClaimObserver`](super::claim_observer::ClaimObserver), with whether
    /// `TAKEOVER_SQL` lets it be taken over. Rows
    /// another transaction holds are skipped and rescheduled by a later poll.
    /// `statement_timestamp()` is stable, so its bound lets the unfinished
    /// index serve the reschedule as a range over rows still in backoff,
    /// rather than every unfinished row on every poll. Always one row: a
    /// `NULL` hash when nothing is claimed.
    pub fn claim_survey_sql() -> String {
        let unfinished = CandidateState::UNFINISHED_SQL;
        format!(
            "WITH stepped AS (SELECT o.block_hash FROM qbit_block_candidate_outbox o WHERE o.state IN {unfinished} AND o.claim_token IS NULL AND o.next_attempt_at>statement_timestamp() AND o.next_attempt_at>clock_timestamp() AND {STEPPED_SQL} FOR UPDATE SKIP LOCKED), \
             made_due AS (UPDATE qbit_block_candidate_outbox o SET next_attempt_at=clock_timestamp(),updated_at=clock_timestamp() FROM stepped WHERE o.block_hash=stepped.block_hash RETURNING o.block_hash) \
             SELECT (SELECT count(*) FROM made_due) AS made_due,o.block_hash,o.claim_token,o.claim_renewals,o.claim_lease_seconds,o.claim_instance_id,{TAKEOVER_SQL} AS due \
             FROM (SELECT 1) AS one LEFT JOIN qbit_block_candidate_outbox o ON o.claim_token IS NOT NULL AND o.state IN {unfinished} \
             ORDER BY o.block_hash"
        )
    }

    /// Run [`Ledger::claim_survey_sql`] in `tx` and hand its claims to this
    /// process's observer, timed from the instant the reply arrived.
    async fn survey_claims(&self, tx: &mut Transaction<'_, Postgres>) -> Result<Vec<ClaimVersion>> {
        let rows = sqlx::query(&Self::claim_survey_sql())
            .fetch_all(&mut **tx)
            .await?;
        let replied = tokio::time::Instant::now();
        let (made_due, claims) = super::claim_observer::decode_survey(&rows, "block_hash")?;
        if made_due > 0 {
            tracing::warn!(
                rows = made_due,
                "candidate retries were last written later than the database clock reads now, so the clock stepped back; they are due now"
            );
        }
        self.claim_observer.survey(&claims, replied);
        Ok(claims)
    }
}

/// Take over a claim this process has watched go unrenewed for its whole
/// lease: a compare and set on the version it timed, which any renewal,
/// release or other takeover since has changed. `FOR UPDATE SKIP LOCKED`
/// conflicts with the holder's `KEY SHARE` while its landing transaction is
/// open, as the lanes' selection does, so a landing is never taken over
/// mid-commit; the next poll tries again.
async fn take_over_claim(
    tx: &mut Transaction<'_, Postgres>,
    claim: &ClaimVersion,
    token: &str,
    instance_id: &str,
    lease_seconds: i64,
) -> Result<Option<PgRow>> {
    let query = format!("WITH next AS (SELECT o.block_hash FROM qbit_block_candidate_outbox o WHERE o.block_hash=$4 AND o.claim_token=$5 AND o.claim_renewals=$6 AND o.state IN {} AND {TAKEOVER_SQL} FOR UPDATE SKIP LOCKED) UPDATE qbit_block_candidate_outbox o SET claim_token=$1,claim_instance_id=$2,claim_expires_at=clock_timestamp()+$3*interval '1 second',claim_lease_seconds=$3::integer,claim_renewals=0,attempt_count=attempt_count+1,updated_at=clock_timestamp() FROM next WHERE o.block_hash=next.block_hash RETURNING {CLAIMED_COLUMNS}", CandidateState::UNFINISHED_SQL);
    Ok(sqlx::query(&query)
        .bind(token)
        .bind(instance_id)
        .bind(lease_seconds)
        .bind(&claim.key)
        .bind(&claim.token)
        .bind(claim.renewals)
        .fetch_optional(&mut **tx)
        .await?)
}

async fn claim_candidate_lane(
    tx: &mut Transaction<'_, Postgres>,
    fresh: bool,
    token: &str,
    instance_id: &str,
    lease_seconds: i64,
) -> Result<Option<PgRow>> {
    let query = format!("WITH next AS ({}) UPDATE qbit_block_candidate_outbox o SET claim_token=$1,claim_instance_id=$2,claim_expires_at=clock_timestamp()+$3*interval '1 second',claim_lease_seconds=$3::integer,claim_renewals=0,attempt_count=attempt_count+1,updated_at=clock_timestamp() FROM next WHERE o.block_hash=next.block_hash RETURNING {CLAIMED_COLUMNS}", Ledger::claim_lane_sql(fresh));
    Ok(sqlx::query(&query)
        .bind(token)
        .bind(instance_id)
        .bind(lease_seconds)
        .fetch_optional(&mut **tx)
        .await?)
}

/// Park a claimed row this server cannot decode or that failed validation:
/// release the claim, record why in `last_error`, and move `next_attempt_at`
/// past every lease expiry. The row keeps its state, its body, its block bytes,
/// its window columns and its offer record untouched, so a release that reads
/// it can pick it up by resetting `next_attempt_at`; until then it is operator
/// work, not a retry loop.
///
/// The fence is the claim's database block hash, its token and the state the
/// claim selected, compared in the one `UPDATE`: a delayed caller never parks
/// a replacement owner's claim, nor a row its own token has since advanced to
/// another unfinished state.
async fn park_candidate(
    tx: &mut Transaction<'_, Postgres>,
    block_hash: &str,
    token: &str,
    state: &str,
    reason: &str,
) -> Result<()> {
    let parked = sqlx::query(&format!("UPDATE qbit_block_candidate_outbox SET claim_token=NULL,claim_instance_id=NULL,claim_expires_at=NULL,claim_lease_seconds=NULL,claim_renewals=0,last_error=$3,next_attempt_at='infinity',updated_at=clock_timestamp() WHERE block_hash=$1 AND claim_token=$2 AND state=$4 AND state IN {}", CandidateState::UNFINISHED_SQL))
        .bind(block_hash).bind(token).bind(reason).bind(state).execute(&mut **tx).await?.rows_affected();
    ensure!(parked == 1, "candidate to park was not held by this claim");
    Ok(())
}

/// Faults a test injects into one claim, keyed by the row's block hash so
/// that tests claiming other rows in the same binary never meet them. Each
/// injected fault fires once.
#[cfg(test)]
pub(crate) mod faults {
    use anyhow::Result;
    use sqlx::PgPool;
    use std::sync::Mutex;

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum Fault {
        /// The blocking decode panics, so the executor reports a join error.
        PanicInDecode,
        /// The blocking decode fails with a transient database error.
        TransientDecodeDatabaseError,
        /// The blocking decode fails with an unclassified column error.
        UnclassifiedDecodeError,
        /// SQL run after a failed decode and before any parking: another
        /// owner or a state change arriving while the row was being decoded.
        AfterDecodeSql(String),
        /// The parking transaction fails after its `UPDATE`, before commit.
        FailBeforeParkCommit,
        /// The parking commit succeeds but its reply is reported lost.
        LoseParkCommitReply,
        /// The enqueue's window holding probe (#619) fails with an I/O
        /// error, as a connection lost mid-statement does.
        WindowProbeIoError,
    }

    static FAULTS: Mutex<Vec<(String, Fault)>> = Mutex::new(Vec::new());

    pub fn inject(block_hash: &str, fault: Fault) {
        FAULTS.lock().unwrap().push((block_hash.to_owned(), fault));
    }

    pub(in crate::ledger) fn take(
        block_hash: &str,
        wanted: impl Fn(&Fault) -> bool,
    ) -> Option<Fault> {
        let mut faults = FAULTS.lock().unwrap();
        let at = faults
            .iter()
            .position(|(hash, fault)| hash == block_hash && wanted(fault))?;
        Some(faults.remove(at).1)
    }

    pub(in crate::ledger) fn before_decode(fault: Option<Fault>) -> Result<()> {
        match fault {
            Some(Fault::PanicInDecode) => panic!("injected decode panic"),
            Some(Fault::TransientDecodeDatabaseError) => Err(sqlx::Error::PoolTimedOut.into()),
            Some(Fault::UnclassifiedDecodeError) => {
                Err(sqlx::Error::ColumnNotFound("injected unclassified decode error".into()).into())
            }
            _ => Ok(()),
        }
    }

    pub(in crate::ledger) async fn after_decode(pool: &PgPool, block_hash: &str) -> Result<()> {
        if let Some(Fault::AfterDecodeSql(sql)) = take(block_hash, |fault| {
            matches!(fault, Fault::AfterDecodeSql(_))
        }) {
            sqlx::raw_sql(&sql).execute(pool).await?;
        }
        Ok(())
    }

    pub(in crate::ledger) fn commit_reply(block_hash: &str) -> Result<(), sqlx::Error> {
        match take(block_hash, |fault| *fault == Fault::LoseParkCommitReply) {
            Some(_) => Err(sqlx::Error::Protocol(
                "injected lost parking commit reply".into(),
            )),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
use faults::Fault;

#[cfg(test)]
#[path = "candidates/capture_form_tests.rs"]
mod capture_form_tests;

#[cfg(test)]
#[path = "candidates/park_tests.rs"]
mod park_tests;

#[cfg(test)]
#[path = "candidates/storm_fault_tests.rs"]
mod storm_fault_tests;
