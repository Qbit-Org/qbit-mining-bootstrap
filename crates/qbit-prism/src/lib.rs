use qbit_pool_builder::{
    build_manifest, canonical_manifest_bytes, verify_ed25519_message, verify_signed_manifest,
    BuilderError, CoinbaseBuildRequest, ManifestSignature, ManifestSigningKey, PayoutManifest,
    PinnedFirstOutput, SignedPayoutManifest, WeightedEntitlement,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Instant;

pub const AUDIT_BUILD_PAYOUT_DERIVATION_PHASE: &str = "payout_state_derivation";
pub const AUDIT_BUILD_CTV_MANIFEST_PHASE: &str = "ctv_manifest_construction";
pub const AUDIT_BUILD_COINBASE_PHASE: &str = "coinbase_bundle_construction";
pub const AUDIT_BUILD_SIGNING_PHASE: &str = "signing_verification";

thread_local! {
    static AUDIT_BUILD_PHASE_TIMINGS: RefCell<Option<BTreeMap<&'static str, f64>>> =
        const { RefCell::new(None) };
}

/// Profile one synchronous audit build without changing its deterministic
/// inputs or output. The builder CLI uses this to export bounded phase metrics;
/// ordinary library callers pay only the phase timer checks.
pub fn profile_audit_build<T>(build: impl FnOnce() -> T) -> (T, BTreeMap<&'static str, f64>) {
    AUDIT_BUILD_PHASE_TIMINGS.with(|slot| {
        assert!(
            slot.borrow().is_none(),
            "nested audit build profiling is unsupported"
        );
        *slot.borrow_mut() = Some(BTreeMap::new());
    });
    let result = build();
    let timings = AUDIT_BUILD_PHASE_TIMINGS.with(|slot| {
        slot.borrow_mut()
            .take()
            .expect("audit build profiling state disappeared")
    });
    (result, timings)
}

fn profile_audit_build_phase<T>(phase: &'static str, build: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let result = build();
    let elapsed = started.elapsed().as_secs_f64();
    AUDIT_BUILD_PHASE_TIMINGS.with(|slot| {
        if let Some(timings) = slot.borrow_mut().as_mut() {
            *timings.entry(phase).or_default() += elapsed;
        }
    });
    result
}

fn build_profiled_signed_manifest(
    request: CoinbaseBuildRequest,
    signing_key: &ManifestSigningKey,
) -> Result<SignedPayoutManifest, PrismError> {
    let manifest =
        profile_audit_build_phase(AUDIT_BUILD_COINBASE_PHASE, || build_manifest(request))?;
    profile_audit_build_phase(AUDIT_BUILD_SIGNING_PHASE, || {
        let canonical_manifest = canonical_manifest_bytes(&manifest)?;
        Ok::<SignedPayoutManifest, BuilderError>(SignedPayoutManifest {
            signature: ManifestSignature {
                algorithm: "ed25519".to_string(),
                public_key_hex: signing_key.public_key_hex(),
                signature_hex: signing_key.sign_message_hex(&canonical_manifest),
            },
            manifest,
        })
    })
    .map_err(PrismError::from)
}

mod ctv;
pub use ctv::*;

mod broadcast;
pub use broadcast::*;

mod audit_hash;
pub use audit_hash::CanonicalAuditHashPrefix;

/// Builder-only ordered parallel serialization; verifiers stay serial.
pub mod parallel;
pub use parallel::Parallelism;

mod audit_body_ref;
pub use audit_body_ref::*;

mod settlement;

/// Payout-window fold, canonical digest, and incremental advance for the
/// --serve daemon's prepare_window request (#131 window-pipeline slice).
pub mod window;
pub use settlement::*;

/// The per-node cut of a dual-writer payout window (PRISM 3.1).
mod window_cut;
pub use window_cut::{WindowCut, WindowCutError};

pub const PRISM_WINDOW_MULTIPLIER: u128 = 8;
pub const DEFAULT_P2MR_SPEND_INPUT_BYTES: u64 = 3_680;
pub const DEFAULT_MIN_OUTPUT_FEERATE_SATS_PER_BYTE: u64 = 1;
pub const DEFAULT_MIN_OUTPUT_SAFETY_MULTIPLIER: u64 = 4;
pub const QBIT_COINBASE_MATURITY_BLOCKS: u64 = 1_000;
pub const PRISM_AUDIT_COMMITMENT_LEAF_TAG: &str = "qbit.prism.audit.commitment.v1";
pub const AUDIT_BUNDLE_SCHEMA_V1: &str = "qbit.prism.audit-bundle.v1";
pub const AUDIT_BUNDLE_SCHEMA_V1_1: &str = "qbit.prism.audit-bundle.v1.1";
/// The version of the audit-bundle builders themselves, as distinct from the
/// `schema` strings above, which the share shape chooses rather than the
/// builder logic.
///
/// A stored window reference reproduces its bundle only under the builder that
/// first built it, so a candidate and a prepared job store this value beside
/// their other inputs and a rebuild refuses a reference whose stored version
/// differs from this binary's, rather than rebuilding it with the current
/// builder.
///
/// **Bump rule: any change that alters `canonical_audit_bundle_bytes` for the
/// same inputs bumps this constant, in the same commit.** A new reward rule, a
/// new manifest field or a canonical-schema change all qualify. The golden
/// digests in `tests/audit_cli.rs` are keyed by this constant, so a new output
/// is recorded as a new entry beside the old one, never by overwriting one;
/// review then sees both. A release that bumps it ships a migration step whose
/// refusal predicate counts `state='pending'` outbox rows at the old value, and
/// the operator drains them with the old frontends first.
pub const AUDIT_BUILDER_VERSION: u16 = 1;

#[derive(Debug, thiserror::Error)]
pub enum PrismError {
    #[error("network difficulty must be positive")]
    ZeroNetworkDifficulty,
    #[error("share difficulty must be positive for share sequence {share_seq}")]
    ZeroShareDifficulty { share_seq: u64 },
    #[error("duplicate share_id in PRISM window input: {share_id}")]
    DuplicateShareId { share_id: String },
    #[error("share sequence {share_seq} is above every entry of the window cut")]
    ShareOutsideWindowCut { share_seq: u64 },
    #[error("window arithmetic overflowed")]
    WindowOverflow,
    #[error("payout policy arithmetic overflowed")]
    PayoutPolicyOverflow,
    #[error("minimum output floor must be positive")]
    InvalidMinOutputFloor,
    #[error("pool fee bps {fee_bps} exceeds 10000")]
    PoolFeeBpsTooHigh { fee_bps: u16 },
    #[error("pool-fee-first coinbase output policy requires a configured pool fee policy")]
    PoolFeeFirstRequiresPoolFee,
    #[error("no eligible shares at or before job issue time {anchor_job_issued_at_ms}")]
    EmptyWindow { anchor_job_issued_at_ms: i64 },
    #[error("duplicate carry-forward balance for recipient {recipient_id}")]
    DuplicateCarryForward { recipient_id: String },
    #[error(
        "coinbase value {coinbase_value_sats} is below minimum output floor {min_output_sats}"
    )]
    CoinbaseBelowFloor {
        coinbase_value_sats: u64,
        min_output_sats: u64,
    },
    #[error("no on-chain payout recipient remains after applying minimum output floor")]
    NoOnchainRecipients,
    #[error(
        "on-chain payouts would exceed selected candidate balances: coinbase value {coinbase_value_sats} > selected candidate balance {selected_candidate_balance_sats}"
    )]
    PayoutExceedsCandidateBalance {
        coinbase_value_sats: u64,
        selected_candidate_balance_sats: u128,
    },
    #[error("policy output for recipient {recipient_id} is below floor: {amount_sats} < {min_output_sats}")]
    PayoutBelowFloor {
        recipient_id: String,
        amount_sats: u64,
        min_output_sats: u64,
    },
    #[error("disconnect would reverse matured payout entry for block {block_hash}")]
    MaturePayoutDisconnect { block_hash: String },
    #[error("builder failed: {0}")]
    Builder(#[from] BuilderError),
    #[error("json serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("audit bundle mismatch in {artifact}")]
    AuditMismatch { artifact: &'static str },
    #[error("on-chain coinbase tx hex does not match the audit bundle")]
    AuditCoinbaseTxMismatch,
    #[error(
        "expected coinbase value {expected_coinbase_value_sats} does not match audit bundle coinbase value {actual_coinbase_value_sats}"
    )]
    ExpectedCoinbaseValueMismatch {
        expected_coinbase_value_sats: u64,
        actual_coinbase_value_sats: u64,
    },
    #[error("ledger attestation signing key must be distinct from coinbase manifest signing key")]
    LedgerAttestationKeyReuse,
    #[error("invalid CTV fanout manifest: {reason}")]
    InvalidCtvFanoutManifest { reason: String },
    #[error("invalid audit commitment: {reason}")]
    InvalidAuditCommitment { reason: String },
    #[error("cannot select a settlement mode: {reason}")]
    SettlementModeSelection { reason: String },
}

/// One accepted share as the payout pipeline sees it.
///
/// The integer field types are the declared integer widths of the Rust
/// window pipeline -- `share_seq` u64, `share_difficulty` u128,
/// `network_difficulty` u128, `template_height` u64, `ntime` u32,
/// `job_issued_at_ms`/`accepted_at_ms` i64 -- and are a deliberately
/// narrower domain than the ledger's `numeric(78,0)`/`bigint` columns and
/// the coordinator's unbounded Python integers. A value outside these widths
/// is declined by the --serve daemon as `out_of_range` and folded
/// in-process instead; see the `window` module docs for the reasoning and
/// the wire classifier.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AcceptedShare {
    pub share_seq: u64,
    pub share_id: String,
    pub miner_id: String,
    pub order_key: String,
    pub p2mr_program_hex: String,
    pub share_difficulty: u128,
    pub network_difficulty: u128,
    pub template_height: u64,
    pub job_id: String,
    pub job_issued_at_ms: i64,
    pub accepted_at_ms: i64,
    pub ntime: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credit_policy: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct FoundBlock {
    pub block_height: u64,
    pub coinbase_value_sats: u64,
    pub network_difficulty: u128,
    pub anchor_job_issued_at_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PrismWindow {
    pub anchor_job_issued_at_ms: i64,
    pub anchor_share_seq: u64,
    pub requested_window_weight: u128,
    pub counted_window_weight: u128,
    pub shares: Vec<CountedShare>,
    pub entitlements: Vec<WeightedEntitlement>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PrismRewardManifest {
    pub schema: String,
    pub block_height: u64,
    pub coinbase_value_sats: u64,
    pub network_difficulty: u128,
    pub window_multiplier: u128,
    pub requested_window_weight: u128,
    pub counted_window_weight: u128,
    pub anchor_job_issued_at_ms: i64,
    pub anchor_share_seq: u64,
    pub newest_share_seq: u64,
    pub oldest_share_seq: u64,
    /// The dual-writer window's per-node cut ([`WindowCut`]), committed with
    /// the rest of the manifest. Absent for every window without one, whose
    /// bytes are therefore exactly 3.0's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<WindowCut>,
    pub included_share_count: usize,
    pub share_slice_digest_hex: String,
    pub shares: Vec<CountedShare>,
    pub entitlements: Vec<WeightedEntitlement>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PayoutPolicy {
    pub p2mr_spend_input_bytes: u64,
    pub target_feerate_sats_per_byte: u64,
    pub safety_multiplier: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_output_sats: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_fee_policy: Option<PoolFeePolicy>,
    /// Explicit coinbase output ordering rule. Serialized only when it departs
    /// from the compatibility default so canonical artifacts keep their
    /// original bytes.
    #[serde(default, skip_serializing_if = "is_default_coinbase_output_policy")]
    pub coinbase_output_policy: CoinbaseOutputPolicy,
}

/// Coinbase output ordering policy for settlement outputs.
///
/// `Canonical` keeps the historical lexicographic
/// (order_key, recipient_id, p2mr_program_hex) ordering for every output.
/// `PoolFeeFirst` reserves one direct settlement slot for a positive pool fee,
/// keeps the fee out of CTV fanout chunks, and emits the fee output at
/// coinbase vout 0 while every other output keeps canonical ordering after it.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum CoinbaseOutputPolicy {
    #[default]
    #[serde(rename = "canonical")]
    Canonical,
    #[serde(rename = "pool-fee-first")]
    PoolFeeFirst,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PoolFeePolicy {
    pub fee_bps: u16,
    pub recipient_id: String,
    pub order_key: String,
    pub p2mr_program_hex: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CarryForwardBalance {
    pub recipient_id: String,
    pub order_key: String,
    pub p2mr_program_hex: String,
    pub balance_sats: i128,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PayoutPolicyManifest {
    pub schema: String,
    pub block_height: u64,
    pub coinbase_value_sats: u64,
    pub min_output_sats: u64,
    pub floor_formula: String,
    /// Coinbase output ordering rule this settlement was built under. Part of
    /// the audit commitment leaf, so independent verifiers and indexers can
    /// recover the intended ordering without operator-local environment
    /// configuration. Omitted (default) means canonical ordering.
    #[serde(default, skip_serializing_if = "is_default_coinbase_output_policy")]
    pub coinbase_output_policy: CoinbaseOutputPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_fee: Option<PoolFeeManifest>,
    pub accounts: Vec<PayoutPolicyAccount>,
    pub onchain_entitlements: Vec<WeightedEntitlement>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PayoutPolicyAccount {
    #[serde(default, skip_serializing_if = "is_default_account_type")]
    pub account_type: PayoutPolicyAccountType,
    pub recipient_id: String,
    pub order_key: String,
    pub p2mr_program_hex: String,
    pub gross_amount_sats: u64,
    pub prior_balance_sats: i128,
    pub candidate_balance_sats: i128,
    pub onchain_amount_sats: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub settlement_fee_sats: u64,
    pub carry_forward_balance_sats: i128,
    pub action: PayoutPolicyAction,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PoolFeeManifest {
    pub fee_bps: u16,
    /// The `fee_bps` share of the coinbase, plus the gross of any window work
    /// credited to the fee recipient's own program.
    #[serde(default)]
    pub earned_pool_fee_sats: u64,
    /// Miner value this output holds for the accounts the block did not pay:
    /// what they earned in it, less the part that paid the standing
    /// accounts' carried balances. Those accounts keep it as carry, so it is
    /// what the block added to the carried balances. It is not only dust:
    /// it includes the block's gross of an account whose balance reaches the
    /// floor when its share of the block did not (#822, #974).
    #[serde(default)]
    pub swept_dust_liability_sats: u64,
    pub amount_sats: u64,
    pub recipient_id: String,
    pub order_key: String,
    pub p2mr_program_hex: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PayoutPolicyAccountType {
    #[default]
    Miner,
    PoolFee,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PayoutPolicyAction {
    Onchain,
    Accrued,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PayoutMaturityEntry {
    pub block_hash: String,
    pub block_height: u64,
    #[serde(default, skip_serializing_if = "is_default_account_type")]
    pub account_type: PayoutPolicyAccountType,
    pub recipient_id: String,
    pub order_key: String,
    pub p2mr_program_hex: String,
    pub gross_amount_sats: u64,
    pub prior_balance_sats: i128,
    pub candidate_balance_sats: i128,
    pub onchain_amount_sats: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub settlement_fee_sats: u64,
    pub carry_forward_balance_sats: i128,
    pub action: PayoutPolicyAction,
    pub state: PayoutMaturityState,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PayoutMaturityState {
    Immature,
    Mature,
    Reversed,
}

/// A complete audit bundle: the payout window (`shares`) and everything
/// derived from it.
///
/// `Serialize` is hand-written and delegates to the private `AuditBundleRef`
/// view, the single definition of the canonical audit bytes that the borrowed
/// parts API ([`AuditBundleBody`] plus `&[AcceptedShare]`) shares. That view alone
/// decides field order and which absent optional fields are omitted, so the
/// fields below carry no serialization attributes; `#[serde(default)]` is for
/// the derived `Deserialize`, which accepts a bundle that omits them.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct AuditBundle {
    pub schema: String,
    pub shares: Vec<AcceptedShare>,
    pub found_block: FoundBlock,
    pub prior_balances: Vec<CarryForwardBalance>,
    pub payout_policy: PayoutPolicy,
    #[serde(default)]
    pub coinbase_script_sig_suffix_hex: Option<String>,
    #[serde(default)]
    pub witness_merkle_leaves_hex: Vec<String>,
    #[serde(default)]
    pub audit_commitment_leaves_hex: Vec<String>,
    #[serde(default)]
    pub audit_commitment_root_hex: Option<String>,
    pub ledger_window_attestation: LedgerWindowAttestation,
    pub reward_manifest: PrismRewardManifest,
    pub payout_policy_manifest: PayoutPolicyManifest,
    #[serde(default)]
    pub settlement_mode_decision: Option<SettlementModeDecision>,
    #[serde(default)]
    pub ctv_fanout_fee_policy: Option<FanoutFeeRatePolicy>,
    #[serde(default)]
    pub ctv_fanout_manifest_set: Option<CtvFanoutManifestSet>,
    pub signed_coinbase_manifest: SignedPayoutManifest,
}

impl Serialize for AuditBundle {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        AuditBundleRef::from_bundle(self).serialize(serializer)
    }
}

impl AuditBundle {
    /// Split the bundle into its body and its payout window. Both halves are
    /// moved out; no share is copied.
    pub fn into_parts(self) -> (AuditBundleBody, Vec<AcceptedShare>) {
        let AuditBundle {
            schema,
            shares,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        } = self;
        let body = AuditBundleBody {
            schema,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        };
        (body, shares)
    }
}

/// Every [`AuditBundle`] field except the top-level `shares` payout window.
/// It is the in-memory body of a native bundle, not the Python-era
/// `AuditBodyRef` envelope.
///
/// The parts API ([`build_audit_bundle_body`] and its siblings,
/// [`verify_audit_parts`], [`canonical_audit_bundle_bytes_from_parts`]) lets
/// a caller that owns the window keep it and lend it as `&[AcceptedShare]`
/// instead of handing a `Vec`, usually a clone, to the builder.
/// [`AuditBundleBody::into_bundle`] and [`AuditBundle::into_parts`] convert
/// between the two forms by moving the window, never copying it.
///
/// `reward_manifest` still carries its own `Vec<CountedShare>`, the counted
/// records derived from the window. A stored native audit row drops that copy
/// too and keeps only a [`PrismRewardManifestHeader`]; see
/// [`restore_reward_manifest`].
///
/// The body's own serde form is not an audit artifact. It omits `shares`, so
/// it has no canonical bytes and no published sha256. Produce those with
/// [`canonical_audit_bundle_bytes_from_parts`]. Decoding rejects unknown
/// fields, so a full bundle (which has `shares`) cannot be read as a body and
/// silently lose its window; decode it as [`AuditBundle`] and call
/// [`AuditBundle::into_parts`].
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuditBundleBody {
    pub schema: String,
    pub found_block: FoundBlock,
    pub prior_balances: Vec<CarryForwardBalance>,
    pub payout_policy: PayoutPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coinbase_script_sig_suffix_hex: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub witness_merkle_leaves_hex: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub audit_commitment_leaves_hex: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_commitment_root_hex: Option<String>,
    pub ledger_window_attestation: LedgerWindowAttestation,
    pub reward_manifest: PrismRewardManifest,
    pub payout_policy_manifest: PayoutPolicyManifest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settlement_mode_decision: Option<SettlementModeDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ctv_fanout_fee_policy: Option<FanoutFeeRatePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ctv_fanout_manifest_set: Option<CtvFanoutManifestSet>,
    pub signed_coinbase_manifest: SignedPayoutManifest,
}

impl AuditBundleBody {
    /// Assemble a bundle that owns `shares`. The window is moved in, not
    /// copied. Pass the window the body was built from; this does not check
    /// it, and [`verify_audit_bundle`] rejects a mismatched pair.
    pub fn into_bundle(self, shares: Vec<AcceptedShare>) -> AuditBundle {
        let AuditBundleBody {
            schema,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        } = self;
        AuditBundle {
            schema,
            shares,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        }
    }
}

/// Borrowed view of an audit bundle and the single definition of its
/// canonical JSON. Field order and `skip_serializing_if` rules match
/// [`AuditBundle`]'s declaration exactly. The owned bundle and
/// `(&AuditBundleBody, &[AcceptedShare])` both serialize through this view, so the
/// two forms produce identical bytes.
///
/// Never `#[serde(flatten)]` a body into this struct: flatten would move
/// `shares` out of second position and buffer through serde's `Content`,
/// which cannot carry `arbitrary_precision` `u128` values.
#[derive(Clone, Copy)]
struct AuditBundleRef<'a> {
    schema: &'a String,
    shares: &'a [AcceptedShare],
    found_block: &'a FoundBlock,
    prior_balances: &'a Vec<CarryForwardBalance>,
    payout_policy: &'a PayoutPolicy,
    coinbase_script_sig_suffix_hex: &'a Option<String>,
    witness_merkle_leaves_hex: &'a Vec<String>,
    audit_commitment_leaves_hex: &'a Vec<String>,
    audit_commitment_root_hex: &'a Option<String>,
    ledger_window_attestation: &'a LedgerWindowAttestation,
    reward_manifest: &'a PrismRewardManifest,
    payout_policy_manifest: &'a PayoutPolicyManifest,
    settlement_mode_decision: &'a Option<SettlementModeDecision>,
    ctv_fanout_fee_policy: &'a Option<FanoutFeeRatePolicy>,
    ctv_fanout_manifest_set: &'a Option<CtvFanoutManifestSet>,
    signed_coinbase_manifest: &'a SignedPayoutManifest,
}

impl<'a> AuditBundleRef<'a> {
    fn from_bundle(bundle: &'a AuditBundle) -> Self {
        let AuditBundle {
            schema,
            shares,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        } = bundle;
        Self {
            schema,
            shares,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        }
    }

    fn from_parts(body: &'a AuditBundleBody, shares: &'a [AcceptedShare]) -> Self {
        let AuditBundleBody {
            schema,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        } = body;
        Self {
            schema,
            shares,
            found_block,
            prior_balances,
            payout_policy,
            coinbase_script_sig_suffix_hex,
            witness_merkle_leaves_hex,
            audit_commitment_leaves_hex,
            audit_commitment_root_hex,
            ledger_window_attestation,
            reward_manifest,
            payout_policy_manifest,
            settlement_mode_decision,
            ctv_fanout_fee_policy,
            ctv_fanout_manifest_set,
            signed_coinbase_manifest,
        }
    }

    fn write_canonical<W: std::io::Write>(&self, writer: W) -> Result<(), serde_json::Error> {
        serde_json::to_writer(writer, self)
    }

    fn canonical_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        let mut bytes = Vec::new();
        self.write_canonical(&mut bytes)?;
        Ok(bytes)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct LedgerWindowAttestation {
    pub schema: String,
    pub block_height: u64,
    pub coinbase_value_sats: u64,
    pub anchor_job_issued_at_ms: i64,
    pub network_difficulty: u128,
    pub share_slice_digest_hex: String,
    pub prior_balances_digest_hex: String,
    pub signature: ManifestSignature,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AuditVerificationReport {
    pub schema: String,
    pub block_height: u64,
    pub coinbase_value_sats: u64,
    pub reward_manifest_sha256_hex: String,
    pub payout_policy_manifest_sha256_hex: String,
    pub prism_audit_commitment_leaf_hex: String,
    pub audit_commitment_root_hex: String,
    pub coinbase_manifest_sha256_hex: String,
    pub audit_bundle_sha256_hex: String,
    pub coinbase_txid: String,
    pub coinbase_wtxid: String,
    pub coinbase_tx_hex: String,
    pub min_output_sats: u64,
    #[serde(default, skip_serializing_if = "is_default_coinbase_output_policy")]
    pub coinbase_output_policy: CoinbaseOutputPolicy,
    pub onchain_output_count: usize,
    pub accrued_account_count: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CountedShare {
    pub share_seq: u64,
    pub share_id: String,
    pub miner_id: String,
    pub order_key: String,
    pub p2mr_program_hex: String,
    pub share_difficulty: u128,
    pub counted_difficulty: u128,
    pub job_issued_at_ms: i64,
    pub accepted_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credit_policy: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct MinerKey {
    miner_id: String,
    order_key: String,
    p2mr_program_hex: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PolicyAccountSeed {
    recipient_id: String,
    order_key: String,
    p2mr_program_hex: String,
    gross_amount_sats: u64,
    prior_balance_sats: i128,
}

impl PayoutPolicy {
    pub fn day_one_default() -> Self {
        Self {
            p2mr_spend_input_bytes: DEFAULT_P2MR_SPEND_INPUT_BYTES,
            target_feerate_sats_per_byte: DEFAULT_MIN_OUTPUT_FEERATE_SATS_PER_BYTE,
            safety_multiplier: DEFAULT_MIN_OUTPUT_SAFETY_MULTIPLIER,
            min_output_sats: None,
            pool_fee_policy: None,
            coinbase_output_policy: CoinbaseOutputPolicy::Canonical,
        }
    }

    pub fn min_output_sats(&self) -> Result<u64, PrismError> {
        if let Some(min_output_sats) = self.min_output_sats {
            if min_output_sats == 0 {
                return Err(PrismError::InvalidMinOutputFloor);
            }
            return Ok(min_output_sats);
        }
        self.p2mr_spend_input_bytes
            .checked_mul(self.target_feerate_sats_per_byte)
            .and_then(|value| value.checked_mul(self.safety_multiplier))
            .ok_or(PrismError::PayoutPolicyOverflow)
    }

    pub fn floor_formula(&self) -> String {
        if let Some(min_output_sats) = self.min_output_sats {
            return format!("configured fixed floor: {min_output_sats} sats");
        }
        format!(
            "{} bytes/input * {} sat/byte * {}x safety",
            self.p2mr_spend_input_bytes, self.target_feerate_sats_per_byte, self.safety_multiplier
        )
    }
}

pub fn compute_prism_window(
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
) -> Result<PrismWindow, PrismError> {
    compute_prism_window_in_cut(shares, found_block, None)
}

/// [`compute_prism_window`] for a window with a dual-writer `cut`: the same
/// fold, after refusing any share above the cut's highest entry
/// ([`PrismError::ShareOutsideWindowCut`]). Without a cut it is exactly
/// [`compute_prism_window`].
fn compute_prism_window_in_cut(
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
    cut: Option<&WindowCut>,
) -> Result<PrismWindow, PrismError> {
    let (eligible, requested_window_weight) = eligible_window(shares, found_block, cut)?;

    let mut remaining = requested_window_weight;
    let mut counted_shares = Vec::new();
    for share in eligible {
        if remaining == 0 {
            break;
        }
        let counted = share.share_difficulty.min(remaining);
        counted_shares.push(CountedShare {
            share_seq: share.share_seq,
            share_id: share.share_id.clone(),
            miner_id: share.miner_id.clone(),
            order_key: share.order_key.clone(),
            p2mr_program_hex: share.p2mr_program_hex.clone(),
            share_difficulty: share.share_difficulty,
            counted_difficulty: counted,
            job_issued_at_ms: share.job_issued_at_ms,
            accepted_at_ms: share.accepted_at_ms,
            credit_policy: share.credit_policy.clone(),
        });
        remaining -= counted;
    }

    if counted_shares.is_empty() {
        return Err(PrismError::EmptyWindow {
            anchor_job_issued_at_ms: found_block.anchor_job_issued_at_ms,
        });
    }
    let anchor_share_seq = counted_shares[0].share_seq;

    let counted_window_weight = counted_shares
        .iter()
        .try_fold(0_u128, |sum, share| {
            sum.checked_add(share.counted_difficulty)
        })
        .ok_or(PrismError::WindowOverflow)?;
    let entitlements = aggregate_entitlements(&counted_shares)?;

    Ok(PrismWindow {
        anchor_job_issued_at_ms: found_block.anchor_job_issued_at_ms,
        anchor_share_seq,
        requested_window_weight,
        counted_window_weight,
        shares: counted_shares,
        entitlements,
    })
}

/// Validation, eligibility and newest-first ordering, shared by the serial
/// fold and the builder's parallel fold so both take the same shares in the
/// same order.
///
/// With a dual-writer `cut`, every share must be at or below the cut's highest
/// entry. A bundle's shares carry no origin node, so this is the part of cut
/// membership a bundle alone can prove; the ledger proves the rest when the
/// block lands. Eligibility itself is unchanged: the anchor rule still decides
/// it for every share, as the builder chose the cut so that it never excludes
/// a share the cut admits (see [`WindowCut`]).
fn eligible_window<'a>(
    shares: &'a [AcceptedShare],
    found_block: &FoundBlock,
    cut: Option<&WindowCut>,
) -> Result<(Vec<&'a AcceptedShare>, u128), PrismError> {
    if found_block.network_difficulty == 0 {
        return Err(PrismError::ZeroNetworkDifficulty);
    }
    let top = cut.map(WindowCut::top);
    let mut seen_share_ids = HashSet::with_capacity(shares.len());
    let mut eligible = Vec::with_capacity(shares.len());
    for share in shares {
        if share.share_difficulty == 0 {
            return Err(PrismError::ZeroShareDifficulty {
                share_seq: share.share_seq,
            });
        }
        if let Some(top) = top {
            if top.is_none_or(|top| share.share_seq > top) {
                return Err(PrismError::ShareOutsideWindowCut {
                    share_seq: share.share_seq,
                });
            }
        }
        if !seen_share_ids.insert(share.share_id.as_str()) {
            return Err(PrismError::DuplicateShareId {
                share_id: share.share_id.clone(),
            });
        }
        if share.job_issued_at_ms <= found_block.anchor_job_issued_at_ms
            && share.accepted_at_ms <= found_block.anchor_job_issued_at_ms
        {
            eligible.push(share);
        }
    }

    let requested_window_weight = found_block
        .network_difficulty
        .checked_mul(PRISM_WINDOW_MULTIPLIER)
        .ok_or(PrismError::WindowOverflow)?;
    // Production ledger snapshots are emitted in strictly ascending share
    // sequence. Reverse that common case in O(n), while retaining the stable
    // sort (and therefore byte-for-byte behavior) for arbitrary API callers.
    if eligible
        .windows(2)
        .all(|pair| pair[0].share_seq < pair[1].share_seq)
    {
        eligible.reverse();
    } else if !eligible
        .windows(2)
        .all(|pair| pair[0].share_seq > pair[1].share_seq)
    {
        eligible.sort_by_key(|share| std::cmp::Reverse(share.share_seq));
    }
    Ok((eligible, requested_window_weight))
}

/// The builder's fold: the `PrismWindow` of [`compute_prism_window`] and the
/// [`share_slice_digest_hex`] of its shares, with the counted shares
/// constructed on worker threads in chunk order while this thread streams
/// the slice digest over each finished chunk and merges its entitlement
/// weights. The counted difficulties are decided serially first, so every
/// chunk is a pure function of the ordered eligible shares.
fn compute_prism_window_parallel(
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
    cut: Option<&WindowCut>,
    parallelism: Parallelism,
) -> Result<(PrismWindow, String), PrismError> {
    let (eligible, requested_window_weight) = eligible_window(shares, found_block, cut)?;
    let mut remaining = requested_window_weight;
    let mut counted = Vec::with_capacity(eligible.len());
    for share in &eligible {
        if remaining == 0 {
            break;
        }
        let taken = share.share_difficulty.min(remaining);
        counted.push(taken);
        remaining -= taken;
    }
    if counted.is_empty() {
        return Err(PrismError::EmptyWindow {
            anchor_job_issued_at_ms: found_block.anchor_job_issued_at_ms,
        });
    }
    let counted_window_weight = counted
        .iter()
        .try_fold(0_u128, |sum, taken| sum.checked_add(*taken))
        .ok_or(PrismError::WindowOverflow)?;
    let taken = &eligible[..counted.len()];
    let anchor_share_seq = taken[0].share_seq;
    let chunk_len = parallelism.chunk_len().min(taken.len());
    let chunks = taken.len().div_ceil(chunk_len);
    let mut counted_shares = Vec::with_capacity(taken.len());
    let mut weights: BTreeMap<(&str, &str, &str), u128> = BTreeMap::new();
    // Workers build the counted shares, their slice-digest bytes and their
    // entitlement partial sums per chunk; this thread appends and merges in
    // order and hands each chunk's digest bytes to the digest thread.
    let pool = parallel::BufferPool::new();
    let digest = std::thread::scope(|scope| {
        let (send, hasher) = parallel::spawn_hasher(scope, &pool, 4);
        let folded = parallel::ordered_chunks(
            chunks,
            parallelism.workers(),
            |index| {
                let range = index * chunk_len..((index + 1) * chunk_len).min(taken.len());
                let mut chunk = Vec::with_capacity(range.len());
                let mut digest_bytes = pool.take();
                let mut chunk_weights: BTreeMap<(&str, &str, &str), u128> = BTreeMap::new();
                for (share, credited) in taken[range.clone()].iter().zip(&counted[range]) {
                    chunk.push(CountedShare {
                        share_seq: share.share_seq,
                        share_id: share.share_id.clone(),
                        miner_id: share.miner_id.clone(),
                        order_key: share.order_key.clone(),
                        p2mr_program_hex: share.p2mr_program_hex.clone(),
                        share_difficulty: share.share_difficulty,
                        counted_difficulty: *credited,
                        job_issued_at_ms: share.job_issued_at_ms,
                        accepted_at_ms: share.accepted_at_ms,
                        credit_policy: share.credit_policy.clone(),
                    });
                    update_slice_digest(&mut digest_bytes, chunk.last().expect("just pushed"));
                    let weight = chunk_weights
                        .entry((
                            share.miner_id.as_str(),
                            share.order_key.as_str(),
                            share.p2mr_program_hex.as_str(),
                        ))
                        .or_insert(0);
                    *weight = weight
                        .checked_add(*credited)
                        .ok_or(PrismError::WindowOverflow)?;
                }
                Ok((chunk, digest_bytes, chunk_weights))
            },
            |_, (chunk, digest_bytes, chunk_weights)| {
                send.send(digest_bytes)
                    .map_err(|_| PrismError::Json(parallel::stopped("share slice digest")))?;
                counted_shares.extend(chunk);
                for (key, weight) in chunk_weights {
                    let total = weights.entry(key).or_insert(0);
                    *total = total
                        .checked_add(weight)
                        .ok_or(PrismError::WindowOverflow)?;
                }
                Ok::<(), PrismError>(())
            },
        );
        drop(send);
        let hasher = hasher.join().expect("share slice digest thread");
        folded.map(|()| hasher)
    })?;
    let entitlements = weights
        .into_iter()
        .map(
            |((miner_id, order_key, p2mr_program_hex), weight)| WeightedEntitlement {
                recipient_id: miner_id.to_owned(),
                order_key: order_key.to_owned(),
                p2mr_program_hex: p2mr_program_hex.to_owned(),
                weight,
            },
        )
        .collect();
    Ok((
        PrismWindow {
            anchor_job_issued_at_ms: found_block.anchor_job_issued_at_ms,
            anchor_share_seq,
            requested_window_weight,
            counted_window_weight,
            shares: counted_shares,
            entitlements,
        },
        hex::encode(digest.finalize()),
    ))
}

/// [`build_prism_reward_manifest_with_cut`] for the builder: serial
/// parallelism is that function; anything wider folds through
/// [`compute_prism_window_parallel`] and produces the identical manifest.
fn build_prism_reward_manifest_parallel(
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
    cut: Option<WindowCut>,
    parallelism: Parallelism,
) -> Result<PrismRewardManifest, PrismError> {
    if parallelism.is_serial() {
        return build_prism_reward_manifest_with_cut(shares, found_block, cut);
    }
    let (window, share_slice_digest_hex) =
        compute_prism_window_parallel(shares, found_block, cut.as_ref(), parallelism)?;
    let newest_share_seq = window.shares[0].share_seq;
    let oldest_share_seq = window
        .shares
        .last()
        .expect("non-empty PRISM windows have a last share")
        .share_seq;
    Ok(PrismRewardManifest {
        schema: "qbit.prism.reward-manifest.v1".to_string(),
        block_height: found_block.block_height,
        coinbase_value_sats: found_block.coinbase_value_sats,
        network_difficulty: found_block.network_difficulty,
        window_multiplier: PRISM_WINDOW_MULTIPLIER,
        requested_window_weight: window.requested_window_weight,
        counted_window_weight: window.counted_window_weight,
        anchor_job_issued_at_ms: window.anchor_job_issued_at_ms,
        anchor_share_seq: window.anchor_share_seq,
        newest_share_seq,
        oldest_share_seq,
        cut,
        included_share_count: window.shares.len(),
        share_slice_digest_hex,
        shares: window.shares,
        entitlements: window.entitlements,
    })
}

/// Write exactly `serde_json::to_writer(writer, manifest)`: the derived
/// field order, with the `shares` array's bytes produced in ordered chunks.
pub(crate) fn write_reward_manifest<W: std::io::Write>(
    writer: &mut W,
    manifest: &PrismRewardManifest,
    parallelism: Parallelism,
) -> Result<(), serde_json::Error> {
    if parallelism.is_serial() {
        return serde_json::to_writer(writer, manifest);
    }
    manifest.serialize(parallel::StructSplice::object(writer, "shares", |writer| {
        parallel::write_array(writer, &manifest.shares, parallelism)
    }))
}

/// `sha256(canonical_reward_manifest_bytes(manifest))` without materializing
/// the bytes: the builder's input to the commitment leaf and, with CTV
/// settlement, to every fan-out precommitment.
fn reward_manifest_sha256(
    manifest: &PrismRewardManifest,
    parallelism: Parallelism,
) -> Result<[u8; 32], serde_json::Error> {
    let mut writer = audit_hash::DigestWriter(Sha256::new());
    write_reward_manifest(&mut writer, manifest, parallelism)?;
    Ok(writer.0.finalize().into())
}

pub fn build_prism_reward_manifest(
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
) -> Result<PrismRewardManifest, PrismError> {
    build_prism_reward_manifest_with_cut(shares, found_block, None)
}

/// [`build_prism_reward_manifest`] for a window with a dual-writer `cut`,
/// which the manifest records and so commits. Every share must be at or below
/// the cut's highest entry ([`PrismError::ShareOutsideWindowCut`]). With
/// `None` it is exactly [`build_prism_reward_manifest`], byte for byte.
pub fn build_prism_reward_manifest_with_cut(
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
    cut: Option<WindowCut>,
) -> Result<PrismRewardManifest, PrismError> {
    let window = compute_prism_window_in_cut(shares, found_block, cut.as_ref())?;
    let newest_share_seq = window.shares[0].share_seq;
    let oldest_share_seq = window
        .shares
        .last()
        .expect("non-empty PRISM windows have a last share")
        .share_seq;
    Ok(PrismRewardManifest {
        schema: "qbit.prism.reward-manifest.v1".to_string(),
        block_height: found_block.block_height,
        coinbase_value_sats: found_block.coinbase_value_sats,
        network_difficulty: found_block.network_difficulty,
        window_multiplier: PRISM_WINDOW_MULTIPLIER,
        requested_window_weight: window.requested_window_weight,
        counted_window_weight: window.counted_window_weight,
        anchor_job_issued_at_ms: window.anchor_job_issued_at_ms,
        anchor_share_seq: window.anchor_share_seq,
        newest_share_seq,
        oldest_share_seq,
        cut,
        included_share_count: window.shares.len(),
        share_slice_digest_hex: share_slice_digest_hex(&window.shares),
        shares: window.shares,
        entitlements: window.entitlements,
    })
}

pub fn canonical_reward_manifest_bytes(
    manifest: &PrismRewardManifest,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(manifest)
}

pub fn canonical_payout_policy_manifest_bytes(
    manifest: &PayoutPolicyManifest,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(manifest)
}

pub fn canonical_audit_bundle_bytes(bundle: &AuditBundle) -> Result<Vec<u8>, serde_json::Error> {
    AuditBundleRef::from_bundle(bundle).canonical_bytes()
}

/// Canonical audit bundle bytes for `body` with `shares` as its window. The
/// bytes are identical to [`canonical_audit_bundle_bytes`] of
/// `body.into_bundle(shares)`, and so is their sha256, but no bundle is
/// assembled: the caller keeps ownership of the window and no copy of it is
/// made outside the returned bytes.
pub fn canonical_audit_bundle_bytes_from_parts(
    body: &AuditBundleBody,
    shares: &[AcceptedShare],
) -> Result<Vec<u8>, serde_json::Error> {
    AuditBundleRef::from_parts(body, shares).canonical_bytes()
}

/// Streaming form of [`canonical_audit_bundle_bytes_from_parts`]: writes the
/// same bytes to `writer` without buffering them. The caller keeps ownership
/// of the window and no copy of it is made.
pub fn write_canonical_audit_bundle_from_parts<W: std::io::Write>(
    writer: W,
    body: &AuditBundleBody,
    shares: &[AcceptedShare],
) -> Result<(), serde_json::Error> {
    AuditBundleRef::from_parts(body, shares).write_canonical(writer)
}

/// Every [`PrismRewardManifest`] field except `shares`, in the same
/// declaration order and with the same serde attributes. This is what a
/// normalized native audit row stores under `reward_manifest`: the counted
/// window is a pure fold over `(shares, found_block)`, so the row keeps only
/// the header and [`restore_reward_manifest`] rebuilds the window on read.
///
/// The serde form is not an audit artifact and has no canonical bytes.
/// Decoding rejects unknown fields, so a full manifest (which has `shares`)
/// cannot be read as a header and silently lose its window; a stored body
/// that still carries `reward_manifest.shares` is decoded as
/// [`PrismRewardManifest`] instead.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PrismRewardManifestHeader {
    pub schema: String,
    pub block_height: u64,
    pub coinbase_value_sats: u64,
    pub network_difficulty: u128,
    pub window_multiplier: u128,
    pub requested_window_weight: u128,
    pub counted_window_weight: u128,
    pub anchor_job_issued_at_ms: i64,
    pub anchor_share_seq: u64,
    pub newest_share_seq: u64,
    pub oldest_share_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<WindowCut>,
    pub included_share_count: usize,
    pub share_slice_digest_hex: String,
    pub entitlements: Vec<WeightedEntitlement>,
}

impl PrismRewardManifest {
    /// Split the manifest into its header and its counted window. The window
    /// is moved out, never copied.
    pub fn into_parts(self) -> (PrismRewardManifestHeader, Vec<CountedShare>) {
        let PrismRewardManifest {
            schema,
            block_height,
            coinbase_value_sats,
            network_difficulty,
            window_multiplier,
            requested_window_weight,
            counted_window_weight,
            anchor_job_issued_at_ms,
            anchor_share_seq,
            newest_share_seq,
            oldest_share_seq,
            cut,
            included_share_count,
            share_slice_digest_hex,
            shares,
            entitlements,
        } = self;
        (
            PrismRewardManifestHeader {
                schema,
                block_height,
                coinbase_value_sats,
                network_difficulty,
                window_multiplier,
                requested_window_weight,
                counted_window_weight,
                anchor_job_issued_at_ms,
                anchor_share_seq,
                newest_share_seq,
                oldest_share_seq,
                cut,
                included_share_count,
                share_slice_digest_hex,
                entitlements,
            },
            shares,
        )
    }
}

impl PrismRewardManifestHeader {
    /// Reassemble a manifest around `shares`. The window is moved in, not
    /// copied, and not checked: pair a header only with the window
    /// [`restore_reward_manifest`] rebuilt for it, or with the window
    /// [`PrismRewardManifest::into_parts`] split off it.
    pub fn into_manifest(self, shares: Vec<CountedShare>) -> PrismRewardManifest {
        let PrismRewardManifestHeader {
            schema,
            block_height,
            coinbase_value_sats,
            network_difficulty,
            window_multiplier,
            requested_window_weight,
            counted_window_weight,
            anchor_job_issued_at_ms,
            anchor_share_seq,
            newest_share_seq,
            oldest_share_seq,
            cut,
            included_share_count,
            share_slice_digest_hex,
            entitlements,
        } = self;
        PrismRewardManifest {
            schema,
            block_height,
            coinbase_value_sats,
            network_difficulty,
            window_multiplier,
            requested_window_weight,
            counted_window_weight,
            anchor_job_issued_at_ms,
            anchor_share_seq,
            newest_share_seq,
            oldest_share_seq,
            cut,
            included_share_count,
            share_slice_digest_hex,
            shares,
            entitlements,
        }
    }
}

/// Rebuild the counted-share window [`build_prism_reward_manifest`] folded
/// out of `shares`, and prove the rebuilt header is identical to `header`.
///
/// The fold is deterministic, so a header that matches field for field,
/// `share_slice_digest_hex` and `counted_window_weight` included, can only
/// have come from this window. A header that differs is refused as
/// [`PrismError::AuditMismatch`] in `reward_manifest`, the same error
/// [`verify_audit_bundle`] raises for a bundle whose manifest does not match
/// its shares. There is no way to obtain the rebuilt window without this
/// check: the fold's own output is returned only once the header has matched.
///
/// A header with a dual-writer cut is rebuilt under that cut, so every share
/// must fit it. The cut itself is taken from the header: whether it is the cut
/// the block committed to is proved by the caller's check of the canonical
/// bundle digest, which covers it, as it covers every other header field.
pub fn restore_reward_manifest(
    header: PrismRewardManifestHeader,
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
) -> Result<PrismRewardManifest, PrismError> {
    let (rebuilt, window) =
        build_prism_reward_manifest_with_cut(shares, found_block, header.cut)?.into_parts();
    if rebuilt != header {
        return Err(PrismError::AuditMismatch {
            artifact: "reward_manifest",
        });
    }
    Ok(rebuilt.into_manifest(window))
}

pub fn prism_audit_commitment_leaf_hex(
    reward_manifest: &PrismRewardManifest,
    payout_policy_manifest: &PayoutPolicyManifest,
) -> Result<String, PrismError> {
    let mut reward_writer = audit_hash::DigestWriter(Sha256::new());
    serde_json::to_writer(&mut reward_writer, reward_manifest)?;
    let reward_manifest_hash = reward_writer.0.finalize();
    let payout_policy_manifest_hash = Sha256::digest(canonical_payout_policy_manifest_bytes(
        payout_policy_manifest,
    )?);
    Ok(commitment_leaf_hex(
        &reward_manifest_hash,
        &payout_policy_manifest_hash,
    ))
}

/// The leaf over both manifests' canonical sha256 digests: one recipe for
/// the serial verifier above and the builder, which supplies the reward
/// digest from [`reward_manifest_sha256`].
fn commitment_leaf_hex(reward_manifest_hash: &[u8], payout_policy_manifest_hash: &[u8]) -> String {
    let mut payload = Vec::with_capacity(PRISM_AUDIT_COMMITMENT_LEAF_TAG.len() + 64);
    payload.extend_from_slice(PRISM_AUDIT_COMMITMENT_LEAF_TAG.as_bytes());
    payload.extend_from_slice(reward_manifest_hash);
    payload.extend_from_slice(payout_policy_manifest_hash);
    sha256_hex(&payload)
}

pub fn audit_commitment_root_hex(commitment_leaves_hex: &[String]) -> Result<String, PrismError> {
    let leaves = parse_audit_commitment_leaves(commitment_leaves_hex)?;
    Ok(hex::encode(merkle_root(leaves)))
}

fn parse_audit_commitment_leaves(
    commitment_leaves_hex: &[String],
) -> Result<Vec<[u8; 32]>, PrismError> {
    if commitment_leaves_hex.is_empty() {
        return Err(PrismError::InvalidAuditCommitment {
            reason: "at least one commitment leaf is required".to_string(),
        });
    }
    commitment_leaves_hex
        .iter()
        .enumerate()
        .map(|(index, raw)| parse_audit_commitment_leaf(raw, index))
        .collect()
}

fn parse_audit_commitment_leaf(raw: &str, index: usize) -> Result<[u8; 32], PrismError> {
    let decoded = hex::decode(raw).map_err(|error| PrismError::InvalidAuditCommitment {
        reason: format!("commitment leaf {index} is not hex: {error}"),
    })?;
    if decoded.len() != 32 {
        return Err(PrismError::InvalidAuditCommitment {
            reason: format!(
                "commitment leaf {index} must be 32 bytes, got {}",
                decoded.len()
            ),
        });
    }
    let mut leaf = [0_u8; 32];
    leaf.copy_from_slice(&decoded);
    Ok(leaf)
}

fn merkle_root(mut hashes: Vec<[u8; 32]>) -> [u8; 32] {
    debug_assert!(!hashes.is_empty());
    while hashes.len() > 1 {
        let mut next = Vec::with_capacity(hashes.len().div_ceil(2));
        for pair in hashes.chunks(2) {
            let left = pair[0];
            let right = if pair.len() == 2 { pair[1] } else { pair[0] };
            next.push(hash256_pair(&left, &right));
        }
        hashes = next;
    }
    hashes[0]
}

fn hash256_pair(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut payload = [0_u8; 64];
    payload[..32].copy_from_slice(left);
    payload[32..].copy_from_slice(right);
    hash256(&payload)
}

fn hash256(bytes: &[u8]) -> [u8; 32] {
    let first = Sha256::digest(bytes);
    let second = Sha256::digest(first);
    let mut out = [0_u8; 32];
    out.copy_from_slice(&second);
    out
}

pub fn build_prism_coinbase_request(
    shares: &[AcceptedShare],
    found_block: &FoundBlock,
) -> Result<(CoinbaseBuildRequest, PrismWindow), PrismError> {
    let window = compute_prism_window(shares, found_block)?;
    let request = CoinbaseBuildRequest {
        block_height: found_block.block_height,
        coinbase_value_sats: found_block.coinbase_value_sats,
        entitlements: window.entitlements.clone(),
        witness_nonce_hex: None,
        witness_merkle_leaves_hex: Vec::new(),
        coinbase_script_sig_suffix_hex: None,
        pinned_first_output: None,
    };
    Ok((request, window))
}

/// Settles one block: what each payout program is paid in its coinbase and
/// what it carries to the next block.
///
/// The pool fee takes `fee_bps` of the coinbase and the gross of any window
/// work on its own program. What is left, the miner value, is split over the
/// other programs by window weight: each one's gross. An account's balance
/// is what it carried in plus that gross.
///
/// Who is paid, as the pool operator settled it on 2026-12-23 (#974):
///
/// 1. The accounts whose balance reaches the floor stand. None does when the
///    miner value itself is below the floor, as work on the fee program can
///    leave it.
/// 2. While the standing balances together hold at least the miner value,
///    it is prorated over them by balance. If every share reaches the
///    floor, each standing account is paid its share, which is never more
///    than its balance, and nothing is swept. Otherwise every account whose
///    share is below the floor stops standing and this step runs again. A
///    share only grows as accounts leave, except by the one sat a remainder
///    hands out, so a later round drops only an account that stood on such
///    a sat.
/// 3. Otherwise the block falls short: the standing balances hold less than
///    the miner value, or no account stands. Each standing account is paid
///    its whole balance, and the pool fee output takes the rest of the miner
///    value (`swept_dust_liability_sats`). Where step 2 dropped an account
///    first, a standing account's balance is at least the share it was last
///    prorated, and more unless a remainder sat brought that share up to
///    the balance. Where the balances fell short at once, nothing was
///    prorated: a share of the whole miner value would exceed the balance.
///
/// An account that is not paid, because its balance is below the floor or
/// because step 2 dropped it, keeps its whole balance as carry, this block's
/// gross included. So in every block that builds, the outputs sum to the
/// coinbase value, no miner output is below the floor, no account is paid
/// more than its balance, and the carried balances grow by exactly what was
/// swept.
///
/// Step 3 needs a pool fee, at any rate: at 0 bps its output holds the swept
/// value alone. With no fee policy nothing can take the rest and the block
/// is refused, with `NoOnchainRecipients` when no account stands and
/// `PayoutExceedsCandidateBalance` otherwise. Before the settlement a
/// shortfall that step 2 produced was refused the same way beside a pool fee
/// too, unless work on the fee program was in the window (#822), and a
/// verifier from before it still refuses such a block's bundle so.
pub fn apply_payout_policy(
    reward_manifest: &PrismRewardManifest,
    prior_balances: &[CarryForwardBalance],
    policy: &PayoutPolicy,
) -> Result<PayoutPolicyManifest, PrismError> {
    let min_output_sats = policy.min_output_sats()?;
    let mut pool_fee = pool_fee_manifest(reward_manifest.coinbase_value_sats, policy)?;
    // A configured zero-bps fee stays valid (its output only appears when dust
    // sweeps or window work on the fee program make it positive); a missing
    // fee policy must fail instead of committing pool-fee-first on an artifact
    // that cannot honor it.
    if policy.coinbase_output_policy == CoinbaseOutputPolicy::PoolFeeFirst && pool_fee.is_none() {
        return Err(PrismError::PoolFeeFirstRequiresPoolFee);
    }
    let fee_amount_sats = pool_fee
        .as_ref()
        .map(|manifest| manifest.amount_sats)
        .unwrap_or(0);
    let miner_reward_value_sats = reward_manifest
        .coinbase_value_sats
        .checked_sub(fee_amount_sats)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    if miner_reward_value_sats < min_output_sats {
        return Err(PrismError::CoinbaseBelowFloor {
            coinbase_value_sats: miner_reward_value_sats,
            min_output_sats,
        });
    }

    let settlement_entitlements =
        aggregate_entitlements_by_payout_program(&reward_manifest.entitlements)?;
    let gross_amounts =
        allocate_weighted_amounts(miner_reward_value_sats, &settlement_entitlements)?;
    let prior_by_program = carry_forward_by_payout_program(prior_balances)?;
    // Work credited to the pool fee's own program is the fee recipient's
    // income: its gross joins the fee output rather than opening a second
    // account for one payout script, and a carry that program accrued before
    // it became the fee recipient is held as it stands. Every audit bundle
    // publishes the fee program and a miner may name it, so it is settled
    // here instead of failing each build while its work is in the window.
    let fee_key = pool_fee
        .as_ref()
        .map(|pool_fee| payout_program_key(&pool_fee.p2mr_program_hex));
    let is_fee_program = |p2mr_program_hex: &str| {
        fee_key
            .as_deref()
            .is_some_and(|fee_key| fee_key == payout_program_key(p2mr_program_hex))
    };
    let (fee_program_gross, gross_amounts): (Vec<_>, Vec<_>) = gross_amounts
        .into_iter()
        .partition(|(entitlement, _)| is_fee_program(&entitlement.p2mr_program_hex));
    let fee_program_gross_sats =
        fee_program_gross
            .iter()
            .try_fold(0_u64, |sum, (_entitlement, gross_amount_sats)| {
                sum.checked_add(*gross_amount_sats)
                    .ok_or(PrismError::PayoutPolicyOverflow)
            })?;
    add_fee_program_gross_to_pool_fee(&mut pool_fee, fee_program_gross_sats)?;
    let miner_payout_value_sats = miner_reward_value_sats
        .checked_sub(fee_program_gross_sats)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    let mut seen_accounts = BTreeSet::new();
    let mut account_seeds = gross_amounts
        .into_iter()
        .map(|(entitlement, gross_amount_sats)| {
            let key = payout_program_key(&entitlement.p2mr_program_hex);
            seen_accounts.insert(key.clone());
            let prior_balance_sats = prior_by_program
                .get(&key)
                .map(|balance| balance.balance_sats)
                .unwrap_or(0);
            Ok(PolicyAccountSeed {
                recipient_id: entitlement.recipient_id,
                order_key: entitlement.order_key,
                p2mr_program_hex: entitlement.p2mr_program_hex,
                gross_amount_sats,
                prior_balance_sats,
            })
        })
        .collect::<Result<Vec<_>, PrismError>>()?;

    for balance in prior_by_program.values() {
        let key = payout_program_key(&balance.p2mr_program_hex);
        if seen_accounts.contains(&key) || is_fee_program(&balance.p2mr_program_hex) {
            continue;
        }
        account_seeds.push(PolicyAccountSeed {
            recipient_id: balance.recipient_id.clone(),
            order_key: balance.order_key.clone(),
            p2mr_program_hex: balance.p2mr_program_hex.clone(),
            gross_amount_sats: 0,
            prior_balance_sats: balance.balance_sats,
        });
        seen_accounts.insert(key);
    }

    let mut accounts = account_seeds
        .into_iter()
        .map(|seed| {
            let candidate_balance_sats = seed
                .prior_balance_sats
                .checked_add(i128::from(seed.gross_amount_sats))
                .ok_or(PrismError::PayoutPolicyOverflow)?;
            Ok(PayoutPolicyAccount {
                account_type: PayoutPolicyAccountType::Miner,
                recipient_id: seed.recipient_id,
                order_key: seed.order_key,
                p2mr_program_hex: seed.p2mr_program_hex,
                gross_amount_sats: seed.gross_amount_sats,
                prior_balance_sats: seed.prior_balance_sats,
                candidate_balance_sats,
                onchain_amount_sats: 0,
                settlement_fee_sats: 0,
                carry_forward_balance_sats: candidate_balance_sats,
                action: PayoutPolicyAction::Accrued,
            })
        })
        .collect::<Result<Vec<_>, PrismError>>()?;

    // The miner value is at least the floor (checked above) until work on the
    // fee program takes its share. Below the floor no miner output can be
    // emitted, so no account stands.
    let selection = if miner_payout_value_sats < min_output_sats {
        OnchainSelection::Short(Vec::new())
    } else {
        select_onchain_accounts(&accounts, miner_payout_value_sats, min_output_sats)?
    };
    let onchain_amounts = match selection {
        // The shortfall, settled when a pool fee output can take the rest
        // (#974) and refused otherwise.
        OnchainSelection::Short(standing) if pool_fee.is_some() => {
            pay_in_full_and_sweep(&accounts, standing, miner_payout_value_sats, &mut pool_fee)?
        }
        selection => {
            let emitted_indices = selection.covering(&accounts, miner_payout_value_sats)?;
            let policy_weights = emitted_indices
                .iter()
                .map(|index| WeightedEntitlement {
                    recipient_id: accounts[*index].recipient_id.clone(),
                    order_key: accounts[*index].order_key.clone(),
                    p2mr_program_hex: accounts[*index].p2mr_program_hex.clone(),
                    weight: accounts[*index].candidate_balance_sats as u128,
                })
                .collect::<Vec<_>>();
            allocate_weighted_amounts(miner_payout_value_sats, &policy_weights)?
        }
    };

    for (entitlement, amount_sats) in onchain_amounts {
        if amount_sats < min_output_sats {
            return Err(PrismError::PayoutBelowFloor {
                recipient_id: entitlement.recipient_id,
                amount_sats,
                min_output_sats,
            });
        }
        let account = accounts
            .iter_mut()
            .find(|account| {
                account.recipient_id == entitlement.recipient_id
                    && account.order_key == entitlement.order_key
                    && account.p2mr_program_hex == entitlement.p2mr_program_hex
            })
            .expect("selected on-chain account must exist");
        if i128::from(amount_sats) > account.candidate_balance_sats {
            return Err(PrismError::PayoutExceedsCandidateBalance {
                coinbase_value_sats: reward_manifest.coinbase_value_sats,
                selected_candidate_balance_sats: u128::try_from(account.candidate_balance_sats)
                    .map_err(|_| PrismError::PayoutPolicyOverflow)?,
            });
        }
        account.onchain_amount_sats = amount_sats;
        account.carry_forward_balance_sats = account
            .candidate_balance_sats
            .checked_sub(i128::from(amount_sats))
            .ok_or(PrismError::PayoutPolicyOverflow)?;
        account.action = PayoutPolicyAction::Onchain;
    }

    if let Some(pool_fee) = &pool_fee {
        accounts.push(PayoutPolicyAccount {
            account_type: PayoutPolicyAccountType::PoolFee,
            recipient_id: pool_fee.recipient_id.clone(),
            order_key: pool_fee.order_key.clone(),
            p2mr_program_hex: pool_fee.p2mr_program_hex.clone(),
            gross_amount_sats: pool_fee.amount_sats,
            prior_balance_sats: 0,
            candidate_balance_sats: i128::from(pool_fee.amount_sats),
            onchain_amount_sats: pool_fee.amount_sats,
            settlement_fee_sats: 0,
            carry_forward_balance_sats: 0,
            action: PayoutPolicyAction::Onchain,
        });
    }

    let onchain_entitlements = accounts
        .iter()
        .filter(|account| account.onchain_amount_sats > 0)
        .map(|account| WeightedEntitlement {
            recipient_id: account.recipient_id.clone(),
            order_key: account.order_key.clone(),
            p2mr_program_hex: account.p2mr_program_hex.clone(),
            weight: u128::from(account.onchain_amount_sats),
        })
        .collect::<Vec<_>>();
    let onchain_sum = onchain_entitlements
        .iter()
        .try_fold(0_u64, |sum, entitlement| {
            sum.checked_add(
                u64::try_from(entitlement.weight).map_err(|_| PrismError::PayoutPolicyOverflow)?,
            )
            .ok_or(PrismError::PayoutPolicyOverflow)
        })?;
    if onchain_sum != reward_manifest.coinbase_value_sats {
        return Err(PrismError::PayoutPolicyOverflow);
    }

    accounts.sort_by(|left, right| {
        left.order_key
            .cmp(&right.order_key)
            .then_with(|| left.recipient_id.cmp(&right.recipient_id))
            .then_with(|| left.p2mr_program_hex.cmp(&right.p2mr_program_hex))
    });

    Ok(PayoutPolicyManifest {
        schema: "qbit.prism.payout-policy.v1".to_string(),
        block_height: reward_manifest.block_height,
        coinbase_value_sats: reward_manifest.coinbase_value_sats,
        min_output_sats,
        floor_formula: policy.floor_formula(),
        coinbase_output_policy: policy.coinbase_output_policy,
        pool_fee,
        accounts,
        onchain_entitlements,
    })
}

/// The pool-fee manifest entry that must occupy coinbase vout 0, when the
/// committed coinbase output policy demands one. Returns `None` under
/// canonical ordering or when no positive pool-fee output exists.
fn pool_fee_first_output(manifest: &PayoutPolicyManifest) -> Option<&PoolFeeManifest> {
    if manifest.coinbase_output_policy != CoinbaseOutputPolicy::PoolFeeFirst {
        return None;
    }
    manifest
        .pool_fee
        .as_ref()
        .filter(|pool_fee| pool_fee.amount_sats > 0)
}

fn pinned_first_output_for_policy(manifest: &PayoutPolicyManifest) -> Option<PinnedFirstOutput> {
    pool_fee_first_output(manifest).map(|pool_fee| PinnedFirstOutput {
        recipient_id: pool_fee.recipient_id.clone(),
        order_key: pool_fee.order_key.clone(),
        p2mr_program_hex: pool_fee.p2mr_program_hex.clone(),
    })
}

fn pinned_settlement_recipient_for_policy(
    manifest: &PayoutPolicyManifest,
) -> Option<SettlementRecipient> {
    pool_fee_first_output(manifest).map(|pool_fee| SettlementRecipient {
        recipient_id: pool_fee.recipient_id.clone(),
        order_key: pool_fee.order_key.clone(),
        p2mr_program_hex: pool_fee.p2mr_program_hex.clone(),
        amount_sats: pool_fee.amount_sats,
    })
}

pub fn build_policy_coinbase_request(
    reward_manifest: &PrismRewardManifest,
    prior_balances: &[CarryForwardBalance],
    policy: &PayoutPolicy,
) -> Result<(CoinbaseBuildRequest, PayoutPolicyManifest), PrismError> {
    build_policy_coinbase_request_with_coinbase_script_sig_suffix(
        reward_manifest,
        prior_balances,
        policy,
        None,
    )
}

pub fn build_policy_coinbase_request_with_coinbase_script_sig_suffix(
    reward_manifest: &PrismRewardManifest,
    prior_balances: &[CarryForwardBalance],
    policy: &PayoutPolicy,
    coinbase_script_sig_suffix_hex: Option<String>,
) -> Result<(CoinbaseBuildRequest, PayoutPolicyManifest), PrismError> {
    build_policy_coinbase_request_with_coinbase_options(
        reward_manifest,
        prior_balances,
        policy,
        coinbase_script_sig_suffix_hex,
        Vec::new(),
    )
}

pub fn build_policy_coinbase_request_with_coinbase_options(
    reward_manifest: &PrismRewardManifest,
    prior_balances: &[CarryForwardBalance],
    policy: &PayoutPolicy,
    coinbase_script_sig_suffix_hex: Option<String>,
    witness_merkle_leaves_hex: Vec<String>,
) -> Result<(CoinbaseBuildRequest, PayoutPolicyManifest), PrismError> {
    let manifest = apply_payout_policy(reward_manifest, prior_balances, policy)?;
    let request = CoinbaseBuildRequest {
        block_height: reward_manifest.block_height,
        coinbase_value_sats: reward_manifest.coinbase_value_sats,
        entitlements: manifest.onchain_entitlements.clone(),
        witness_nonce_hex: None,
        witness_merkle_leaves_hex,
        coinbase_script_sig_suffix_hex,
        pinned_first_output: pinned_first_output_for_policy(&manifest),
    };
    Ok((request, manifest))
}

pub fn build_maturity_entries(
    block_hash: &str,
    block_height: u64,
    policy_manifest: &PayoutPolicyManifest,
) -> Vec<PayoutMaturityEntry> {
    policy_manifest
        .accounts
        .iter()
        .map(|account| PayoutMaturityEntry {
            block_hash: block_hash.to_string(),
            block_height,
            account_type: account.account_type.clone(),
            recipient_id: account.recipient_id.clone(),
            order_key: account.order_key.clone(),
            p2mr_program_hex: account.p2mr_program_hex.clone(),
            gross_amount_sats: account.gross_amount_sats,
            prior_balance_sats: account.prior_balance_sats,
            candidate_balance_sats: account.candidate_balance_sats,
            onchain_amount_sats: account.onchain_amount_sats,
            settlement_fee_sats: account.settlement_fee_sats,
            carry_forward_balance_sats: account.carry_forward_balance_sats,
            action: account.action.clone(),
            state: PayoutMaturityState::Immature,
        })
        .collect()
}

pub fn update_maturity_states(
    entries: &[PayoutMaturityEntry],
    active_tip_height: u64,
) -> Vec<PayoutMaturityEntry> {
    entries
        .iter()
        .map(|entry| {
            let mut updated = entry.clone();
            if entry.state == PayoutMaturityState::Immature
                && active_tip_height
                    >= entry
                        .block_height
                        .saturating_add(QBIT_COINBASE_MATURITY_BLOCKS)
            {
                updated.state = PayoutMaturityState::Mature;
            }
            updated
        })
        .collect()
}

pub fn reverse_disconnected_blocks(
    entries: &[PayoutMaturityEntry],
    disconnected_block_hashes: &[String],
    active_tip_height: u64,
) -> Result<Vec<PayoutMaturityEntry>, PrismError> {
    entries
        .iter()
        .map(|entry| {
            if disconnected_block_hashes.contains(&entry.block_hash) {
                if entry
                    .block_height
                    .saturating_add(QBIT_COINBASE_MATURITY_BLOCKS)
                    <= active_tip_height
                {
                    return Err(PrismError::MaturePayoutDisconnect {
                        block_hash: entry.block_hash.clone(),
                    });
                }
                match entry.state {
                    PayoutMaturityState::Immature => {
                        let mut reversed = entry.clone();
                        reversed.state = PayoutMaturityState::Reversed;
                        Ok(reversed)
                    }
                    PayoutMaturityState::Mature => Err(PrismError::MaturePayoutDisconnect {
                        block_hash: entry.block_hash.clone(),
                    }),
                    PayoutMaturityState::Reversed => Ok(entry.clone()),
                }
            } else {
                Ok(entry.clone())
            }
        })
        .collect()
}

pub fn current_carry_forward_balances(entries: &[PayoutMaturityEntry]) -> Vec<CarryForwardBalance> {
    let mut balances: BTreeMap<String, CarryForwardBalance> = BTreeMap::new();
    for entry in entries {
        if entry.state == PayoutMaturityState::Reversed
            || entry.account_type == PayoutPolicyAccountType::PoolFee
        {
            continue;
        }
        let key = payout_program_key(&entry.p2mr_program_hex);
        // Current balances replay only active per-block deltas. The
        // carry_forward_balance_sats snapshot is audit evidence for that
        // block, but using it as current state can preserve reversed history.
        let delta_sats = i128::from(entry.gross_amount_sats)
            .checked_sub(i128::from(entry.onchain_amount_sats))
            .expect("u64 on-chain amount always fits i128");
        let balance = balances.entry(key).or_insert_with(|| CarryForwardBalance {
            recipient_id: entry.recipient_id.clone(),
            order_key: entry.order_key.clone(),
            p2mr_program_hex: entry.p2mr_program_hex.clone(),
            balance_sats: 0,
        });
        if (entry.order_key.as_str(), entry.recipient_id.as_str())
            < (balance.order_key.as_str(), balance.recipient_id.as_str())
        {
            balance.recipient_id = entry.recipient_id.clone();
            balance.order_key = entry.order_key.clone();
        }
        balance.balance_sats = balance
            .balance_sats
            .checked_add(delta_sats)
            .expect("carry-forward delta replay should not overflow i128");
    }
    balances
        .into_values()
        .filter(|balance| balance.balance_sats != 0)
        .collect()
}

pub fn owed_balances_for_display(entries: &[PayoutMaturityEntry]) -> Vec<CarryForwardBalance> {
    current_carry_forward_balances(entries)
        .into_iter()
        .map(|mut balance| {
            balance.balance_sats = balance.balance_sats.max(0);
            balance
        })
        .collect()
}

pub fn build_ledger_window_attestation(
    reward_manifest: &PrismRewardManifest,
    prior_balances: &[CarryForwardBalance],
    signing_key: &ManifestSigningKey,
) -> Result<LedgerWindowAttestation, PrismError> {
    let mut attestation = LedgerWindowAttestation {
        schema: "qbit.prism.ledger-window-attestation.v1".to_string(),
        block_height: reward_manifest.block_height,
        coinbase_value_sats: reward_manifest.coinbase_value_sats,
        anchor_job_issued_at_ms: reward_manifest.anchor_job_issued_at_ms,
        network_difficulty: reward_manifest.network_difficulty,
        share_slice_digest_hex: reward_manifest.share_slice_digest_hex.clone(),
        prior_balances_digest_hex: prior_balances_digest_hex(prior_balances),
        signature: ManifestSignature {
            algorithm: "ed25519".to_string(),
            public_key_hex: signing_key.public_key_hex(),
            signature_hex: String::new(),
        },
    };
    let payload = canonical_ledger_window_attestation_bytes(&attestation)?;
    attestation.signature.signature_hex = signing_key.sign_message_hex(&payload);
    Ok(attestation)
}

pub fn canonical_ledger_window_attestation_bytes(
    attestation: &LedgerWindowAttestation,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Payload<'a> {
        schema: &'a str,
        block_height: u64,
        coinbase_value_sats: u64,
        anchor_job_issued_at_ms: i64,
        network_difficulty: u128,
        share_slice_digest_hex: &'a str,
        prior_balances_digest_hex: &'a str,
    }

    serde_json::to_vec(&Payload {
        schema: &attestation.schema,
        block_height: attestation.block_height,
        coinbase_value_sats: attestation.coinbase_value_sats,
        anchor_job_issued_at_ms: attestation.anchor_job_issued_at_ms,
        network_difficulty: attestation.network_difficulty,
        share_slice_digest_hex: &attestation.share_slice_digest_hex,
        prior_balances_digest_hex: &attestation.prior_balances_digest_hex,
    })
}

fn audit_bundle_schema_for_shares(shares: &[AcceptedShare]) -> &'static str {
    if shares.iter().any(|share| share.credit_policy.is_some()) {
        AUDIT_BUNDLE_SCHEMA_V1_1
    } else {
        AUDIT_BUNDLE_SCHEMA_V1
    }
}

/// Build an audit bundle that owns `shares`. The window moves into
/// [`AuditBundle::shares`] unchanged and in input order; it is not copied.
/// A caller that must keep the window uses [`build_audit_bundle_body`] instead.
pub fn build_audit_bundle(
    shares: Vec<AcceptedShare>,
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundle, PrismError> {
    Ok(build_audit_bundle_body(
        &shares,
        found_block,
        prior_balances,
        payout_policy,
        coinbase_signing_key,
        ledger_signing_key,
    )?
    .into_bundle(shares))
}

/// Borrowing form of [`build_audit_bundle`]. The caller keeps ownership of
/// the payout window: the builder only reads `shares` and makes no copy of
/// it. Pair the body with the same window through [`AuditBundleBody::into_bundle`],
/// [`canonical_audit_bundle_bytes_from_parts`] or [`verify_audit_parts`].
pub fn build_audit_bundle_body(
    shares: &[AcceptedShare],
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundleBody, PrismError> {
    build_audit_bundle_body_with_coinbase_script_sig_suffix(
        shares,
        found_block,
        prior_balances,
        payout_policy,
        None,
        coinbase_signing_key,
        ledger_signing_key,
    )
}

/// Owning form of [`build_audit_bundle_body_with_coinbase_script_sig_suffix`]. The
/// window moves into the bundle unchanged; it is not copied.
pub fn build_audit_bundle_with_coinbase_script_sig_suffix(
    shares: Vec<AcceptedShare>,
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    coinbase_script_sig_suffix_hex: Option<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundle, PrismError> {
    Ok(build_audit_bundle_body_with_coinbase_script_sig_suffix(
        &shares,
        found_block,
        prior_balances,
        payout_policy,
        coinbase_script_sig_suffix_hex,
        coinbase_signing_key,
        ledger_signing_key,
    )?
    .into_bundle(shares))
}

/// Borrowing form of [`build_audit_bundle_with_coinbase_script_sig_suffix`].
/// The caller keeps ownership of the payout window: the builder only reads
/// `shares` and makes no copy of it.
pub fn build_audit_bundle_body_with_coinbase_script_sig_suffix(
    shares: &[AcceptedShare],
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    coinbase_script_sig_suffix_hex: Option<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundleBody, PrismError> {
    build_audit_bundle_body_with_coinbase_options(
        shares,
        found_block,
        prior_balances,
        payout_policy,
        coinbase_script_sig_suffix_hex,
        Vec::new(),
        coinbase_signing_key,
        ledger_signing_key,
    )
}

/// Owning form of [`build_audit_bundle_body_with_coinbase_options`]. The window
/// moves into the bundle unchanged; it is not copied.
// The parameter list mirrors the borrowed form it forwards to, so callers see one signature.
#[allow(clippy::too_many_arguments)]
pub fn build_audit_bundle_with_coinbase_options(
    shares: Vec<AcceptedShare>,
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    coinbase_script_sig_suffix_hex: Option<String>,
    witness_merkle_leaves_hex: Vec<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundle, PrismError> {
    Ok(build_audit_bundle_body_with_coinbase_options(
        &shares,
        found_block,
        prior_balances,
        payout_policy,
        coinbase_script_sig_suffix_hex,
        witness_merkle_leaves_hex,
        coinbase_signing_key,
        ledger_signing_key,
    )?
    .into_bundle(shares))
}

/// Borrowing form of [`build_audit_bundle_with_coinbase_options`]. The
/// caller keeps ownership of the payout window: the builder only reads
/// `shares` and makes no copy of it.
#[allow(clippy::too_many_arguments)]
pub fn build_audit_bundle_body_with_coinbase_options(
    shares: &[AcceptedShare],
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    coinbase_script_sig_suffix_hex: Option<String>,
    witness_merkle_leaves_hex: Vec<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundleBody, PrismError> {
    build_audit_bundle_body_with_coinbase_options_parallel(
        shares,
        found_block,
        None,
        prior_balances,
        payout_policy,
        coinbase_script_sig_suffix_hex,
        witness_merkle_leaves_hex,
        coinbase_signing_key,
        ledger_signing_key,
        Parallelism::serial(),
    )
}

/// [`build_audit_bundle_body_with_coinbase_options`] with the counted-share
/// fold and the reward manifest's leaf digest spread over `parallelism`
/// worker threads. The body is identical for every parallelism; verifiers
/// never take this path.
///
/// `window_cut` is the dual-writer window's cut, recorded in (and so
/// committed by) the reward manifest; `None`, as every single-writer and
/// bootstrap window passes, builds exactly the 3.0 body.
#[allow(clippy::too_many_arguments)]
pub fn build_audit_bundle_body_with_coinbase_options_parallel(
    shares: &[AcceptedShare],
    found_block: FoundBlock,
    window_cut: Option<WindowCut>,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    coinbase_script_sig_suffix_hex: Option<String>,
    witness_merkle_leaves_hex: Vec<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
    parallelism: Parallelism,
) -> Result<AuditBundleBody, PrismError> {
    if coinbase_signing_key
        .public_key_hex()
        .eq_ignore_ascii_case(&ledger_signing_key.public_key_hex())
    {
        return Err(PrismError::LedgerAttestationKeyReuse);
    }
    let reward_manifest = profile_audit_build_phase(AUDIT_BUILD_PAYOUT_DERIVATION_PHASE, || {
        build_prism_reward_manifest_parallel(shares, &found_block, window_cut, parallelism)
    })?;
    let ledger_window_attestation = profile_audit_build_phase(AUDIT_BUILD_SIGNING_PHASE, || {
        build_ledger_window_attestation(&reward_manifest, &prior_balances, ledger_signing_key)
    })?;
    let payout_policy_manifest =
        profile_audit_build_phase(AUDIT_BUILD_PAYOUT_DERIVATION_PHASE, || {
            apply_payout_policy(&reward_manifest, &prior_balances, &payout_policy)
        })?;
    let (audit_commitment_leaves_hex, audit_commitment_root_hex) =
        profile_audit_build_phase(AUDIT_BUILD_COINBASE_PHASE, || {
            let reward_manifest_hash = reward_manifest_sha256(&reward_manifest, parallelism)?;
            let payout_policy_manifest_hash = Sha256::digest(
                canonical_payout_policy_manifest_bytes(&payout_policy_manifest)?,
            );
            let leaves = vec![commitment_leaf_hex(
                &reward_manifest_hash,
                &payout_policy_manifest_hash,
            )];
            let root = audit_commitment_root_hex(&leaves)?;
            Ok::<_, PrismError>((leaves, root))
        })?;
    let coinbase_request = CoinbaseBuildRequest {
        block_height: reward_manifest.block_height,
        coinbase_value_sats: reward_manifest.coinbase_value_sats,
        entitlements: payout_policy_manifest.onchain_entitlements.clone(),
        witness_nonce_hex: Some(audit_commitment_root_hex.clone()),
        witness_merkle_leaves_hex: witness_merkle_leaves_hex.clone(),
        coinbase_script_sig_suffix_hex: coinbase_script_sig_suffix_hex.clone(),
        pinned_first_output: pinned_first_output_for_policy(&payout_policy_manifest),
    };
    let signed_coinbase_manifest =
        build_profiled_signed_manifest(coinbase_request, coinbase_signing_key)?;

    Ok(AuditBundleBody {
        schema: audit_bundle_schema_for_shares(shares).to_string(),
        found_block,
        prior_balances,
        payout_policy,
        coinbase_script_sig_suffix_hex,
        witness_merkle_leaves_hex,
        audit_commitment_leaves_hex,
        audit_commitment_root_hex: Some(audit_commitment_root_hex),
        ledger_window_attestation,
        reward_manifest,
        payout_policy_manifest,
        settlement_mode_decision: None,
        ctv_fanout_fee_policy: None,
        ctv_fanout_manifest_set: None,
        signed_coinbase_manifest,
    })
}

/// Owning form of [`build_audit_bundle_body_with_ctv_settlement_options`]. The
/// window moves into the bundle unchanged; it is not copied.
// The parameter list mirrors the borrowed form it forwards to, so callers see one signature.
#[allow(clippy::too_many_arguments)]
pub fn build_audit_bundle_with_ctv_settlement_options(
    shares: Vec<AcceptedShare>,
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    direct_floor_sats: u64,
    settlement_config: SettlementModeConfig,
    ctv_fanout_fee_policy: Option<FanoutFeeRatePolicy>,
    coinbase_script_sig_suffix_hex: Option<String>,
    witness_merkle_leaves_hex: Vec<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundle, PrismError> {
    Ok(build_audit_bundle_body_with_ctv_settlement_options(
        &shares,
        found_block,
        prior_balances,
        payout_policy,
        direct_floor_sats,
        settlement_config,
        ctv_fanout_fee_policy,
        coinbase_script_sig_suffix_hex,
        witness_merkle_leaves_hex,
        coinbase_signing_key,
        ledger_signing_key,
    )?
    .into_bundle(shares))
}

/// Borrowing form of [`build_audit_bundle_with_ctv_settlement_options`]. The
/// caller keeps ownership of the payout window: the builder only reads
/// `shares` and makes no copy of it.
#[allow(clippy::too_many_arguments)]
pub fn build_audit_bundle_body_with_ctv_settlement_options(
    shares: &[AcceptedShare],
    found_block: FoundBlock,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    direct_floor_sats: u64,
    settlement_config: SettlementModeConfig,
    ctv_fanout_fee_policy: Option<FanoutFeeRatePolicy>,
    coinbase_script_sig_suffix_hex: Option<String>,
    witness_merkle_leaves_hex: Vec<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
) -> Result<AuditBundleBody, PrismError> {
    build_audit_bundle_body_with_ctv_settlement_options_parallel(
        shares,
        found_block,
        None,
        prior_balances,
        payout_policy,
        direct_floor_sats,
        settlement_config,
        ctv_fanout_fee_policy,
        coinbase_script_sig_suffix_hex,
        witness_merkle_leaves_hex,
        coinbase_signing_key,
        ledger_signing_key,
        Parallelism::serial(),
    )
}

/// [`build_audit_bundle_body_with_ctv_settlement_options`] with the
/// counted-share fold and the reward manifest's digest spread over
/// `parallelism` worker threads. The reward manifest is digested once for
/// the commitment leaf and every fan-out precommitment; the body is
/// identical for every parallelism, and verifiers never take this path.
///
/// `window_cut` is as for
/// [`build_audit_bundle_body_with_coinbase_options_parallel`]: committed
/// through the reward manifest, and `None` builds exactly the 3.0 body.
#[allow(clippy::too_many_arguments)]
pub fn build_audit_bundle_body_with_ctv_settlement_options_parallel(
    shares: &[AcceptedShare],
    found_block: FoundBlock,
    window_cut: Option<WindowCut>,
    prior_balances: Vec<CarryForwardBalance>,
    payout_policy: PayoutPolicy,
    direct_floor_sats: u64,
    settlement_config: SettlementModeConfig,
    ctv_fanout_fee_policy: Option<FanoutFeeRatePolicy>,
    coinbase_script_sig_suffix_hex: Option<String>,
    witness_merkle_leaves_hex: Vec<String>,
    coinbase_signing_key: &ManifestSigningKey,
    ledger_signing_key: &ManifestSigningKey,
    parallelism: Parallelism,
) -> Result<AuditBundleBody, PrismError> {
    if coinbase_signing_key
        .public_key_hex()
        .eq_ignore_ascii_case(&ledger_signing_key.public_key_hex())
    {
        return Err(PrismError::LedgerAttestationKeyReuse);
    }
    let reward_manifest = profile_audit_build_phase(AUDIT_BUILD_PAYOUT_DERIVATION_PHASE, || {
        build_prism_reward_manifest_parallel(shares, &found_block, window_cut, parallelism)
    })?;
    let ledger_window_attestation = profile_audit_build_phase(AUDIT_BUILD_SIGNING_PHASE, || {
        build_ledger_window_attestation(&reward_manifest, &prior_balances, ledger_signing_key)
    })?;
    let (payout_policy_manifest, settlement_mode_decision, fanout_fee_recipients) =
        profile_audit_build_phase(AUDIT_BUILD_PAYOUT_DERIVATION_PHASE, || {
            let mut payout_manifest =
                apply_payout_policy(&reward_manifest, &prior_balances, &payout_policy)?;
            let settlement_recipients =
                settlement_recipients_from_entitlements(&payout_manifest.onchain_entitlements)?;
            let pinned_settlement_recipient =
                pinned_settlement_recipient_for_policy(&payout_manifest);
            let settlement_decision = select_settlement_mode_with_pinned_direct(
                &settlement_recipients,
                direct_floor_sats,
                &settlement_config,
                pinned_settlement_recipient.as_ref(),
            )?;
            let (settlement_decision, fee_recipients) = match ctv_fanout_fee_policy.as_ref() {
                None => (settlement_decision, BTreeMap::new()),
                Some(fee_policy) => match apply_ctv_fanout_fee_accounting(
                    &mut payout_manifest,
                    &settlement_decision,
                    fee_policy,
                ) {
                    Ok(fee_recipients) => (settlement_decision, fee_recipients),
                    // Refused. The one remedy is the fallback for the pool
                    // fee output; where it does not apply or does not build,
                    // the refusal stands as it was.
                    Err(refusal) => ctv_settlement_with_fee_output_direct(
                        &mut payout_manifest,
                        &settlement_recipients,
                        &settlement_decision,
                        direct_floor_sats,
                        &settlement_config,
                        fee_policy,
                    )
                    .ok_or(refusal)?,
                },
            };
            Ok::<_, PrismError>((payout_manifest, settlement_decision, fee_recipients))
        })?;
    let (reward_manifest_hash, payout_policy_manifest_hash) =
        profile_audit_build_phase(AUDIT_BUILD_CTV_MANIFEST_PHASE, || {
            Ok::<_, PrismError>((
                reward_manifest_sha256(&reward_manifest, parallelism)?,
                Sha256::digest(canonical_payout_policy_manifest_bytes(
                    &payout_policy_manifest,
                )?),
            ))
        })?;
    let reward_manifest_sha256_hex = hex::encode(reward_manifest_hash);
    let payout_policy_manifest_sha256_hex = hex::encode(payout_policy_manifest_hash);

    let prepared_fanouts = profile_audit_build_phase(AUDIT_BUILD_CTV_MANIFEST_PHASE, || {
        let mut prepared = Vec::new();
        for chunk in &settlement_mode_decision.fanout_chunks {
            let chunk_index =
                u32::try_from(chunk.chunk_index).map_err(|_| PrismError::PayoutPolicyOverflow)?;
            let chunk_count = u32::try_from(settlement_mode_decision.fanout_chunk_count)
                .map_err(|_| PrismError::PayoutPolicyOverflow)?;
            prepared.push(prepare_ctv_fanout_precommitment(
                CtvFanoutPrecommitmentInput {
                    block_height: reward_manifest.block_height,
                    chunk_index,
                    chunk_count,
                    coinbase_value_sats: reward_manifest.coinbase_value_sats,
                    settlement_mode: settlement_mode_decision.mode.clone(),
                    reward_manifest_sha256_hex: reward_manifest_sha256_hex.clone(),
                    payout_policy_manifest_sha256_hex: payout_policy_manifest_sha256_hex.clone(),
                    payouts: chunk
                        .recipients
                        .iter()
                        .map(|recipient| {
                            let fee_recipient = fanout_fee_recipients.get(&account_key(
                                &recipient.recipient_id,
                                &recipient.order_key,
                                &recipient.p2mr_program_hex,
                            ));
                            CtvFanoutPayout {
                                recipient_id: recipient.recipient_id.clone(),
                                order_key: recipient.order_key.clone(),
                                p2mr_program_hex: recipient.p2mr_program_hex.clone(),
                                gross_amount_sats: fee_recipient
                                    .map(|recipient| recipient.gross_amount_sats)
                                    .unwrap_or(0),
                                fee_sats: fee_recipient
                                    .map(|recipient| recipient.fee_sats)
                                    .unwrap_or(0),
                                amount_sats: fee_recipient
                                    .map(|recipient| recipient.net_amount_sats)
                                    .unwrap_or(recipient.amount_sats),
                            }
                        })
                        .collect(),
                },
            )?);
        }
        Ok::<_, PrismError>(prepared)
    })?;

    let (audit_commitment_leaves_hex, audit_commitment_root_hex) =
        profile_audit_build_phase(AUDIT_BUILD_COINBASE_PHASE, || {
            let mut leaves = vec![commitment_leaf_hex(
                &reward_manifest_hash,
                &payout_policy_manifest_hash,
            )];
            leaves.extend(
                prepared_fanouts
                    .iter()
                    .map(|fanout| fanout.commitment_witness_leaf_hex.clone()),
            );
            let root = audit_commitment_root_hex(&leaves)?;
            Ok::<_, PrismError>((leaves, root))
        })?;

    let coinbase_request = CoinbaseBuildRequest {
        block_height: reward_manifest.block_height,
        coinbase_value_sats: reward_manifest.coinbase_value_sats,
        entitlements: ctv_settlement_coinbase_entitlements(
            &settlement_mode_decision,
            &prepared_fanouts,
        )?,
        witness_nonce_hex: Some(audit_commitment_root_hex.clone()),
        witness_merkle_leaves_hex: witness_merkle_leaves_hex.clone(),
        coinbase_script_sig_suffix_hex: coinbase_script_sig_suffix_hex.clone(),
        pinned_first_output: pinned_first_output_for_policy(&payout_policy_manifest),
    };
    let signed_coinbase_manifest =
        build_profiled_signed_manifest(coinbase_request, coinbase_signing_key)?;
    let ctv_fanout_manifest_set = if prepared_fanouts.is_empty() {
        None
    } else {
        Some(profile_audit_build_phase(
            AUDIT_BUILD_CTV_MANIFEST_PHASE,
            || {
                let manifests = prepared_fanouts
                    .into_iter()
                    .map(|prepared| {
                        let parent_vout = find_coinbase_output_vout(
                            &signed_coinbase_manifest.manifest,
                            &prepared.covenant_recipient_id,
                            &prepared.covenant_order_key,
                            &prepared.covenant_p2mr_program_hex,
                            prepared.covenant_output_value_sats,
                        )?;
                        build_ctv_fanout_manifest_from_precommitment(
                            prepared.precommitment,
                            signed_coinbase_manifest.manifest.coinbase_tx_hex.clone(),
                            parent_vout,
                        )
                    })
                    .collect::<Result<Vec<_>, PrismError>>()?;
                build_ctv_fanout_manifest_set(manifests)
            },
        )?)
    };

    Ok(AuditBundleBody {
        schema: audit_bundle_schema_for_shares(shares).to_string(),
        found_block,
        prior_balances,
        payout_policy,
        coinbase_script_sig_suffix_hex,
        witness_merkle_leaves_hex,
        audit_commitment_leaves_hex,
        audit_commitment_root_hex: Some(audit_commitment_root_hex),
        ledger_window_attestation,
        reward_manifest,
        payout_policy_manifest,
        settlement_mode_decision: Some(settlement_mode_decision),
        ctv_fanout_fee_policy,
        ctv_fanout_manifest_set,
        signed_coinbase_manifest,
    })
}

/// The builder's fallback for a pool fee output the fanout fee check refuses
/// (#934, decided by the pool operator on 2026-12-23). It runs only after
/// that check has refused the settlement the builder chose, so a block that
/// builds without it is built exactly as before.
///
/// The fallback applies when all of this holds of the refused settlement:
/// the coinbase output order is canonical, so the output policy pins nothing;
/// the pool fee output is positive and in a fanout chunk; and it is one of
/// the recipients the check refuses in that chunk. The check works in
/// rounds. In each it splits the chunk's fee over the recipients not yet
/// refused and refuses every one whose amount less its share is below the
/// payout floor, or all of them when the fee is at least what they hold
/// together, until a round refuses nobody. So the fee output may be refused
/// in the first round, or only once a miner of its chunk has been refused
/// and the fee falls on fewer recipients. A refusal in which the fee output
/// has no part, a miner's alone, is left as it is.
///
/// The pool fee output is then a direct coinbase output, in the partition
/// `pool-fee-first` order gives the same recipients: it takes one direct
/// slot and is in no fanout chunk, whatever its amount, and the limits on
/// direct outputs and on coinbase outputs hold. So at most one miner that
/// would have had a direct slot is paid through a fanout instead and bears
/// its share of that fanout's fee, and the chunks are cut anew from the
/// fanout recipients that result: those after the fee output's place move
/// up, and a miner that gave up its slot joins at its own place, which can
/// be before the fee output's.
///
/// The fallback is used only if the new partition passes two tests. The
/// whole check is run again on it: no recipient is paid below the payout
/// floor, the miner that gave up its slot included. And the partition lists
/// the policy manifest's on-chain recipients as the manifest spells them,
/// which is what a verifier requires of a bundle: the partition spells every
/// program in lowercase hex, so a block that pays a program given in
/// uppercase, the pool fee's or a miner's, is one no verifier accepts (that
/// mismatch is recorded on #934), and the fallback does not build it. When
/// the limits cannot hold a direct fee output, or either test fails, `None`
/// is returned and the first refusal stands.
///
/// Only the partition changes. The coinbase keeps canonical order with no
/// pinned first output, so the fee output sits where its order key puts it
/// among the direct and covenant outputs, not at vout 0. A verifier rebuilds
/// the coinbase from the bundle's own partition in that order, and one from
/// before this fallback accepts the bundle; it takes the partition from the
/// bundle and does not derive it. A check that derives it (#991) must know
/// this rule.
fn ctv_settlement_with_fee_output_direct(
    policy_manifest: &mut PayoutPolicyManifest,
    settlement_recipients: &[SettlementRecipient],
    refused: &SettlementModeDecision,
    direct_floor_sats: u64,
    settlement_config: &SettlementModeConfig,
    fee_policy: &FanoutFeeRatePolicy,
) -> Option<(SettlementModeDecision, BTreeMap<String, FanoutFeeRecipient>)> {
    if policy_manifest.coinbase_output_policy != CoinbaseOutputPolicy::Canonical {
        return None;
    }
    let pool_fee = policy_manifest.pool_fee.as_ref()?;
    let is_fee_output = |recipient_id: &str, order_key: &str, p2mr_program_hex: &str| {
        recipient_id == pool_fee.recipient_id
            && order_key == pool_fee.order_key
            && p2mr_program_hex == pool_fee.p2mr_program_hex
    };
    // A zero fee output is no recipient, so it is in no chunk.
    let chunk = refused.fanout_chunks.iter().find(|chunk| {
        chunk.recipients.iter().any(|recipient| {
            is_fee_output(
                &recipient.recipient_id,
                &recipient.order_key,
                &recipient.p2mr_program_hex,
            )
        })
    })?;
    let fanout_fee_sats = estimate_ctv_fanout_fee_sats(chunk.recipients.len(), fee_policy).ok()?;
    let fee_output_is_refused = apply_proportional_fanout_fee(
        &chunk.recipients,
        fanout_fee_sats,
        policy_manifest.min_output_sats,
    )
    .ok()?
    .carry_forward_recipients
    .iter()
    .any(|recipient| {
        is_fee_output(
            &recipient.recipient_id,
            &recipient.order_key,
            &recipient.p2mr_program_hex,
        )
    });
    if !fee_output_is_refused {
        return None;
    }

    let fee_output = settlement_recipients.iter().find(|recipient| {
        is_fee_output(
            &recipient.recipient_id,
            &recipient.order_key,
            &recipient.p2mr_program_hex,
        )
    })?;
    let decision = select_settlement_mode_with_fee_output_direct(
        settlement_recipients,
        direct_floor_sats,
        settlement_config,
        fee_output,
    )
    .ok()?;
    if !settlement_partition_lists(&decision, settlement_recipients) {
        return None;
    }
    let fee_recipients =
        apply_ctv_fanout_fee_accounting(policy_manifest, &decision, fee_policy).ok()?;
    Some((decision, fee_recipients))
}

/// Whether a settlement partition lists exactly these recipients, each at
/// its amount and spelled as given, between its direct outputs and its
/// fanout chunks. A verifier's coverage check (`verify_ctv_settlement_bundle`)
/// compares the bundle's partition with the policy manifest's on-chain
/// recipients in this way.
fn settlement_partition_lists(
    decision: &SettlementModeDecision,
    recipients: &[SettlementRecipient],
) -> bool {
    let mut listed = decision
        .direct_recipients
        .iter()
        .chain(
            decision
                .fanout_chunks
                .iter()
                .flat_map(|chunk| &chunk.recipients),
        )
        .cloned()
        .collect::<Vec<_>>();
    let mut expected = recipients.to_vec();
    listed.sort_by(settlement_recipient_cmp);
    expected.sort_by(settlement_recipient_cmp);
    listed == expected
}

fn apply_ctv_fanout_fee_accounting(
    policy_manifest: &mut PayoutPolicyManifest,
    settlement_mode_decision: &SettlementModeDecision,
    fee_policy: &FanoutFeeRatePolicy,
) -> Result<BTreeMap<String, FanoutFeeRecipient>, PrismError> {
    let mut recipients_by_key = BTreeMap::new();
    for chunk in &settlement_mode_decision.fanout_chunks {
        let fanout_fee_sats = estimate_ctv_fanout_fee_sats(chunk.recipients.len(), fee_policy)?;
        let fee_decision = apply_proportional_fanout_fee(
            &chunk.recipients,
            fanout_fee_sats,
            policy_manifest.min_output_sats,
        )?;
        if !fee_decision.carry_forward_recipients.is_empty() {
            return Err(PrismError::SettlementModeSelection {
                reason: "fanout fee would push a recipient below the payout floor".to_string(),
            });
        }
        for recipient in fee_decision.payable_recipients {
            let key = account_key(
                &recipient.recipient_id,
                &recipient.order_key,
                &recipient.p2mr_program_hex,
            );
            if recipients_by_key.insert(key, recipient).is_some() {
                return Err(PrismError::SettlementModeSelection {
                    reason: "duplicate fanout fee recipient".to_string(),
                });
            }
        }
    }

    for account in &mut policy_manifest.accounts {
        let key = account_key(
            &account.recipient_id,
            &account.order_key,
            &account.p2mr_program_hex,
        );
        if let Some(recipient) = recipients_by_key.get(&key) {
            if account.onchain_amount_sats != recipient.gross_amount_sats {
                return Err(PrismError::AuditMismatch {
                    artifact: "ctv_fanout_fee_accounting",
                });
            }
            account.settlement_fee_sats = recipient.fee_sats;
        }
    }
    Ok(recipients_by_key)
}

fn settlement_recipients_from_entitlements(
    entitlements: &[WeightedEntitlement],
) -> Result<Vec<SettlementRecipient>, PrismError> {
    entitlements
        .iter()
        .map(|entitlement| {
            Ok(SettlementRecipient {
                recipient_id: entitlement.recipient_id.clone(),
                order_key: entitlement.order_key.clone(),
                p2mr_program_hex: entitlement.p2mr_program_hex.clone(),
                amount_sats: u64::try_from(entitlement.weight)
                    .map_err(|_| PrismError::PayoutPolicyOverflow)?,
            })
        })
        .collect()
}

fn ctv_settlement_coinbase_entitlements(
    decision: &SettlementModeDecision,
    prepared_fanouts: &[PreparedCtvFanout],
) -> Result<Vec<WeightedEntitlement>, PrismError> {
    if prepared_fanouts.len() != decision.fanout_chunks.len() {
        return Err(PrismError::AuditMismatch {
            artifact: "ctv_fanout_chunk_count",
        });
    }
    let mut entitlements = decision
        .direct_recipients
        .iter()
        .map(|recipient| WeightedEntitlement {
            recipient_id: recipient.recipient_id.clone(),
            order_key: recipient.order_key.clone(),
            p2mr_program_hex: recipient.p2mr_program_hex.clone(),
            weight: u128::from(recipient.amount_sats),
        })
        .collect::<Vec<_>>();
    entitlements.extend(prepared_fanouts.iter().map(|fanout| WeightedEntitlement {
        recipient_id: fanout.covenant_recipient_id.clone(),
        order_key: fanout.covenant_order_key.clone(),
        p2mr_program_hex: fanout.covenant_p2mr_program_hex.clone(),
        weight: u128::from(fanout.covenant_output_value_sats),
    }));
    Ok(entitlements)
}

fn find_coinbase_output_vout(
    manifest: &PayoutManifest,
    recipient_id: &str,
    order_key: &str,
    p2mr_program_hex: &str,
    amount_sats: u64,
) -> Result<u32, PrismError> {
    let output = manifest
        .outputs
        .iter()
        .find(|output| {
            output.recipient_id == recipient_id
                && output.order_key == order_key
                && output.p2mr_program_hex == p2mr_program_hex
                && output.amount_sats == amount_sats
        })
        .ok_or(PrismError::AuditMismatch {
            artifact: "ctv_coinbase_output",
        })?;
    u32::try_from(output.vout).map_err(|_| PrismError::AuditMismatch {
        artifact: "ctv_coinbase_output_vout",
    })
}

fn verify_ctv_settlement_bundle(
    decision: &SettlementModeDecision,
    fanout_set: Option<&CtvFanoutManifestSet>,
    policy_manifest: &PayoutPolicyManifest,
    coinbase_manifest: &PayoutManifest,
    audit_commitment_leaves_hex: &[String],
) -> Result<Vec<WeightedEntitlement>, PrismError> {
    let mut covered_recipients = decision.direct_recipients.clone();
    let mut entitlements = decision
        .direct_recipients
        .iter()
        .map(|recipient| WeightedEntitlement {
            recipient_id: recipient.recipient_id.clone(),
            order_key: recipient.order_key.clone(),
            p2mr_program_hex: recipient.p2mr_program_hex.clone(),
            weight: u128::from(recipient.amount_sats),
        })
        .collect::<Vec<_>>();

    if decision.fanout_chunk_count == 0 {
        if fanout_set.is_some() {
            return Err(PrismError::AuditMismatch {
                artifact: "unexpected_ctv_fanout_manifest_set",
            });
        }
    } else {
        let fanout_set = fanout_set.ok_or(PrismError::AuditMismatch {
            artifact: "ctv_fanout_manifest_set",
        })?;
        verify_ctv_fanout_manifest_set(fanout_set)?;
        if fanout_set.parent_coinbase_txid != coinbase_manifest.coinbase_txid {
            return Err(PrismError::AuditMismatch {
                artifact: "ctv_fanout_parent_coinbase",
            });
        }
        if fanout_set.settlement_mode != decision.mode {
            return Err(PrismError::AuditMismatch {
                artifact: "ctv_fanout_settlement_mode",
            });
        }
        if fanout_set.fanout_count as usize != decision.fanout_chunk_count {
            return Err(PrismError::AuditMismatch {
                artifact: "ctv_fanout_chunk_count",
            });
        }
        for manifest in &fanout_set.manifests {
            if manifest.parent_coinbase_tx_hex != coinbase_manifest.coinbase_tx_hex {
                return Err(PrismError::AuditMismatch {
                    artifact: "ctv_fanout_parent_coinbase_tx",
                });
            }
            verify_ctv_fanout_manifest_commitment_leaf(manifest, audit_commitment_leaves_hex)?;
            let chunk_index = manifest.precommitment.chunk_index;
            entitlements.push(WeightedEntitlement {
                recipient_id: format!("ctv-fanout-{chunk_index}"),
                order_key: format!("ctv-fanout-{chunk_index:08}"),
                p2mr_program_hex: manifest.precommitment.p2mr_program_hex.clone(),
                weight: u128::from(manifest.covenant_output_value_sats),
            });
            for output in &manifest.precommitment.outputs {
                covered_recipients.push(ctv_fanout_output_gross_recipient(output)?);
            }
        }
    }

    let mut expected =
        settlement_recipients_from_entitlements(&policy_manifest.onchain_entitlements)?;
    expected.sort_by(settlement_recipient_cmp);
    covered_recipients.sort_by(settlement_recipient_cmp);
    if covered_recipients != expected {
        return Err(PrismError::AuditMismatch {
            artifact: "ctv_settlement_coverage",
        });
    }

    verify_ctv_fanout_chunks_match_manifests(decision, fanout_set)?;

    // Coverage ties each fanout output's gross amount to its recipient's
    // on-chain entitlement, and the manifest structure ties the amount paid
    // to that gross amount less the output's fee. What is left is the fee:
    // it must be the one the policy manifest records for that recipient,
    // which is what the fanout fee accounting charged it, and nothing when
    // the bundle carries no fee policy.
    if let Some(fanout_set) = fanout_set {
        let recorded_fee_sats = policy_manifest
            .accounts
            .iter()
            .map(|account| {
                (
                    (
                        account.recipient_id.as_str(),
                        account.order_key.as_str(),
                        account.p2mr_program_hex.as_str(),
                    ),
                    account.settlement_fee_sats,
                )
            })
            .collect::<BTreeMap<_, _>>();
        for output in fanout_set
            .manifests
            .iter()
            .flat_map(|manifest| &manifest.precommitment.outputs)
        {
            let recipient = (
                output.recipient_id.as_str(),
                output.order_key.as_str(),
                output.p2mr_program_hex.as_str(),
            );
            if recorded_fee_sats.get(&recipient) != Some(&output.fee_sats) {
                return Err(PrismError::AuditMismatch {
                    artifact: "ctv_fanout_output_fee",
                });
            }
        }
    }
    Ok(entitlements)
}

/// The recipient a fanout output settles, at its gross amount: what the
/// payout policy entitles it to before the output's fee.
///
/// The gross amount is what the per-output rule of the builder and the
/// structure check returns (`ctv::fanout_payout_gross_amount_sats`), so the
/// settlement check has no reading of an output's amounts of its own. The
/// structure check has held every output to that rule before this runs; an
/// output that broke it would be refused here with the same message.
fn ctv_fanout_output_gross_recipient(
    output: &CtvFanoutOutput,
) -> Result<SettlementRecipient, PrismError> {
    Ok(SettlementRecipient {
        recipient_id: output.recipient_id.clone(),
        order_key: output.order_key.clone(),
        p2mr_program_hex: output.p2mr_program_hex.clone(),
        amount_sats: ctv::fanout_payout_gross_amount_sats(
            format_args!("fanout output {}", output.vout),
            output.gross_amount_sats,
            output.fee_sats,
            output.amount_sats,
        )?,
    })
}

/// Bind the settlement decision's fanout chunk list to the fanout manifests.
///
/// The fanout fee accounting charges recipients from the decision's chunk
/// list: a chunk's fee follows from how many recipients it lists, and is
/// split between them by their amounts. The builder makes one manifest from
/// each chunk, under the chunk's index. So the decision must list exactly as
/// many chunks as it counts, and the chunk a manifest was made from must list
/// the recipients that manifest's outputs pay, at their gross amounts, and no
/// other. A chunk list that named a recipient no output pays, left one out,
/// or was split differently from the manifests would move the fee between
/// recipients while every output still carried the fee the policy manifest
/// records for it.
fn verify_ctv_fanout_chunks_match_manifests(
    decision: &SettlementModeDecision,
    fanout_set: Option<&CtvFanoutManifestSet>,
) -> Result<(), PrismError> {
    if decision.fanout_chunks.len() != decision.fanout_chunk_count {
        return Err(PrismError::AuditMismatch {
            artifact: "ctv_fanout_chunk_count",
        });
    }
    // The caller has matched the set's manifest count with the decision's
    // chunk count, and a set's manifests carry the indices 0..count once
    // each. With as many chunks as manifests, every manifest finding a chunk
    // under its own index leaves no chunk without a manifest.
    for manifest in fanout_set.iter().flat_map(|set| &set.manifests) {
        let mut listed = decision
            .fanout_chunks
            .iter()
            .find(|chunk| {
                u32::try_from(chunk.chunk_index) == Ok(manifest.precommitment.chunk_index)
            })
            .ok_or(PrismError::AuditMismatch {
                artifact: "ctv_fanout_chunk_recipients",
            })?
            .recipients
            .clone();
        let mut paid = manifest
            .precommitment
            .outputs
            .iter()
            .map(ctv_fanout_output_gross_recipient)
            .collect::<Result<Vec<_>, PrismError>>()?;
        listed.sort_by(settlement_recipient_cmp);
        paid.sort_by(settlement_recipient_cmp);
        if listed != paid {
            return Err(PrismError::AuditMismatch {
                artifact: "ctv_fanout_chunk_recipients",
            });
        }
    }
    Ok(())
}

/// Enforce the committed coinbase output policy against the built coinbase.
///
/// Under `pool-fee-first` with a positive pool fee the fee output must be a
/// direct coinbase output at vout 0, and must not appear inside any CTV
/// fanout chunk. Canonical policy (or a zero fee) imposes no constraint here.
fn verify_coinbase_output_policy(
    policy_manifest: &PayoutPolicyManifest,
    settlement_mode_decision: Option<&SettlementModeDecision>,
    coinbase_manifest: &PayoutManifest,
) -> Result<(), PrismError> {
    let Some(pool_fee) = pool_fee_first_output(policy_manifest) else {
        return Ok(());
    };
    let matches_pool_fee = |recipient_id: &str, order_key: &str, p2mr_program_hex: &str| {
        recipient_id == pool_fee.recipient_id
            && order_key == pool_fee.order_key
            && p2mr_program_hex.eq_ignore_ascii_case(&pool_fee.p2mr_program_hex)
    };
    let first_output = coinbase_manifest
        .outputs
        .first()
        .ok_or(PrismError::AuditMismatch {
            artifact: "coinbase_output_policy",
        })?;
    if first_output.vout != 0
        || !matches_pool_fee(
            &first_output.recipient_id,
            &first_output.order_key,
            &first_output.p2mr_program_hex,
        )
        || first_output.amount_sats != pool_fee.amount_sats
    {
        return Err(PrismError::AuditMismatch {
            artifact: "coinbase_output_policy",
        });
    }
    if let Some(decision) = settlement_mode_decision {
        let fee_is_direct = decision.direct_recipients.iter().any(|recipient| {
            matches_pool_fee(
                &recipient.recipient_id,
                &recipient.order_key,
                &recipient.p2mr_program_hex,
            )
        });
        let fee_in_fanout = decision.fanout_chunks.iter().any(|chunk| {
            chunk.recipients.iter().any(|recipient| {
                matches_pool_fee(
                    &recipient.recipient_id,
                    &recipient.order_key,
                    &recipient.p2mr_program_hex,
                )
            })
        });
        if !fee_is_direct || fee_in_fanout {
            return Err(PrismError::AuditMismatch {
                artifact: "coinbase_output_policy",
            });
        }
    }
    Ok(())
}

fn settlement_recipient_cmp(
    left: &SettlementRecipient,
    right: &SettlementRecipient,
) -> std::cmp::Ordering {
    left.order_key
        .cmp(&right.order_key)
        .then_with(|| left.recipient_id.cmp(&right.recipient_id))
        .then_with(|| left.p2mr_program_hex.cmp(&right.p2mr_program_hex))
        .then_with(|| left.amount_sats.cmp(&right.amount_sats))
}

fn hex_vec_eq_ignore_ascii_case(left: &[String], right: &[String]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

pub fn verify_audit_bundle(
    bundle: &AuditBundle,
    ledger_writer_public_key_hex: &str,
) -> Result<AuditVerificationReport, PrismError> {
    verify_audit_view(
        AuditBundleRef::from_bundle(bundle),
        ledger_writer_public_key_hex,
    )
}

/// Verify `body` against the payout window `shares` it was built from. The
/// caller keeps ownership of the window and no copy of it is made. The
/// report equals [`verify_audit_bundle`]'s for the assembled bundle,
/// including `audit_bundle_sha256_hex`, which covers the bytes with shares.
pub fn verify_audit_parts(
    body: &AuditBundleBody,
    shares: &[AcceptedShare],
    ledger_writer_public_key_hex: &str,
) -> Result<AuditVerificationReport, PrismError> {
    verify_audit_view(
        AuditBundleRef::from_parts(body, shares),
        ledger_writer_public_key_hex,
    )
}

fn verify_audit_view(
    bundle: AuditBundleRef<'_>,
    ledger_writer_public_key_hex: &str,
) -> Result<AuditVerificationReport, PrismError> {
    if *bundle.schema != audit_bundle_schema_for_shares(bundle.shares) {
        return Err(PrismError::AuditMismatch { artifact: "schema" });
    }
    verify_ledger_window_attestation(bundle, ledger_writer_public_key_hex)?;
    verify_signed_manifest(bundle.signed_coinbase_manifest)?;

    // A dual-writer manifest is rebuilt under its own cut. The cut is not
    // taken on trust: the rebuilt manifest, cut included, feeds the commitment
    // leaf the coinbase must match below, so a dropped or altered cut fails
    // there even when every share fits it.
    let expected_reward_manifest = build_prism_reward_manifest_with_cut(
        bundle.shares,
        bundle.found_block,
        bundle.reward_manifest.cut,
    )?;
    if expected_reward_manifest != *bundle.reward_manifest {
        return Err(PrismError::AuditMismatch {
            artifact: "reward_manifest",
        });
    }

    let mut expected_policy_manifest = apply_payout_policy(
        &expected_reward_manifest,
        bundle.prior_balances,
        bundle.payout_policy,
    )?;
    if let (Some(decision), Some(fee_policy)) = (
        bundle.settlement_mode_decision.as_ref(),
        bundle.ctv_fanout_fee_policy.as_ref(),
    ) {
        apply_ctv_fanout_fee_accounting(&mut expected_policy_manifest, decision, fee_policy)?;
    }
    if expected_policy_manifest != *bundle.payout_policy_manifest {
        return Err(PrismError::AuditMismatch {
            artifact: "payout_policy_manifest",
        });
    }
    verify_coinbase_output_policy(
        &expected_policy_manifest,
        bundle.settlement_mode_decision.as_ref(),
        &bundle.signed_coinbase_manifest.manifest,
    )?;
    let expected_audit_commitment_leaf =
        prism_audit_commitment_leaf_hex(&expected_reward_manifest, &expected_policy_manifest)?;
    let mut expected_audit_commitment_leaves = vec![expected_audit_commitment_leaf.clone()];

    let expected_coinbase_entitlements = if let Some(decision) = &bundle.settlement_mode_decision {
        let entitlements = verify_ctv_settlement_bundle(
            decision,
            bundle.ctv_fanout_manifest_set.as_ref(),
            &expected_policy_manifest,
            &bundle.signed_coinbase_manifest.manifest,
            bundle.audit_commitment_leaves_hex,
        )?;
        if let Some(fanout_set) = &bundle.ctv_fanout_manifest_set {
            expected_audit_commitment_leaves.extend(
                fanout_set
                    .manifests
                    .iter()
                    .map(|manifest| manifest.commitment_witness_leaf_hex.clone()),
            );
        }
        entitlements
    } else {
        expected_policy_manifest.onchain_entitlements.clone()
    };
    if !hex_vec_eq_ignore_ascii_case(
        bundle.audit_commitment_leaves_hex,
        &expected_audit_commitment_leaves,
    ) {
        return Err(PrismError::AuditMismatch {
            artifact: "audit_commitment_leaves",
        });
    }
    let expected_audit_commitment_root_hex =
        audit_commitment_root_hex(&expected_audit_commitment_leaves)?;
    if !bundle
        .audit_commitment_root_hex
        .as_deref()
        .is_some_and(|root| root.eq_ignore_ascii_case(&expected_audit_commitment_root_hex))
    {
        return Err(PrismError::AuditMismatch {
            artifact: "audit_commitment_root",
        });
    }
    let expected_coinbase_request = CoinbaseBuildRequest {
        block_height: expected_reward_manifest.block_height,
        coinbase_value_sats: expected_reward_manifest.coinbase_value_sats,
        entitlements: expected_coinbase_entitlements,
        witness_nonce_hex: Some(expected_audit_commitment_root_hex),
        witness_merkle_leaves_hex: bundle.witness_merkle_leaves_hex.clone(),
        coinbase_script_sig_suffix_hex: bundle.coinbase_script_sig_suffix_hex.clone(),
        pinned_first_output: pinned_first_output_for_policy(&expected_policy_manifest),
    };

    let expected_coinbase_manifest = build_manifest(expected_coinbase_request)?;
    if expected_coinbase_manifest != bundle.signed_coinbase_manifest.manifest {
        return Err(PrismError::AuditMismatch {
            artifact: "coinbase_manifest",
        });
    }

    audit_verification_report(bundle, &expected_coinbase_manifest)
}

pub fn verify_audit_bundle_with_ledger_public_key(
    bundle: &AuditBundle,
    writer_public_key_hex: &str,
) -> Result<AuditVerificationReport, PrismError> {
    verify_audit_bundle(bundle, writer_public_key_hex)
}

pub fn verify_audit_bundle_against_coinbase_tx_hex(
    bundle: &AuditBundle,
    onchain_coinbase_tx_hex: &str,
    ledger_writer_public_key_hex: &str,
) -> Result<AuditVerificationReport, PrismError> {
    verify_audit_view_against_coinbase_tx_hex(
        AuditBundleRef::from_bundle(bundle),
        onchain_coinbase_tx_hex,
        ledger_writer_public_key_hex,
    )
}

/// Parts form of [`verify_audit_bundle_against_coinbase_tx_hex`]. The caller
/// keeps ownership of the window and no copy of it is made.
pub fn verify_audit_parts_against_coinbase_tx_hex(
    body: &AuditBundleBody,
    shares: &[AcceptedShare],
    onchain_coinbase_tx_hex: &str,
    ledger_writer_public_key_hex: &str,
) -> Result<AuditVerificationReport, PrismError> {
    verify_audit_view_against_coinbase_tx_hex(
        AuditBundleRef::from_parts(body, shares),
        onchain_coinbase_tx_hex,
        ledger_writer_public_key_hex,
    )
}

fn verify_audit_view_against_coinbase_tx_hex(
    bundle: AuditBundleRef<'_>,
    onchain_coinbase_tx_hex: &str,
    ledger_writer_public_key_hex: &str,
) -> Result<AuditVerificationReport, PrismError> {
    let report = verify_audit_view(bundle, ledger_writer_public_key_hex)?;
    if !report
        .coinbase_tx_hex
        .eq_ignore_ascii_case(onchain_coinbase_tx_hex.trim())
    {
        return Err(PrismError::AuditCoinbaseTxMismatch);
    }
    Ok(report)
}

pub fn verify_audit_bundle_against_coinbase_tx_hex_and_expected_coinbase_value(
    bundle: &AuditBundle,
    onchain_coinbase_tx_hex: &str,
    ledger_writer_public_key_hex: &str,
    expected_coinbase_value_sats: u64,
) -> Result<AuditVerificationReport, PrismError> {
    verify_audit_view_against_coinbase_tx_hex_and_expected_coinbase_value(
        AuditBundleRef::from_bundle(bundle),
        onchain_coinbase_tx_hex,
        ledger_writer_public_key_hex,
        expected_coinbase_value_sats,
    )
}

/// Parts form of
/// [`verify_audit_bundle_against_coinbase_tx_hex_and_expected_coinbase_value`].
/// The caller keeps ownership of the window and no copy of it is made.
pub fn verify_audit_parts_against_coinbase_tx_hex_and_expected_coinbase_value(
    body: &AuditBundleBody,
    shares: &[AcceptedShare],
    onchain_coinbase_tx_hex: &str,
    ledger_writer_public_key_hex: &str,
    expected_coinbase_value_sats: u64,
) -> Result<AuditVerificationReport, PrismError> {
    verify_audit_view_against_coinbase_tx_hex_and_expected_coinbase_value(
        AuditBundleRef::from_parts(body, shares),
        onchain_coinbase_tx_hex,
        ledger_writer_public_key_hex,
        expected_coinbase_value_sats,
    )
}

fn verify_audit_view_against_coinbase_tx_hex_and_expected_coinbase_value(
    bundle: AuditBundleRef<'_>,
    onchain_coinbase_tx_hex: &str,
    ledger_writer_public_key_hex: &str,
    expected_coinbase_value_sats: u64,
) -> Result<AuditVerificationReport, PrismError> {
    let report = verify_audit_view_against_coinbase_tx_hex(
        bundle,
        onchain_coinbase_tx_hex,
        ledger_writer_public_key_hex,
    )?;
    if report.coinbase_value_sats != expected_coinbase_value_sats {
        return Err(PrismError::ExpectedCoinbaseValueMismatch {
            expected_coinbase_value_sats,
            actual_coinbase_value_sats: report.coinbase_value_sats,
        });
    }
    Ok(report)
}

fn audit_verification_report(
    bundle: AuditBundleRef<'_>,
    coinbase_manifest: &PayoutManifest,
) -> Result<AuditVerificationReport, PrismError> {
    let reward_manifest_sha256_hex =
        sha256_hex(&canonical_reward_manifest_bytes(bundle.reward_manifest)?);
    let payout_policy_manifest_sha256_hex = sha256_hex(&canonical_payout_policy_manifest_bytes(
        bundle.payout_policy_manifest,
    )?);
    let prism_audit_commitment_leaf_hex =
        prism_audit_commitment_leaf_hex(bundle.reward_manifest, bundle.payout_policy_manifest)?;
    let audit_commitment_root_hex = audit_commitment_root_hex(bundle.audit_commitment_leaves_hex)?;
    Ok(AuditVerificationReport {
        schema: "qbit.prism.audit-verification-report.v1".to_string(),
        block_height: bundle.found_block.block_height,
        coinbase_value_sats: bundle.found_block.coinbase_value_sats,
        reward_manifest_sha256_hex,
        payout_policy_manifest_sha256_hex,
        prism_audit_commitment_leaf_hex,
        audit_commitment_root_hex,
        coinbase_manifest_sha256_hex: sha256_hex(&serde_json::to_vec(coinbase_manifest)?),
        audit_bundle_sha256_hex: sha256_hex(&bundle.canonical_bytes()?),
        coinbase_txid: coinbase_manifest.coinbase_txid.clone(),
        coinbase_wtxid: coinbase_manifest.coinbase_wtxid.clone(),
        coinbase_tx_hex: coinbase_manifest.coinbase_tx_hex.clone(),
        min_output_sats: bundle.payout_policy_manifest.min_output_sats,
        coinbase_output_policy: bundle.payout_policy_manifest.coinbase_output_policy,
        onchain_output_count: coinbase_manifest.outputs.len(),
        accrued_account_count: bundle
            .payout_policy_manifest
            .accounts
            .iter()
            .filter(|account| account.action == PayoutPolicyAction::Accrued)
            .count(),
    })
}

fn pool_fee_manifest(
    coinbase_value_sats: u64,
    policy: &PayoutPolicy,
) -> Result<Option<PoolFeeManifest>, PrismError> {
    let Some(pool_fee_policy) = &policy.pool_fee_policy else {
        return Ok(None);
    };
    if pool_fee_policy.fee_bps > 10_000 {
        return Err(PrismError::PoolFeeBpsTooHigh {
            fee_bps: pool_fee_policy.fee_bps,
        });
    }
    let fee_sats = u64::try_from(
        u128::from(coinbase_value_sats)
            .checked_mul(u128::from(pool_fee_policy.fee_bps))
            .ok_or(PrismError::PayoutPolicyOverflow)?
            / 10_000,
    )
    .map_err(|_| PrismError::PayoutPolicyOverflow)?;
    Ok(Some(PoolFeeManifest {
        fee_bps: pool_fee_policy.fee_bps,
        earned_pool_fee_sats: fee_sats,
        swept_dust_liability_sats: 0,
        amount_sats: fee_sats,
        recipient_id: pool_fee_policy.recipient_id.clone(),
        order_key: pool_fee_policy.order_key.clone(),
        p2mr_program_hex: pool_fee_policy.p2mr_program_hex.clone(),
    }))
}

fn is_default_account_type(account_type: &PayoutPolicyAccountType) -> bool {
    *account_type == PayoutPolicyAccountType::Miner
}

fn is_default_coinbase_output_policy(policy: &CoinbaseOutputPolicy) -> bool {
    *policy == CoinbaseOutputPolicy::Canonical
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn verify_ledger_window_attestation(
    bundle: AuditBundleRef<'_>,
    writer_public_key_hex: &str,
) -> Result<(), PrismError> {
    let attestation = bundle.ledger_window_attestation;
    if attestation.schema != "qbit.prism.ledger-window-attestation.v1" {
        return Err(PrismError::AuditMismatch {
            artifact: "ledger_attestation_schema",
        });
    }
    if attestation.anchor_job_issued_at_ms != bundle.found_block.anchor_job_issued_at_ms
        || attestation.network_difficulty != bundle.found_block.network_difficulty
        || attestation.block_height != bundle.found_block.block_height
        || attestation.coinbase_value_sats != bundle.found_block.coinbase_value_sats
    {
        return Err(PrismError::AuditMismatch {
            artifact: "ledger_attestation_scope",
        });
    }
    if attestation.share_slice_digest_hex != bundle.reward_manifest.share_slice_digest_hex {
        return Err(PrismError::AuditMismatch {
            artifact: "ledger_attestation_share_digest",
        });
    }
    if attestation.prior_balances_digest_hex != prior_balances_digest_hex(bundle.prior_balances) {
        return Err(PrismError::AuditMismatch {
            artifact: "ledger_attestation_prior_digest",
        });
    }
    if !attestation
        .signature
        .public_key_hex
        .eq_ignore_ascii_case(writer_public_key_hex)
    {
        return Err(PrismError::AuditMismatch {
            artifact: "ledger_attestation_public_key",
        });
    }
    if attestation.signature.algorithm != "ed25519" {
        return Err(PrismError::AuditMismatch {
            artifact: "ledger_attestation_signature",
        });
    }
    verify_ed25519_message(
        &attestation.signature.public_key_hex,
        &canonical_ledger_window_attestation_bytes(attestation)?,
        &attestation.signature.signature_hex,
    )?;
    Ok(())
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn share_slice_digest_hex(shares: &[CountedShare]) -> String {
    let mut hasher = Sha256::new();
    for share in shares {
        update_slice_digest(&mut hasher, share);
    }
    hex::encode(hasher.finalize())
}

/// One counted share's contribution to the slice digest, in window order.
fn update_slice_digest(hasher: &mut impl Absorb, share: &CountedShare) {
    update_u64(hasher, share.share_seq);
    update_string(hasher, &share.share_id);
    update_string(hasher, &share.miner_id);
    update_string(hasher, &share.order_key);
    update_string(hasher, &share.p2mr_program_hex);
    update_u128(hasher, share.share_difficulty);
    update_u128(hasher, share.counted_difficulty);
    update_i64(hasher, share.job_issued_at_ms);
    update_i64(hasher, share.accepted_at_ms);
    if let Some(credit_policy) = &share.credit_policy {
        update_string(hasher, "credit_policy");
        update_string(hasher, credit_policy);
    }
}

/// The sha256 digest a ledger window attestation commits to for the prior
/// carry-forward balances. It equals
/// `ledger_window_attestation.prior_balances_digest_hex` decoded from hex.
///
/// The balances are sorted by `(order_key, recipient_id, p2mr_program_hex)`,
/// so the digest does not depend on input order. Each balance then feeds the
/// hash, in order, with:
///
/// - `recipient_id`, `order_key` and `p2mr_program_hex`, each as its UTF-8
///   byte length (`u64`, big-endian) followed by its bytes;
/// - `balance_sats` as a 16-byte big-endian two's-complement `i128`.
///
/// No count or separator is added, so an empty slice hashes to sha256 of the
/// empty string. The digest is part of a signed, persisted attestation and
/// must not change for any input.
pub fn prior_balances_digest(balances: &[CarryForwardBalance]) -> [u8; 32] {
    let mut ordered = balances.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| {
        left.order_key
            .cmp(&right.order_key)
            .then_with(|| left.recipient_id.cmp(&right.recipient_id))
            .then_with(|| left.p2mr_program_hex.cmp(&right.p2mr_program_hex))
    });

    let mut hasher = Sha256::new();
    for balance in ordered {
        update_string(&mut hasher, &balance.recipient_id);
        update_string(&mut hasher, &balance.order_key);
        update_string(&mut hasher, &balance.p2mr_program_hex);
        update_i128(&mut hasher, balance.balance_sats);
    }
    hasher.finalize().into()
}

fn prior_balances_digest_hex(balances: &[CarryForwardBalance]) -> String {
    hex::encode(prior_balances_digest(balances))
}

/// Where the hand-rolled digests put their bytes: the hasher itself, or a
/// buffer the builder hands to the hasher later in one update. The digest is
/// the same either way; only the number of hasher calls differs.
trait Absorb {
    fn absorb(&mut self, bytes: &[u8]);
}

impl Absorb for Sha256 {
    fn absorb(&mut self, bytes: &[u8]) {
        self.update(bytes);
    }
}

impl Absorb for Vec<u8> {
    fn absorb(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

fn update_string(hasher: &mut impl Absorb, value: &str) {
    update_u64(hasher, value.len() as u64);
    hasher.absorb(value.as_bytes());
}

fn update_u64(hasher: &mut impl Absorb, value: u64) {
    hasher.absorb(&value.to_be_bytes());
}

fn update_i64(hasher: &mut impl Absorb, value: i64) {
    hasher.absorb(&value.to_be_bytes());
}

fn update_i128(hasher: &mut impl Absorb, value: i128) {
    hasher.absorb(&value.to_be_bytes());
}

fn update_u128(hasher: &mut impl Absorb, value: u128) {
    hasher.absorb(&value.to_be_bytes());
}

fn aggregate_entitlements(
    counted_shares: &[CountedShare],
) -> Result<Vec<WeightedEntitlement>, PrismError> {
    let mut weights: BTreeMap<MinerKey, u128> = BTreeMap::new();
    for share in counted_shares {
        let key = MinerKey {
            miner_id: share.miner_id.clone(),
            order_key: share.order_key.clone(),
            p2mr_program_hex: share.p2mr_program_hex.clone(),
        };
        let existing = weights.entry(key).or_insert(0);
        *existing = existing
            .checked_add(share.counted_difficulty)
            .ok_or(PrismError::WindowOverflow)?;
    }

    Ok(weights
        .into_iter()
        .map(|(key, weight)| WeightedEntitlement {
            recipient_id: key.miner_id,
            order_key: key.order_key,
            p2mr_program_hex: key.p2mr_program_hex,
            weight,
        })
        .collect())
}

fn carry_forward_by_payout_program(
    balances: &[CarryForwardBalance],
) -> Result<BTreeMap<String, CarryForwardBalance>, PrismError> {
    let mut by_key = BTreeMap::new();
    for balance in balances {
        let key = payout_program_key(&balance.p2mr_program_hex);
        let entry = by_key.entry(key).or_insert_with(|| CarryForwardBalance {
            recipient_id: balance.recipient_id.clone(),
            order_key: balance.order_key.clone(),
            p2mr_program_hex: balance.p2mr_program_hex.clone(),
            balance_sats: 0,
        });
        if (balance.order_key.as_str(), balance.recipient_id.as_str())
            < (entry.order_key.as_str(), entry.recipient_id.as_str())
        {
            entry.recipient_id = balance.recipient_id.clone();
            entry.order_key = balance.order_key.clone();
        }
        entry.balance_sats = entry
            .balance_sats
            .checked_add(balance.balance_sats)
            .ok_or(PrismError::PayoutPolicyOverflow)?;
    }
    Ok(by_key)
}

fn aggregate_entitlements_by_payout_program(
    entitlements: &[WeightedEntitlement],
) -> Result<Vec<WeightedEntitlement>, PrismError> {
    let mut by_program: BTreeMap<String, WeightedEntitlement> = BTreeMap::new();
    for entitlement in entitlements {
        let key = payout_program_key(&entitlement.p2mr_program_hex);
        let entry = by_program
            .entry(key)
            .or_insert_with(|| WeightedEntitlement {
                recipient_id: entitlement.recipient_id.clone(),
                order_key: entitlement.order_key.clone(),
                p2mr_program_hex: entitlement.p2mr_program_hex.clone(),
                weight: 0,
            });
        if (
            entitlement.order_key.as_str(),
            entitlement.recipient_id.as_str(),
        ) < (entry.order_key.as_str(), entry.recipient_id.as_str())
        {
            entry.recipient_id = entitlement.recipient_id.clone();
            entry.order_key = entitlement.order_key.clone();
        }
        entry.weight = entry
            .weight
            .checked_add(entitlement.weight)
            .ok_or(PrismError::PayoutPolicyOverflow)?;
    }
    Ok(by_program.into_values().collect())
}

fn add_swept_dust_to_pool_fee(
    pool_fee: &mut Option<PoolFeeManifest>,
    swept_dust_sats: u64,
) -> Result<(), PrismError> {
    if swept_dust_sats == 0 {
        return Ok(());
    }
    let pool_fee = pool_fee.as_mut().ok_or(PrismError::PayoutPolicyOverflow)?;
    pool_fee.swept_dust_liability_sats = pool_fee
        .swept_dust_liability_sats
        .checked_add(swept_dust_sats)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    pool_fee.amount_sats = pool_fee
        .earned_pool_fee_sats
        .checked_add(pool_fee.swept_dust_liability_sats)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    Ok(())
}

fn add_fee_program_gross_to_pool_fee(
    pool_fee: &mut Option<PoolFeeManifest>,
    fee_program_gross_sats: u64,
) -> Result<(), PrismError> {
    if fee_program_gross_sats == 0 {
        return Ok(());
    }
    let pool_fee = pool_fee.as_mut().ok_or(PrismError::PayoutPolicyOverflow)?;
    pool_fee.earned_pool_fee_sats = pool_fee
        .earned_pool_fee_sats
        .checked_add(fee_program_gross_sats)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    pool_fee.amount_sats = pool_fee
        .earned_pool_fee_sats
        .checked_add(pool_fee.swept_dust_liability_sats)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    Ok(())
}

fn eligible_onchain_accounts(accounts: &[PayoutPolicyAccount], min_output_sats: u64) -> Vec<usize> {
    accounts
        .iter()
        .enumerate()
        .filter_map(|(index, account)| {
            (account.candidate_balance_sats >= i128::from(min_output_sats)).then_some(index)
        })
        .collect()
}

fn selected_candidate_balance_sum(
    accounts: &[PayoutPolicyAccount],
    selected: &[usize],
) -> Result<u128, PrismError> {
    selected.iter().try_fold(0_u128, |sum, index| {
        let candidate_balance = u128::try_from(accounts[*index].candidate_balance_sats)
            .map_err(|_| PrismError::PayoutPolicyOverflow)?;
        sum.checked_add(candidate_balance)
            .ok_or(PrismError::PayoutPolicyOverflow)
    })
}

/// Pays each of `indices` its whole candidate balance and sweeps the rest of
/// `value_sats` into the pool fee, which the accounts not paid keep as carry:
/// the settlement when the standing balances fall short of the value.
fn pay_in_full_and_sweep(
    accounts: &[PayoutPolicyAccount],
    indices: Vec<usize>,
    value_sats: u64,
    pool_fee: &mut Option<PoolFeeManifest>,
) -> Result<Vec<(WeightedEntitlement, u64)>, PrismError> {
    let paid_sats = selected_candidate_balance_sum(accounts, &indices)?;
    let swept_dust_sats = value_sats
        .checked_sub(u64::try_from(paid_sats).map_err(|_| PrismError::PayoutPolicyOverflow)?)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    add_swept_dust_to_pool_fee(pool_fee, swept_dust_sats)?;
    indices
        .into_iter()
        .map(|index| {
            let account = &accounts[index];
            let amount_sats = u64::try_from(account.candidate_balance_sats)
                .map_err(|_| PrismError::PayoutPolicyOverflow)?;
            Ok((
                WeightedEntitlement {
                    recipient_id: account.recipient_id.clone(),
                    order_key: account.order_key.clone(),
                    p2mr_program_hex: account.p2mr_program_hex.clone(),
                    weight: u128::from(amount_sats),
                },
                amount_sats,
            ))
        })
        .collect()
}

/// The accounts [`select_onchain_accounts`] found for a value: ones that
/// cover it, each with a share at or above the floor, or, when the balances
/// that reach the floor hold less than the value, at once or after the
/// accounts whose share fell below the floor were dropped, the accounts
/// still standing, possibly none.
enum OnchainSelection {
    Covering(Vec<usize>),
    Short(Vec<usize>),
}

impl OnchainSelection {
    /// The covering accounts, or the refusal a shortfall is when no pool fee
    /// output can take the rest.
    fn covering(
        self,
        accounts: &[PayoutPolicyAccount],
        coinbase_value_sats: u64,
    ) -> Result<Vec<usize>, PrismError> {
        match self {
            Self::Covering(selected) => Ok(selected),
            Self::Short(standing) if standing.is_empty() => Err(PrismError::NoOnchainRecipients),
            Self::Short(standing) => Err(PrismError::PayoutExceedsCandidateBalance {
                coinbase_value_sats,
                selected_candidate_balance_sats: selected_candidate_balance_sum(
                    accounts, &standing,
                )?,
            }),
        }
    }
}

fn select_onchain_accounts(
    accounts: &[PayoutPolicyAccount],
    coinbase_value_sats: u64,
    min_output_sats: u64,
) -> Result<OnchainSelection, PrismError> {
    let mut selected = eligible_onchain_accounts(accounts, min_output_sats);
    loop {
        if selected.is_empty() {
            return Ok(OnchainSelection::Short(selected));
        }
        let selected_candidate_balance_sats = selected_candidate_balance_sum(accounts, &selected)?;
        if selected_candidate_balance_sats < u128::from(coinbase_value_sats) {
            return Ok(OnchainSelection::Short(selected));
        }
        let weights = selected
            .iter()
            .map(|index| WeightedEntitlement {
                recipient_id: accounts[*index].recipient_id.clone(),
                order_key: accounts[*index].order_key.clone(),
                p2mr_program_hex: accounts[*index].p2mr_program_hex.clone(),
                weight: accounts[*index].candidate_balance_sats as u128,
            })
            .collect::<Vec<_>>();
        let allocations = allocate_weighted_amounts(coinbase_value_sats, &weights)?;
        let under_floor = allocations
            .iter()
            .filter(|(_entitlement, amount_sats)| *amount_sats < min_output_sats)
            .map(|(entitlement, _amount_sats)| {
                account_key(
                    &entitlement.recipient_id,
                    &entitlement.order_key,
                    &entitlement.p2mr_program_hex,
                )
            })
            .collect::<Vec<_>>();
        if under_floor.is_empty() {
            return Ok(OnchainSelection::Covering(selected));
        }
        selected.retain(|index| {
            let key = account_key(
                &accounts[*index].recipient_id,
                &accounts[*index].order_key,
                &accounts[*index].p2mr_program_hex,
            );
            !under_floor.contains(&key)
        });
    }
}

/// `total_sats * weight / total_weight` rounded down, and what that division
/// leaves over, exact for every `weight <= total_weight`.
///
/// A window weight is a sum of share difficulties, which the width table in
/// [`window`] allows to take all of `u128`, so the product can need 192 bits:
/// in `u128` a coinbase of 2^34 sats overflows it from a weight of 2^94. It
/// is formed here in two words, the high one below 2^64, and divided by
/// schoolbook long division, one quotient bit a step. The results are those
/// the `u128` arithmetic gave wherever that did not overflow, which matters
/// because the audit verifier recomputes this for every stored bundle.
///
/// `None` when the quotient does not fit `u64`, which takes
/// `weight > total_weight`, or when `total_weight` is zero.
fn weighted_share(total_sats: u64, weight: u128, total_weight: u128) -> Option<(u64, u128)> {
    const HALF_BITS: u32 = 64;
    const LOW_HALF: u128 = (1 << HALF_BITS) - 1;

    // total_sats * weight = high * 2^128 + low, from the two 64-bit halves of
    // the weight: neither partial product can overflow, and high < 2^64.
    let total = u128::from(total_sats);
    let low_partial = total * (weight & LOW_HALF);
    let high_partial = total * (weight >> HALF_BITS);
    let (low, carried) = low_partial.overflowing_add(high_partial << HALF_BITS);
    let high = (high_partial >> HALF_BITS) + u128::from(carried);

    // The quotient fits 64 bits exactly when the product's upper 128 bits are
    // below the divisor. They start the division as its running remainder,
    // and the lower 64 bits are then brought down one at a time.
    let mut remainder = (high << HALF_BITS) | (low >> HALF_BITS);
    if remainder >= total_weight {
        return None;
    }
    let mut quotient = 0_u64;
    for bit in (0..HALF_BITS).rev() {
        // The remainder is below the divisor, so twice it and one more bit is
        // below twice the divisor: one subtraction brings it back under.
        // Doubling can carry out of `u128`; the value is then above every
        // divisor, and the wrapping subtraction returns the exact difference.
        let doubling_carries = remainder >> (u128::BITS - 1) == 1;
        remainder = (remainder << 1) | ((low >> bit) & 1);
        quotient <<= 1;
        if doubling_carries || remainder >= total_weight {
            remainder = remainder.wrapping_sub(total_weight);
            quotient |= 1;
        }
    }
    Some((quotient, remainder))
}

/// Splits `total_sats` over the entitlements in proportion to their weights:
/// each gets its share rounded down, and the sats that rounding leaves are
/// handed out one each, largest remainder first, ties in canonical order.
/// Exact for every set of weights whose sum fits `u128`; a larger sum, or a
/// sum of zero, is `PayoutPolicyOverflow`.
fn allocate_weighted_amounts(
    total_sats: u64,
    entitlements: &[WeightedEntitlement],
) -> Result<Vec<(WeightedEntitlement, u64)>, PrismError> {
    let mut ordered = entitlements.to_vec();
    ordered.sort_by(|left, right| {
        left.order_key
            .cmp(&right.order_key)
            .then_with(|| left.recipient_id.cmp(&right.recipient_id))
            .then_with(|| left.p2mr_program_hex.cmp(&right.p2mr_program_hex))
    });
    let total_weight = ordered.iter().try_fold(0_u128, |sum, entitlement| {
        sum.checked_add(entitlement.weight)
            .ok_or(PrismError::PayoutPolicyOverflow)
    })?;
    if total_weight == 0 {
        return Err(PrismError::PayoutPolicyOverflow);
    }

    let mut provisional = ordered
        .into_iter()
        .map(|entitlement| {
            let (amount, remainder) = weighted_share(total_sats, entitlement.weight, total_weight)
                .ok_or(PrismError::PayoutPolicyOverflow)?;
            Ok((entitlement, amount, remainder))
        })
        .collect::<Result<Vec<_>, PrismError>>()?;

    let allocated =
        provisional
            .iter()
            .try_fold(0_u64, |sum, (_entitlement, amount, _remainder)| {
                sum.checked_add(*amount)
                    .ok_or(PrismError::PayoutPolicyOverflow)
            })?;
    let remainder_sats = total_sats
        .checked_sub(allocated)
        .ok_or(PrismError::PayoutPolicyOverflow)?;
    let mut remainder_order = (0..provisional.len()).collect::<Vec<_>>();
    remainder_order.sort_by(|left, right| {
        provisional[*right]
            .2
            .cmp(&provisional[*left].2)
            .then_with(|| {
                provisional[*left]
                    .0
                    .order_key
                    .cmp(&provisional[*right].0.order_key)
            })
            .then_with(|| {
                provisional[*left]
                    .0
                    .recipient_id
                    .cmp(&provisional[*right].0.recipient_id)
            })
            .then_with(|| {
                provisional[*left]
                    .0
                    .p2mr_program_hex
                    .cmp(&provisional[*right].0.p2mr_program_hex)
            })
    });
    for index in remainder_order.into_iter().take(remainder_sats as usize) {
        provisional[index].1 = provisional[index]
            .1
            .checked_add(1)
            .ok_or(PrismError::PayoutPolicyOverflow)?;
    }

    Ok(provisional
        .into_iter()
        .map(|(entitlement, amount, _remainder)| (entitlement, amount))
        .collect())
}

fn account_key(recipient_id: &str, order_key: &str, p2mr_program_hex: &str) -> String {
    format!("{recipient_id}\0{order_key}\0{p2mr_program_hex}")
}

fn payout_program_key(p2mr_program_hex: &str) -> String {
    p2mr_program_hex.to_ascii_lowercase()
}

#[cfg(test)]
mod ctv_fee_output_direct_tests;

#[cfg(test)]
mod payout_settlement_tests;

#[cfg(test)]
mod weighted_allocation_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use qbit_pool_builder::{build_manifest, BuilderError, ManifestSigningKey};
    use serde::Deserialize;

    fn p2mr_program(byte: u8) -> String {
        hex::encode([byte; 32])
    }

    fn array32_from_hex(raw: &str) -> [u8; 32] {
        let decoded = hex::decode(raw).unwrap();
        decoded.try_into().unwrap()
    }

    fn consensus_witness_commitment_script_hex(
        witness_merkle_leaves_hex: &[String],
        witness_nonce_hex: &str,
    ) -> String {
        let mut leaves = Vec::with_capacity(witness_merkle_leaves_hex.len() + 1);
        leaves.push([0_u8; 32]);
        leaves.extend(
            witness_merkle_leaves_hex
                .iter()
                .map(|leaf| array32_from_hex(leaf)),
        );
        let witness_root = merkle_root(leaves);
        let witness_nonce = array32_from_hex(witness_nonce_hex);
        let commitment = hash256_pair(&witness_root, &witness_nonce);
        format!("6a24aa21a9ed{}", hex::encode(commitment))
    }

    fn share(
        share_seq: u64,
        miner_id: &str,
        order_key: &str,
        p2mr_byte: u8,
        share_difficulty: u128,
        job_issued_at_ms: i64,
    ) -> AcceptedShare {
        AcceptedShare {
            share_seq,
            share_id: format!("share-{share_seq}"),
            miner_id: miner_id.to_string(),
            order_key: order_key.to_string(),
            p2mr_program_hex: p2mr_program(p2mr_byte),
            share_difficulty,
            network_difficulty: 10,
            template_height: 100,
            job_id: format!("job-{job_issued_at_ms}"),
            job_issued_at_ms,
            accepted_at_ms: job_issued_at_ms,
            ntime: 1_800_000_000,
            credit_policy: None,
        }
    }

    fn found_block(network_difficulty: u128, anchor_job_issued_at_ms: i64) -> FoundBlock {
        FoundBlock {
            block_height: 101,
            coinbase_value_sats: 500_000_000,
            network_difficulty,
            anchor_job_issued_at_ms,
        }
    }

    #[derive(Debug, Deserialize)]
    struct Fixture {
        found_block: FoundBlock,
        shares: Vec<AcceptedShare>,
        expected_counted_window_weight: u128,
        expected_shares: Vec<ExpectedShare>,
        expected_entitlements: Vec<ExpectedEntitlement>,
    }

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct ExpectedShare {
        share_seq: u64,
        counted_difficulty: u128,
    }

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct ExpectedEntitlement {
        recipient_id: String,
        weight: u128,
    }

    fn load_fixture(raw: &str) -> Fixture {
        serde_json::from_str(raw).unwrap()
    }

    fn assert_fixture(raw: &str) {
        let fixture = load_fixture(raw);
        let window = compute_prism_window(&fixture.shares, &fixture.found_block).unwrap();
        assert_eq!(
            window.counted_window_weight,
            fixture.expected_counted_window_weight
        );
        assert_eq!(
            window
                .shares
                .iter()
                .map(|share| ExpectedShare {
                    share_seq: share.share_seq,
                    counted_difficulty: share.counted_difficulty,
                })
                .collect::<Vec<_>>(),
            fixture.expected_shares
        );
        assert_eq!(
            window
                .entitlements
                .iter()
                .map(|entitlement| ExpectedEntitlement {
                    recipient_id: entitlement.recipient_id.clone(),
                    weight: entitlement.weight,
                })
                .collect::<Vec<_>>(),
            fixture.expected_entitlements
        );
    }

    #[test]
    fn credit_policy_is_preserved_on_counted_shares() {
        let mut shares = vec![share(1, "miner-a", "01", 0x11, 10, 1000)];
        shares[0].credit_policy = Some("stale-grace".to_string());

        let window = compute_prism_window(&shares, &found_block(10, 1000)).unwrap();

        assert_eq!(
            window.shares[0].credit_policy.as_deref(),
            Some("stale-grace")
        );
    }

    #[test]
    fn stale_grace_shares_use_upgraded_audit_bundle_schema() {
        let mut shares = vec![share(1, "miner-a", "01", 0x11, 10, 1000)];
        shares[0].credit_policy = Some("stale-grace".to_string());
        let bundle = build_audit_bundle(
            shares,
            found_block(10, 1000),
            vec![],
            PayoutPolicy::day_one_default(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        assert_eq!(bundle.schema, AUDIT_BUNDLE_SCHEMA_V1_1);
        verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();

        let mut mislabeled = bundle.clone();
        mislabeled.schema = AUDIT_BUNDLE_SCHEMA_V1.to_string();
        assert!(matches!(
            verify_audit_bundle(&mislabeled, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch { artifact: "schema" })
        ));
    }

    #[derive(Debug, Deserialize)]
    struct PayoutPolicyFixture {
        found_block: FoundBlock,
        shares: Vec<AcceptedShare>,
        expected_min_output_sats: u64,
        expected_onchain_count: usize,
        expected_accrued_recipients: Vec<String>,
    }

    fn load_policy_fixture(raw: &str) -> PayoutPolicyFixture {
        serde_json::from_str(raw).unwrap()
    }

    fn manifest_signing_key() -> ManifestSigningKey {
        ManifestSigningKey::from_seed_hex(&"42".repeat(32)).unwrap()
    }

    fn ledger_signing_key() -> ManifestSigningKey {
        ManifestSigningKey::from_seed_hex(&"43".repeat(32)).unwrap()
    }

    fn ledger_public_key_hex() -> String {
        ledger_signing_key().public_key_hex()
    }

    fn power_law_prior_balances() -> Vec<CarryForwardBalance> {
        vec![CarryForwardBalance {
            recipient_id: "miner-whale".to_string(),
            order_key: "01".to_string(),
            p2mr_program_hex: "11".repeat(32),
            balance_sats: 4_800,
        }]
    }

    fn power_law_audit_bundle() -> AuditBundle {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        build_audit_bundle(
            fixture.shares,
            fixture.found_block,
            power_law_prior_balances(),
            PayoutPolicy::day_one_default(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap()
    }

    #[test]
    fn small_log_bootstrap_uses_full_eligible_log() {
        let shares = vec![
            share(1, "miner-a", "01", 1, 10, 1000),
            share(2, "miner-b", "02", 2, 20, 1001),
            share(3, "miner-a", "01", 1, 30, 1002),
        ];
        let window = compute_prism_window(&shares, &found_block(100, 1002)).unwrap();

        assert_eq!(window.requested_window_weight, 800);
        assert_eq!(window.counted_window_weight, 60);
        assert_eq!(
            window
                .shares
                .iter()
                .map(|share| (share.share_seq, share.counted_difficulty))
                .collect::<Vec<_>>(),
            vec![(3, 30), (2, 20), (1, 10)]
        );
        assert_eq!(
            window
                .entitlements
                .iter()
                .map(|entitlement| (entitlement.recipient_id.as_str(), entitlement.weight))
                .collect::<Vec<_>>(),
            vec![("miner-a", 40), ("miner-b", 20)]
        );
    }

    #[test]
    fn window_is_newest_backward_and_partially_counts_oldest_boundary_share() {
        let shares = vec![
            share(1, "miner-old", "01", 1, 999, 1000),
            share(2, "miner-b", "02", 2, 40, 1001),
            share(3, "miner-a", "03", 3, 30, 1002),
            share(4, "miner-c", "04", 4, 50, 1003),
        ];
        let window = compute_prism_window(&shares, &found_block(10, 1003)).unwrap();

        assert_eq!(window.requested_window_weight, 80);
        assert_eq!(window.counted_window_weight, 80);
        assert_eq!(
            window
                .shares
                .iter()
                .map(|share| (share.share_seq, share.counted_difficulty))
                .collect::<Vec<_>>(),
            vec![(4, 50), (3, 30)]
        );
        assert_eq!(
            window
                .entitlements
                .iter()
                .map(|entitlement| (entitlement.recipient_id.as_str(), entitlement.weight))
                .collect::<Vec<_>>(),
            vec![("miner-a", 30), ("miner-c", 50)]
        );
    }

    #[test]
    fn difficulty_change_uses_found_block_network_difficulty_for_window_width() {
        let shares = vec![
            share(1, "miner-a", "01", 1, 10, 1000),
            share(2, "miner-b", "02", 2, 20, 1001),
            share(3, "miner-a", "01", 1, 30, 1002),
            share(4, "miner-c", "03", 3, 50, 1003),
        ];

        let low_diff = compute_prism_window(&shares, &found_block(10, 1003)).unwrap();
        let high_diff = compute_prism_window(&shares, &found_block(20, 1003)).unwrap();

        assert_eq!(low_diff.counted_window_weight, 80);
        assert_eq!(
            low_diff
                .entitlements
                .iter()
                .map(|entitlement| (entitlement.recipient_id.as_str(), entitlement.weight))
                .collect::<Vec<_>>(),
            vec![("miner-a", 30), ("miner-c", 50)]
        );
        assert_eq!(high_diff.counted_window_weight, 110);
        assert_eq!(
            high_diff
                .entitlements
                .iter()
                .map(|entitlement| (entitlement.recipient_id.as_str(), entitlement.weight))
                .collect::<Vec<_>>(),
            vec![("miner-a", 40), ("miner-b", 20), ("miner-c", 50)]
        );
    }

    #[test]
    fn anchor_requires_job_issue_and_accept_time() {
        let mut after_anchor = share(3, "miner-late", "03", 3, 1000, 2000);
        after_anchor.accepted_at_ms = 1500;
        let shares = vec![
            share(1, "miner-a", "01", 1, 10, 1000),
            share(2, "miner-b", "02", 2, 20, 1001),
            after_anchor,
        ];
        let window = compute_prism_window(&shares, &found_block(10, 1001)).unwrap();

        assert_eq!(
            window
                .shares
                .iter()
                .map(|share| share.share_seq)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
    }

    #[test]
    fn prism_entitlements_feed_builder_exactly() {
        let shares = vec![
            share(1, "miner-a", "01", 1, 1, 1000),
            share(2, "miner-b", "02", 2, 1, 1001),
            share(3, "miner-c", "03", 3, 1, 1002),
        ];
        let (request, window) =
            build_prism_coinbase_request(&shares, &found_block(10, 1002)).unwrap();
        let manifest = build_manifest(request).unwrap();

        assert_eq!(window.counted_window_weight, 3);
        assert_eq!(
            manifest
                .outputs
                .iter()
                .map(|output| (output.recipient_id.as_str(), output.amount_sats))
                .collect::<Vec<_>>(),
            vec![
                ("miner-a", 166_666_667),
                ("miner-b", 166_666_667),
                ("miner-c", 166_666_666),
            ]
        );
        assert_eq!(
            manifest
                .outputs
                .iter()
                .map(|output| output.amount_sats)
                .sum::<u64>(),
            500_000_000
        );
    }

    #[test]
    fn checked_in_hand_worked_fixtures_match_engine() {
        assert_fixture(include_str!(
            "../fixtures/bootstrap-small-log.prism-fixture.json"
        ));
        assert_fixture(include_str!(
            "../fixtures/difficulty-change.prism-fixture.json"
        ));

        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let reward_manifest =
            build_prism_reward_manifest(&fixture.shares, &fixture.found_block).unwrap();
        let policy_manifest = apply_payout_policy(
            &reward_manifest,
            &power_law_prior_balances(),
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        assert_eq!(
            policy_manifest.min_output_sats,
            fixture.expected_min_output_sats
        );
        assert_eq!(
            policy_manifest.onchain_entitlements.len(),
            fixture.expected_onchain_count
        );
        assert_eq!(
            policy_manifest
                .accounts
                .iter()
                .filter(|account| account.action == PayoutPolicyAction::Accrued)
                .map(|account| account.recipient_id.clone())
                .collect::<Vec<_>>(),
            fixture.expected_accrued_recipients
        );
    }

    #[test]
    fn reward_manifest_is_reproducible_and_contains_window_metadata() {
        let shares = vec![
            share(1, "miner-a", "01", 1, 10, 1000),
            share(2, "miner-b", "02", 2, 20, 1001),
            share(3, "miner-a", "01", 1, 30, 1002),
            share(4, "miner-c", "03", 3, 50, 1003),
        ];
        let found_block = found_block(10, 1003);

        let left = build_prism_reward_manifest(&shares, &found_block).unwrap();
        let right = build_prism_reward_manifest(&shares, &found_block).unwrap();

        assert_eq!(left, right);
        assert_eq!(
            canonical_reward_manifest_bytes(&left).unwrap(),
            canonical_reward_manifest_bytes(&right).unwrap()
        );
        assert_eq!(left.schema, "qbit.prism.reward-manifest.v1");
        assert_eq!(left.anchor_share_seq, 4);
        assert_eq!(left.newest_share_seq, 4);
        assert_eq!(left.oldest_share_seq, 3);
        assert_eq!(left.included_share_count, 2);
        assert_eq!(left.counted_window_weight, 80);
        assert_eq!(left.share_slice_digest_hex.len(), 64);
    }

    #[test]
    fn day_one_floor_formula_matches_pq_spend_cost() {
        let policy = PayoutPolicy::day_one_default();
        assert_eq!(policy.min_output_sats().unwrap(), 14_720);
        assert_eq!(
            policy.floor_formula(),
            "3680 bytes/input * 1 sat/byte * 4x safety"
        );
    }

    #[test]
    fn fixed_floor_override_replaces_formula_floor() {
        let mut policy = PayoutPolicy::day_one_default();
        policy.min_output_sats = Some(10_000);

        assert_eq!(policy.min_output_sats().unwrap(), 10_000);
        assert_eq!(policy.floor_formula(), "configured fixed floor: 10000 sats");
    }

    #[test]
    fn fixed_floor_override_must_be_positive() {
        let mut policy = PayoutPolicy::day_one_default();
        policy.min_output_sats = Some(0);

        assert!(matches!(
            policy.min_output_sats().unwrap_err(),
            PrismError::InvalidMinOutputFloor
        ));
    }

    #[test]
    fn skewed_distribution_exercises_floor_accrual_and_exact_builder_handoff() {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let reward_manifest =
            build_prism_reward_manifest(&fixture.shares, &fixture.found_block).unwrap();
        let err =
            build_policy_coinbase_request(&reward_manifest, &[], &PayoutPolicy::day_one_default())
                .unwrap_err();
        assert!(matches!(
            err,
            PrismError::PayoutExceedsCandidateBalance {
                coinbase_value_sats: 500_000_000,
                selected_candidate_balance_sats: 499_995_200
            }
        ));

        let (request, policy_manifest) = build_policy_coinbase_request(
            &reward_manifest,
            &power_law_prior_balances(),
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        let coinbase_manifest = build_manifest(request).unwrap();

        assert_eq!(
            policy_manifest.min_output_sats,
            fixture.expected_min_output_sats
        );
        assert_eq!(
            policy_manifest.onchain_entitlements.len(),
            fixture.expected_onchain_count
        );
        assert_eq!(
            policy_manifest
                .accounts
                .iter()
                .filter(|account| account.action == PayoutPolicyAction::Accrued)
                .map(|account| account.recipient_id.clone())
                .collect::<Vec<_>>(),
            fixture.expected_accrued_recipients
        );
        assert!(policy_manifest
            .accounts
            .iter()
            .filter(|account| account.action == PayoutPolicyAction::Accrued)
            .all(|account| account.carry_forward_balance_sats > 0));
        assert!(coinbase_manifest
            .outputs
            .iter()
            .all(|output| output.amount_sats >= fixture.expected_min_output_sats));
        assert_eq!(
            coinbase_manifest
                .outputs
                .iter()
                .map(|output| output.amount_sats)
                .sum::<u64>(),
            fixture.found_block.coinbase_value_sats
        );
    }

    #[test]
    fn prior_accrual_can_cross_floor_and_be_paid_onchain() {
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 100_000,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 2,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 2,
            newest_share_seq: 2,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 2,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![
                WeightedEntitlement {
                    recipient_id: "large".to_string(),
                    order_key: "01".to_string(),
                    p2mr_program_hex: p2mr_program(1),
                    weight: 95,
                },
                WeightedEntitlement {
                    recipient_id: "small".to_string(),
                    order_key: "02".to_string(),
                    p2mr_program_hex: p2mr_program(2),
                    weight: 5,
                },
            ],
        };
        let prior = vec![CarryForwardBalance {
            recipient_id: "small".to_string(),
            order_key: "02".to_string(),
            p2mr_program_hex: p2mr_program(2),
            balance_sats: 12_000,
        }];
        let manifest =
            apply_payout_policy(&reward_manifest, &prior, &PayoutPolicy::day_one_default())
                .unwrap();
        let small = manifest
            .accounts
            .iter()
            .find(|account| account.recipient_id == "small")
            .unwrap();
        assert_eq!(small.action, PayoutPolicyAction::Onchain);
        assert!(small.onchain_amount_sats >= manifest.min_output_sats);
    }

    #[test]
    fn prior_only_account_with_zero_gross_can_be_paid_onchain() {
        let policy = PayoutPolicy::day_one_default();
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 20_000,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 2,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 2,
            newest_share_seq: 2,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 2,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![
                WeightedEntitlement {
                    recipient_id: "current-a".to_string(),
                    order_key: "01".to_string(),
                    p2mr_program_hex: p2mr_program(1),
                    weight: 1,
                },
                WeightedEntitlement {
                    recipient_id: "current-b".to_string(),
                    order_key: "02".to_string(),
                    p2mr_program_hex: p2mr_program(2),
                    weight: 1,
                },
            ],
        };
        let prior = vec![CarryForwardBalance {
            recipient_id: "prior-only".to_string(),
            order_key: "03".to_string(),
            p2mr_program_hex: p2mr_program(3),
            balance_sats: 20_000,
        }];

        let manifest = apply_payout_policy(&reward_manifest, &prior, &policy).unwrap();
        let prior_only = manifest
            .accounts
            .iter()
            .find(|account| account.recipient_id == "prior-only")
            .unwrap();

        assert_eq!(prior_only.gross_amount_sats, 0);
        assert_eq!(prior_only.prior_balance_sats, 20_000);
        assert_eq!(prior_only.candidate_balance_sats, 20_000);
        assert_eq!(prior_only.action, PayoutPolicyAction::Onchain);
        assert_eq!(prior_only.onchain_amount_sats, 20_000);
        assert_eq!(prior_only.carry_forward_balance_sats, 0);
        assert_eq!(
            manifest
                .onchain_entitlements
                .iter()
                .map(|entitlement| entitlement.weight as u64)
                .sum::<u64>(),
            reward_manifest.coinbase_value_sats
        );
    }

    #[test]
    fn payout_policy_aggregates_same_payout_program_before_floor_selection() {
        let program = p2mr_program(7);
        let mut policy = PayoutPolicy::day_one_default();
        policy.min_output_sats = Some(14_000);
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 20_000,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 2,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 2,
            newest_share_seq: 2,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 2,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![
                WeightedEntitlement {
                    recipient_id: "tq1same.bob".to_string(),
                    order_key: "02".to_string(),
                    p2mr_program_hex: program.clone(),
                    weight: 1,
                },
                WeightedEntitlement {
                    recipient_id: "tq1same.alice".to_string(),
                    order_key: "01".to_string(),
                    p2mr_program_hex: program.clone(),
                    weight: 1,
                },
            ],
        };

        let manifest = apply_payout_policy(&reward_manifest, &[], &policy).unwrap();

        assert_eq!(manifest.accounts.len(), 1);
        let account = &manifest.accounts[0];
        assert_eq!(account.recipient_id, "tq1same.alice");
        assert_eq!(account.order_key, "01");
        assert_eq!(account.p2mr_program_hex, program);
        assert_eq!(account.gross_amount_sats, 20_000);
        assert_eq!(account.action, PayoutPolicyAction::Onchain);
        assert_eq!(account.onchain_amount_sats, 20_000);
        assert_eq!(manifest.onchain_entitlements.len(), 1);
    }

    #[test]
    fn carry_forward_replay_aggregates_same_payout_program_aliases() {
        let program = p2mr_program(7);
        let entries = vec![
            PayoutMaturityEntry {
                block_hash: "block-a".to_string(),
                block_height: 10,
                account_type: PayoutPolicyAccountType::Miner,
                recipient_id: "tq1same.bob".to_string(),
                order_key: "02".to_string(),
                p2mr_program_hex: program.clone(),
                gross_amount_sats: 8_000,
                prior_balance_sats: 0,
                candidate_balance_sats: 8_000,
                onchain_amount_sats: 0,
                settlement_fee_sats: 0,
                carry_forward_balance_sats: 8_000,
                action: PayoutPolicyAction::Accrued,
                state: PayoutMaturityState::Immature,
            },
            PayoutMaturityEntry {
                block_hash: "block-b".to_string(),
                block_height: 11,
                account_type: PayoutPolicyAccountType::Miner,
                recipient_id: "tq1same.alice".to_string(),
                order_key: "01".to_string(),
                p2mr_program_hex: program.clone(),
                gross_amount_sats: 7_000,
                prior_balance_sats: 0,
                candidate_balance_sats: 7_000,
                onchain_amount_sats: 0,
                settlement_fee_sats: 0,
                carry_forward_balance_sats: 7_000,
                action: PayoutPolicyAction::Accrued,
                state: PayoutMaturityState::Immature,
            },
        ];

        let balances = current_carry_forward_balances(&entries);

        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].recipient_id, "tq1same.alice");
        assert_eq!(balances[0].order_key, "01");
        assert_eq!(balances[0].p2mr_program_hex, program);
        assert_eq!(balances[0].balance_sats, 15_000);
    }

    #[test]
    fn carry_forward_replay_preserves_gross_settlement_when_fee_is_disclosed() {
        let entries = vec![PayoutMaturityEntry {
            block_hash: "block-fee".to_string(),
            block_height: 10,
            account_type: PayoutPolicyAccountType::Miner,
            recipient_id: "miner-a".to_string(),
            order_key: "01".to_string(),
            p2mr_program_hex: p2mr_program(1),
            gross_amount_sats: 20_000,
            prior_balance_sats: 0,
            candidate_balance_sats: 20_000,
            onchain_amount_sats: 20_000,
            settlement_fee_sats: 500,
            carry_forward_balance_sats: 0,
            action: PayoutPolicyAction::Onchain,
            state: PayoutMaturityState::Immature,
        }];

        assert!(current_carry_forward_balances(&entries).is_empty());
    }

    #[test]
    fn no_pool_fee_policy_preserves_zero_fee_manifest_and_outputs() {
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 100_003,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 3,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 2,
            newest_share_seq: 2,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 2,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![
                WeightedEntitlement {
                    recipient_id: "miner-a".to_string(),
                    order_key: "01".to_string(),
                    p2mr_program_hex: p2mr_program(1),
                    weight: 1,
                },
                WeightedEntitlement {
                    recipient_id: "miner-b".to_string(),
                    order_key: "02".to_string(),
                    p2mr_program_hex: p2mr_program(2),
                    weight: 2,
                },
            ],
        };

        let (request, policy_manifest) =
            build_policy_coinbase_request(&reward_manifest, &[], &PayoutPolicy::day_one_default())
                .unwrap();
        let coinbase_manifest = build_manifest(request).unwrap();

        assert!(policy_manifest.pool_fee.is_none());
        assert!(policy_manifest
            .accounts
            .iter()
            .all(|account| account.account_type == PayoutPolicyAccountType::Miner));
        assert_eq!(
            coinbase_manifest
                .outputs
                .iter()
                .map(|output| output.amount_sats)
                .sum::<u64>(),
            100_003
        );
        assert!(coinbase_manifest
            .outputs
            .iter()
            .all(|output| output.recipient_id != "pool-fee"));
    }

    #[test]
    fn zero_bps_pool_fee_is_audited_without_onchain_fee_output() {
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 100_003,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 3,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 2,
            newest_share_seq: 2,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 2,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![
                WeightedEntitlement {
                    recipient_id: "miner-a".to_string(),
                    order_key: "01".to_string(),
                    p2mr_program_hex: p2mr_program(1),
                    weight: 1,
                },
                WeightedEntitlement {
                    recipient_id: "miner-b".to_string(),
                    order_key: "02".to_string(),
                    p2mr_program_hex: p2mr_program(2),
                    weight: 2,
                },
            ],
        };
        let mut policy = PayoutPolicy::day_one_default();
        policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 0,
            recipient_id: "pool-fee".to_string(),
            order_key: "99".to_string(),
            p2mr_program_hex: p2mr_program(99),
        });

        let (request, policy_manifest) =
            build_policy_coinbase_request(&reward_manifest, &[], &policy).unwrap();
        let coinbase_manifest = build_manifest(request).unwrap();
        let pool_fee = policy_manifest.pool_fee.as_ref().unwrap();
        let pool_fee_account = policy_manifest
            .accounts
            .iter()
            .find(|account| account.account_type == PayoutPolicyAccountType::PoolFee)
            .unwrap();

        assert_eq!(pool_fee.fee_bps, 0);
        assert_eq!(pool_fee.amount_sats, 0);
        assert_eq!(pool_fee_account.onchain_amount_sats, 0);
        assert_eq!(pool_fee_account.carry_forward_balance_sats, 0);
        assert!(policy_manifest
            .onchain_entitlements
            .iter()
            .all(|entitlement| entitlement.recipient_id != "pool-fee"));
        assert!(coinbase_manifest
            .outputs
            .iter()
            .all(|output| output.recipient_id != "pool-fee"));
        assert_eq!(
            coinbase_manifest
                .outputs
                .iter()
                .map(|output| output.amount_sats)
                .sum::<u64>(),
            reward_manifest.coinbase_value_sats
        );
        assert!(current_carry_forward_balances(&build_maturity_entries(
            "block-zero-fee",
            10,
            &policy_manifest,
        ))
        .iter()
        .all(|balance| balance.recipient_id != "pool-fee"));
    }

    #[test]
    fn pool_fee_bps_rounds_down_and_miners_split_remainder() {
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 100_003,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 3,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 2,
            newest_share_seq: 2,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 2,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![
                WeightedEntitlement {
                    recipient_id: "miner-a".to_string(),
                    order_key: "01".to_string(),
                    p2mr_program_hex: p2mr_program(1),
                    weight: 1,
                },
                WeightedEntitlement {
                    recipient_id: "miner-b".to_string(),
                    order_key: "02".to_string(),
                    p2mr_program_hex: p2mr_program(2),
                    weight: 2,
                },
            ],
        };
        let mut policy = PayoutPolicy::day_one_default();
        policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 125,
            recipient_id: "pool-fee".to_string(),
            order_key: "99".to_string(),
            p2mr_program_hex: p2mr_program(99),
        });

        let (request, policy_manifest) =
            build_policy_coinbase_request(&reward_manifest, &[], &policy).unwrap();
        let coinbase_manifest = build_manifest(request).unwrap();
        let pool_fee = policy_manifest.pool_fee.as_ref().unwrap();
        let accounts = policy_manifest
            .accounts
            .iter()
            .map(|account| {
                (
                    account.recipient_id.as_str(),
                    account.account_type.clone(),
                    account.gross_amount_sats,
                    account.onchain_amount_sats,
                    account.carry_forward_balance_sats,
                )
            })
            .collect::<Vec<_>>();
        let outputs = coinbase_manifest
            .outputs
            .iter()
            .map(|output| (output.recipient_id.as_str(), output.amount_sats))
            .collect::<Vec<_>>();

        assert_eq!(pool_fee.amount_sats, 1_250);
        assert_eq!(
            accounts,
            vec![
                ("miner-a", PayoutPolicyAccountType::Miner, 32_918, 32_918, 0),
                ("miner-b", PayoutPolicyAccountType::Miner, 65_835, 65_835, 0),
                (
                    "pool-fee",
                    PayoutPolicyAccountType::PoolFee,
                    1_250,
                    1_250,
                    0
                ),
            ]
        );
        assert_eq!(
            outputs,
            vec![
                ("miner-a", 32_918),
                ("miner-b", 65_835),
                ("pool-fee", 1_250),
            ]
        );
        assert_eq!(
            coinbase_manifest
                .outputs
                .iter()
                .map(|output| output.amount_sats)
                .sum::<u64>(),
            reward_manifest.coinbase_value_sats
        );
        let maturity_entries = build_maturity_entries("block-with-fee", 10, &policy_manifest);
        assert!(maturity_entries
            .iter()
            .any(|entry| entry.account_type == PayoutPolicyAccountType::PoolFee));
        assert!(current_carry_forward_balances(&maturity_entries)
            .iter()
            .all(|balance| balance.recipient_id != "pool-fee"));
    }

    #[test]
    fn pool_fee_program_work_joins_the_pool_fee_output() {
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 100_000,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 1,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 1,
            newest_share_seq: 1,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 1,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![WeightedEntitlement {
                recipient_id: "miner-a".to_string(),
                order_key: "01".to_string(),
                p2mr_program_hex: p2mr_program(1),
                weight: 1,
            }],
        };
        let mut policy = PayoutPolicy::day_one_default();
        policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 125,
            recipient_id: "miner-a".to_string(),
            order_key: "01".to_string(),
            p2mr_program_hex: p2mr_program(1),
        });

        // The fee recipient's own work is its income: one output, no miner
        // account beside the fee account.
        let (request, policy_manifest) =
            build_policy_coinbase_request(&reward_manifest, &[], &policy).unwrap();
        let pool_fee = policy_manifest.pool_fee.as_ref().unwrap();
        assert_eq!(
            (
                pool_fee.earned_pool_fee_sats,
                pool_fee.swept_dust_liability_sats,
                pool_fee.amount_sats
            ),
            (100_000, 0, 100_000)
        );
        assert_eq!(
            policy_manifest
                .accounts
                .iter()
                .map(|account| (account.account_type.clone(), account.onchain_amount_sats))
                .collect::<Vec<_>>(),
            vec![(PayoutPolicyAccountType::PoolFee, 100_000)]
        );
        let coinbase_manifest = build_manifest(request).unwrap();
        assert_eq!(
            coinbase_manifest
                .outputs
                .iter()
                .map(|output| (output.recipient_id.as_str(), output.amount_sats))
                .collect::<Vec<_>>(),
            vec![("miner-a", 100_000)]
        );
    }

    fn pool_fee_policy_for(p2mr_byte: u8) -> PayoutPolicy {
        let mut policy = PayoutPolicy::day_one_default();
        policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 125,
            recipient_id: "pool-fee".to_string(),
            order_key: "99".to_string(),
            p2mr_program_hex: p2mr_program(p2mr_byte),
        });
        policy
    }

    #[test]
    fn a_window_holding_pool_fee_program_work_builds_and_verifies() {
        let shares = |fee_share_program: u8| {
            vec![
                share(1, "miner-a", "01", 1, 6, 1000),
                share(2, "miner-b", "02", 2, 3, 1000),
                share(3, "miner-f", "03", fee_share_program, 1, 1000),
            ]
        };
        let bundle = build_audit_bundle(
            shares(99),
            found_block(10, 1000),
            vec![],
            pool_fee_policy_for(99),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();

        // Every other miner is paid exactly what it would be paid if that
        // work were an ordinary miner's; the fee output takes the rest.
        let ordinary = apply_payout_policy(
            &build_prism_reward_manifest(&shares(3), &found_block(10, 1000)).unwrap(),
            &[],
            &pool_fee_policy_for(99),
        )
        .unwrap();
        let gross = |manifest: &PayoutPolicyManifest, recipient: &str| {
            manifest
                .accounts
                .iter()
                .find(|account| account.recipient_id == recipient)
                .map(|account| account.gross_amount_sats)
        };
        let policy_manifest = &bundle.payout_policy_manifest;
        for recipient in ["miner-a", "miner-b"] {
            assert_eq!(
                gross(policy_manifest, recipient),
                gross(&ordinary, recipient)
            );
        }
        let earned_fee = 500_000_000 * 125 / 10_000;
        let fee_program_gross = gross(&ordinary, "miner-f").unwrap();
        let pool_fee = policy_manifest.pool_fee.as_ref().unwrap();
        assert_eq!(
            (pool_fee.earned_pool_fee_sats, pool_fee.amount_sats),
            (
                earned_fee + fee_program_gross,
                earned_fee + fee_program_gross
            )
        );
        assert!(policy_manifest.accounts.iter().all(|account| {
            account.account_type == PayoutPolicyAccountType::PoolFee
                || account.p2mr_program_hex != p2mr_program(99)
        }));
        let outputs = &bundle.signed_coinbase_manifest.manifest.outputs;
        assert_eq!(
            outputs
                .iter()
                .filter(|output| output.p2mr_program_hex == p2mr_program(99))
                .count(),
            1
        );
        assert_eq!(
            outputs.iter().map(|output| output.amount_sats).sum::<u64>(),
            500_000_000
        );

        let mut fee_first = pool_fee_policy_for(99);
        fee_first.coinbase_output_policy = CoinbaseOutputPolicy::PoolFeeFirst;
        let hybrid = build_audit_bundle_with_ctv_settlement_options(
            shares(99),
            found_block(10, 1000),
            Vec::new(),
            fee_first,
            50_000,
            SettlementModeConfig {
                max_coinbase_settlement_outputs: 16,
                max_direct_coinbase_outputs: 2,
                max_fanout_recipients_per_transaction: 10,
                reserved_coinbase_outputs: 0,
            },
            None,
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        verify_audit_bundle(&hybrid, &ledger_public_key_hex()).unwrap();
        let first = &hybrid.signed_coinbase_manifest.manifest.outputs[0];
        assert_eq!(
            (first.p2mr_program_hex.as_str(), first.amount_sats),
            (p2mr_program(99).as_str(), earned_fee + fee_program_gross)
        );
    }

    #[test]
    fn pool_fee_program_carry_is_held_and_a_sub_floor_miner_remainder_is_swept() {
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 100_000,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 100,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 2,
            newest_share_seq: 2,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 2,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![
                WeightedEntitlement {
                    recipient_id: "miner-a".to_string(),
                    order_key: "01".to_string(),
                    p2mr_program_hex: p2mr_program(1),
                    weight: 1,
                },
                WeightedEntitlement {
                    recipient_id: "miner-f".to_string(),
                    order_key: "03".to_string(),
                    p2mr_program_hex: p2mr_program(99),
                    weight: 99,
                },
            ],
        };
        // A carry the fee program accrued before it became the fee
        // recipient, and another miner's carry above the floor.
        let prior_balances = vec![
            CarryForwardBalance {
                recipient_id: "miner-f".to_string(),
                order_key: "03".to_string(),
                p2mr_program_hex: p2mr_program(99).to_ascii_uppercase(),
                balance_sats: 5_000,
            },
            CarryForwardBalance {
                recipient_id: "miner-b".to_string(),
                order_key: "02".to_string(),
                p2mr_program_hex: p2mr_program(2),
                balance_sats: 20_000,
            },
        ];

        let manifest =
            apply_payout_policy(&reward_manifest, &prior_balances, &pool_fee_policy_for(99))
                .unwrap();

        // 98,750 sats of miner reward: 97,762 for the fee program's work and
        // 988 for miner-a, below the 14,720 floor, so the pool fee sweeps it
        // and miner-a accrues it.
        let pool_fee = manifest.pool_fee.as_ref().unwrap();
        assert_eq!(
            (
                pool_fee.earned_pool_fee_sats,
                pool_fee.swept_dust_liability_sats,
                pool_fee.amount_sats
            ),
            (1_250 + 97_762, 988, 100_000)
        );
        assert_eq!(
            manifest
                .accounts
                .iter()
                .map(|account| (
                    account.recipient_id.as_str(),
                    account.gross_amount_sats,
                    account.onchain_amount_sats,
                    account.carry_forward_balance_sats,
                ))
                .collect::<Vec<_>>(),
            vec![
                ("miner-a", 988, 0, 988),
                ("miner-b", 0, 0, 20_000),
                ("pool-fee", 100_000, 100_000, 0),
            ]
        );
        assert_eq!(
            manifest.onchain_entitlements,
            vec![WeightedEntitlement {
                recipient_id: "pool-fee".to_string(),
                order_key: "99".to_string(),
                p2mr_program_hex: p2mr_program(99),
                weight: 100_000,
            }]
        );
    }

    /// Fee-program work holding most of the window leaves a small miner value
    /// beside carries it does not shrink. Selection may then drop every
    /// account below the floor and leave too little, or nothing, to carry the
    /// value; the build settles it in the fee output instead of failing.
    #[test]
    fn a_window_dominated_by_pool_fee_program_work_builds_when_selection_falls_short() {
        let gross = |manifest: &PayoutPolicyManifest, recipient: &str| {
            manifest
                .accounts
                .iter()
                .find(|account| account.recipient_id == recipient)
                .map(|account| {
                    (
                        account.gross_amount_sats,
                        account.onchain_amount_sats,
                        account.carry_forward_balance_sats,
                    )
                })
                .unwrap()
        };

        // 90% of the window on the fee program, three larger miners and a
        // hundred small ones whose carries sit just above the 14,720 floor.
        let shares = |fee_share_program: u8| {
            let mut shares = vec![share(1, "operator", "00", fee_share_program, 900_000, 1)];
            for index in 0..3_u8 {
                let order_key = format!("b{index}");
                shares.push(share(
                    2 + u64::from(index),
                    &order_key,
                    &order_key,
                    101 + index,
                    33_300,
                    1,
                ));
            }
            for index in 0..100_u8 {
                let order_key = format!("s{index:03}");
                shares.push(share(
                    5 + u64::from(index),
                    &order_key,
                    &order_key,
                    1 + index,
                    1,
                    1,
                ));
            }
            shares
        };
        let prior_balances = (0..100_u8)
            .map(|index| CarryForwardBalance {
                recipient_id: format!("s{index:03}"),
                order_key: format!("s{index:03}"),
                p2mr_program_hex: p2mr_program(1 + index),
                balance_sats: 14_406,
            })
            .collect::<Vec<_>>();
        let bundle = build_audit_bundle(
            shares(250),
            found_block(1_000_000, 1000),
            prior_balances.clone(),
            pool_fee_policy_for(250),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        let manifest = &bundle.payout_policy_manifest;
        // 493,750,000 sats of miner reward: 444,375,000 for the fee program's
        // work leaves 49,375,000. Each small miner's share of it falls below
        // the floor, and the larger miners' 49,325,625 cannot carry it alone,
        // so they are paid in full and the pool fee sweeps 49,375.
        let pool_fee = manifest.pool_fee.as_ref().unwrap();
        assert_eq!(
            (
                pool_fee.earned_pool_fee_sats,
                pool_fee.swept_dust_liability_sats,
                pool_fee.amount_sats
            ),
            (6_250_000 + 444_375_000, 49_375, 450_674_375)
        );
        for index in 0..3 {
            assert_eq!(
                gross(manifest, &format!("b{index}")),
                (16_441_875, 16_441_875, 0)
            );
        }
        for index in 0..100 {
            let (gross_sats, onchain_sats, carry_sats) = gross(manifest, &format!("s{index:03}"));
            assert!(gross_sats == 493 || gross_sats == 494, "{gross_sats}");
            assert_eq!(
                (onchain_sats, carry_sats),
                (0, 14_406 + i128::from(gross_sats))
            );
        }
        let outputs = &bundle.signed_coinbase_manifest.manifest.outputs;
        assert_eq!(outputs.len(), 4);
        assert_eq!(
            outputs.iter().map(|output| output.amount_sats).sum::<u64>(),
            500_000_000
        );
        // The same work as an ordinary miner's keeps the larger value to
        // allocate, and selection covers it.
        let ordinary = apply_payout_policy(
            &build_prism_reward_manifest(&shares(249), &found_block(1_000_000, 1000)).unwrap(),
            &prior_balances,
            &pool_fee_policy_for(250),
        )
        .unwrap();
        assert_eq!(ordinary.pool_fee.unwrap().swept_dust_liability_sats, 0);

        // Selection drops every account: two miners hold 15,000 each, but
        // the 20,000 left after the fee program's work gives each 10,000.
        let shares = vec![
            share(1, "operator", "00", 250, 49_373, 1),
            share(2, "miner-a", "01", 1, 1, 1),
            share(3, "miner-b", "02", 2, 1, 1),
        ];
        let prior_balances = [1_u8, 2]
            .into_iter()
            .map(|byte| CarryForwardBalance {
                recipient_id: format!("miner-{}", if byte == 1 { "a" } else { "b" }),
                order_key: format!("{byte:02}"),
                p2mr_program_hex: p2mr_program(byte),
                balance_sats: 5_000,
            })
            .collect::<Vec<_>>();
        let bundle = build_audit_bundle(
            shares,
            found_block(1_000_000, 1000),
            prior_balances,
            pool_fee_policy_for(250),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        let manifest = &bundle.payout_policy_manifest;
        let pool_fee = manifest.pool_fee.as_ref().unwrap();
        assert_eq!(
            (pool_fee.swept_dust_liability_sats, pool_fee.amount_sats),
            (20_000, 500_000_000)
        );
        assert_eq!(gross(manifest, "miner-a"), (10_000, 0, 15_000));
        assert_eq!(gross(manifest, "miner-b"), (10_000, 0, 15_000));
    }

    #[test]
    fn pool_fee_bps_above_one_hundred_percent_is_rejected() {
        let reward_manifest = PrismRewardManifest {
            schema: "qbit.prism.reward-manifest.v1".to_string(),
            block_height: 10,
            coinbase_value_sats: 100_000,
            network_difficulty: 1,
            window_multiplier: PRISM_WINDOW_MULTIPLIER,
            requested_window_weight: 8,
            counted_window_weight: 1,
            anchor_job_issued_at_ms: 1,
            anchor_share_seq: 1,
            newest_share_seq: 1,
            oldest_share_seq: 1,
            cut: None,
            included_share_count: 1,
            share_slice_digest_hex: "00".repeat(32),
            shares: Vec::new(),
            entitlements: vec![WeightedEntitlement {
                recipient_id: "miner-a".to_string(),
                order_key: "01".to_string(),
                p2mr_program_hex: p2mr_program(1),
                weight: 1,
            }],
        };
        let mut policy = PayoutPolicy::day_one_default();
        policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 10_001,
            recipient_id: "pool-fee".to_string(),
            order_key: "99".to_string(),
            p2mr_program_hex: p2mr_program(99),
        });

        assert!(matches!(
            apply_payout_policy(&reward_manifest, &[], &policy),
            Err(PrismError::PoolFeeBpsTooHigh { fee_bps: 10_001 })
        ));
    }

    #[test]
    fn qbit_coinbase_maturity_is_one_thousand_blocks() {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let reward_manifest =
            build_prism_reward_manifest(&fixture.shares, &fixture.found_block).unwrap();
        let (_request, policy_manifest) = build_policy_coinbase_request(
            &reward_manifest,
            &power_law_prior_balances(),
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        let entries = build_maturity_entries("block-a", 200, &policy_manifest);

        let almost_mature = update_maturity_states(&entries, 1_199);
        assert!(almost_mature
            .iter()
            .all(|entry| entry.state == PayoutMaturityState::Immature));

        let mature = update_maturity_states(&entries, 1_200);
        assert!(mature
            .iter()
            .all(|entry| entry.state == PayoutMaturityState::Mature));
    }

    #[test]
    fn current_carry_forward_balances_replays_active_deltas() {
        let account = |block_hash: &str,
                       block_height: u64,
                       gross_amount_sats: u64,
                       prior_balance_sats: i128,
                       onchain_amount_sats: u64,
                       balance: i128| {
            PayoutMaturityEntry {
                block_hash: block_hash.to_string(),
                block_height,
                account_type: PayoutPolicyAccountType::Miner,
                recipient_id: "miner-a".to_string(),
                order_key: "01".to_string(),
                p2mr_program_hex: p2mr_program(1),
                gross_amount_sats,
                prior_balance_sats,
                candidate_balance_sats: prior_balance_sats + i128::from(gross_amount_sats),
                onchain_amount_sats,
                settlement_fee_sats: 0,
                carry_forward_balance_sats: balance,
                action: if onchain_amount_sats > 0 {
                    PayoutPolicyAction::Onchain
                } else {
                    PayoutPolicyAction::Accrued
                },
                state: PayoutMaturityState::Immature,
            }
        };
        let block_a = account("block-a", 101, 100, 0, 0, 100);
        let block_b = account("block-b", 102, 50, 100, 0, 150);

        let balances = current_carry_forward_balances(&[block_a.clone(), block_b.clone()]);

        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].balance_sats, 150);

        let mut reversed_a = block_a;
        reversed_a.state = PayoutMaturityState::Reversed;
        let balances_after_reorg = current_carry_forward_balances(&[reversed_a, block_b.clone()]);

        assert_eq!(balances_after_reorg.len(), 1);
        assert_eq!(balances_after_reorg[0].balance_sats, 50);

        let mut reversed_b = block_b;
        reversed_b.state = PayoutMaturityState::Reversed;
        assert!(current_carry_forward_balances(&[reversed_b]).is_empty());

        let accrued = account("block-c", 103, 100, 0, 0, 100);
        let paid_down = account("block-d", 104, 0, 100, 100, 0);
        assert!(current_carry_forward_balances(&[accrued, paid_down]).is_empty());
    }

    #[test]
    fn current_carry_forward_balances_preserves_overpayment_debt_after_reorg() {
        let account = |block_hash: &str,
                       block_height: u64,
                       gross_amount_sats: u64,
                       prior_balance_sats: i128,
                       onchain_amount_sats: u64,
                       balance: i128| {
            PayoutMaturityEntry {
                block_hash: block_hash.to_string(),
                block_height,
                account_type: PayoutPolicyAccountType::Miner,
                recipient_id: "miner-a".to_string(),
                order_key: "01".to_string(),
                p2mr_program_hex: p2mr_program(1),
                gross_amount_sats,
                prior_balance_sats,
                candidate_balance_sats: prior_balance_sats + i128::from(gross_amount_sats),
                onchain_amount_sats,
                settlement_fee_sats: 0,
                carry_forward_balance_sats: balance,
                action: if onchain_amount_sats > 0 {
                    PayoutPolicyAction::Onchain
                } else {
                    PayoutPolicyAction::Accrued
                },
                state: PayoutMaturityState::Immature,
            }
        };
        let mut block_a = account("block-a", 101, 100, 0, 0, 100);
        let block_b = account("block-b", 102, 50, 100, 0, 150);
        let block_c = account("block-c", 103, 25, 150, 120, 55);

        assert_eq!(
            current_carry_forward_balances(&[block_a.clone(), block_b.clone(), block_c.clone()])[0]
                .balance_sats,
            55
        );

        block_a.state = PayoutMaturityState::Reversed;
        let active_entries = vec![block_a, block_b, block_c];
        let balances = current_carry_forward_balances(&active_entries);

        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].balance_sats, -45);

        let display_balances = owed_balances_for_display(&active_entries);
        assert_eq!(display_balances[0].balance_sats, 0);
    }

    #[test]
    fn maturity_entry_deserialization_requires_replay_amounts() {
        let legacy_without_replay_amounts = r#"{
            "block_hash": "block-a",
            "block_height": 101,
            "recipient_id": "miner-a",
            "order_key": "01",
            "p2mr_program_hex": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "onchain_amount_sats": 0,
            "carry_forward_balance_sats": 100,
            "action": "accrued",
            "state": "immature"
        }"#;

        let err =
            serde_json::from_str::<PayoutMaturityEntry>(legacy_without_replay_amounts).unwrap_err();

        assert!(
            err.to_string().contains("gross_amount_sats"),
            "legacy maturity entries must not silently replay with zero gross amount: {err}"
        );
    }

    #[test]
    fn reorg_reverses_immature_entries_and_reconverges_on_new_chain() {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let reward_manifest =
            build_prism_reward_manifest(&fixture.shares, &fixture.found_block).unwrap();
        let (_request, policy_manifest) = build_policy_coinbase_request(
            &reward_manifest,
            &power_law_prior_balances(),
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        let block_a_entries = build_maturity_entries("block-a", 200, &policy_manifest);
        assert!(!current_carry_forward_balances(&block_a_entries).is_empty());

        let reversed =
            reverse_disconnected_blocks(&block_a_entries, &[String::from("block-a")], 1_199)
                .unwrap();
        assert!(reversed
            .iter()
            .all(|entry| entry.state == PayoutMaturityState::Reversed));
        assert!(current_carry_forward_balances(&reversed).is_empty());

        let block_b_entries = build_maturity_entries("block-b", 200, &policy_manifest);
        let mut combined = reversed;
        combined.extend(block_b_entries.clone());
        assert_eq!(
            current_carry_forward_balances(&combined),
            current_carry_forward_balances(&block_b_entries)
        );
    }

    #[test]
    fn multi_block_disconnect_reverses_only_disconnected_immature_blocks() {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let reward_manifest =
            build_prism_reward_manifest(&fixture.shares, &fixture.found_block).unwrap();
        let (_request, policy_manifest) = build_policy_coinbase_request(
            &reward_manifest,
            &power_law_prior_balances(),
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        let mut entries = build_maturity_entries("block-a", 200, &policy_manifest);
        entries.extend(build_maturity_entries("block-b", 201, &policy_manifest));
        entries.extend(build_maturity_entries("block-c", 202, &policy_manifest));

        let reversed = reverse_disconnected_blocks(
            &entries,
            &[String::from("block-a"), String::from("block-b")],
            1_199,
        )
        .unwrap();

        assert!(reversed
            .iter()
            .filter(|entry| entry.block_hash == "block-a" || entry.block_hash == "block-b")
            .all(|entry| entry.state == PayoutMaturityState::Reversed));
        assert!(reversed
            .iter()
            .filter(|entry| entry.block_hash == "block-c")
            .all(|entry| entry.state == PayoutMaturityState::Immature));
    }

    #[test]
    fn disconnect_processing_is_idempotent_for_already_reversed_entries() {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let reward_manifest =
            build_prism_reward_manifest(&fixture.shares, &fixture.found_block).unwrap();
        let (_request, policy_manifest) = build_policy_coinbase_request(
            &reward_manifest,
            &power_law_prior_balances(),
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        let entries = build_maturity_entries("block-a", 200, &policy_manifest);
        let once =
            reverse_disconnected_blocks(&entries, &[String::from("block-a")], 1_199).unwrap();
        let twice = reverse_disconnected_blocks(&once, &[String::from("block-a")], 1_199).unwrap();

        assert_eq!(once, twice);
    }

    #[test]
    fn matured_entries_cannot_be_reversed_silently() {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let reward_manifest =
            build_prism_reward_manifest(&fixture.shares, &fixture.found_block).unwrap();
        let (_request, policy_manifest) = build_policy_coinbase_request(
            &reward_manifest,
            &power_law_prior_balances(),
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        let entries = update_maturity_states(
            &build_maturity_entries("block-a", 200, &policy_manifest),
            1_200,
        );

        assert!(matches!(
            reverse_disconnected_blocks(&entries, &[String::from("block-a")], 1_200),
            Err(PrismError::MaturePayoutDisconnect { .. })
        ));
    }

    #[test]
    fn audit_bundle_verifier_recomputes_manifests_and_matches_coinbase_hex() {
        let bundle = power_law_audit_bundle();
        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();

        assert_eq!(report.schema, "qbit.prism.audit-verification-report.v1");
        assert_eq!(report.block_height, 200);
        assert_eq!(report.coinbase_value_sats, 500_000_000);
        assert_eq!(report.min_output_sats, 14_720);
        assert_eq!(report.onchain_output_count, 3);
        assert_eq!(report.accrued_account_count, 3);
        assert_eq!(
            report.coinbase_tx_hex,
            bundle.signed_coinbase_manifest.manifest.coinbase_tx_hex
        );
        assert_eq!(report.reward_manifest_sha256_hex.len(), 64);
        assert_eq!(report.payout_policy_manifest_sha256_hex.len(), 64);
        assert_eq!(report.prism_audit_commitment_leaf_hex.len(), 64);
        assert!(bundle.witness_merkle_leaves_hex.is_empty());
        assert_eq!(
            bundle.audit_commitment_leaves_hex,
            vec![report.prism_audit_commitment_leaf_hex.clone()]
        );
        assert_eq!(
            report.audit_commitment_root_hex,
            bundle.signed_coinbase_manifest.manifest.witness_nonce_hex
        );
        assert_eq!(report.coinbase_manifest_sha256_hex.len(), 64);
        assert_eq!(report.audit_bundle_sha256_hex.len(), 64);

        let uppercase_coinbase = report.coinbase_tx_hex.to_ascii_uppercase();
        assert!(verify_audit_bundle_against_coinbase_tx_hex(
            &bundle,
            &uppercase_coinbase,
            &ledger_public_key_hex()
        )
        .is_ok());
    }

    #[test]
    fn audit_bundle_verifier_recomputes_coinbase_with_witness_leaves() {
        let witness_leaves = vec!["11".repeat(32)];
        let bundle = build_audit_bundle_with_coinbase_options(
            vec![share(1, "miner-a", "01", 1, 10, 1000)],
            found_block(10, 1000),
            Vec::new(),
            PayoutPolicy::day_one_default(),
            Some("aaaaaaaa".to_string()),
            witness_leaves.clone(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        let expected_audit_leaf = prism_audit_commitment_leaf_hex(
            &bundle.reward_manifest,
            &bundle.payout_policy_manifest,
        )
        .unwrap();
        assert_eq!(bundle.witness_merkle_leaves_hex, witness_leaves);
        assert_eq!(
            bundle.audit_commitment_leaves_hex,
            vec![expected_audit_leaf.clone()]
        );
        assert_eq!(
            bundle.audit_commitment_root_hex.as_deref(),
            Some(expected_audit_leaf.as_str())
        );
        assert_eq!(
            bundle.signed_coinbase_manifest.manifest.witness_nonce_hex,
            expected_audit_leaf
        );
        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        assert_eq!(
            report.audit_commitment_root_hex,
            bundle.signed_coinbase_manifest.manifest.witness_nonce_hex
        );

        let mut tampered_root = bundle.clone();
        tampered_root.audit_commitment_root_hex = Some("00".repeat(32));
        assert!(matches!(
            verify_audit_bundle(&tampered_root, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch {
                artifact: "audit_commitment_root"
            })
        ));

        let mut tampered = bundle;
        tampered.audit_commitment_leaves_hex = vec!["22".repeat(32)];
        assert!(matches!(
            verify_audit_bundle(&tampered, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch {
                artifact: "audit_commitment_leaves"
            })
        ));
    }

    #[test]
    fn audit_bundle_coinbase_witness_commitment_uses_consensus_leaves_and_audit_nonce() {
        let actual_template_wtxid = "11".repeat(32);
        let bundle = build_audit_bundle_with_coinbase_options(
            vec![share(1, "miner-a", "01", 1, 10, 1000)],
            found_block(10, 1000),
            Vec::new(),
            PayoutPolicy::day_one_default(),
            Some("aaaaaaaa".to_string()),
            vec![actual_template_wtxid.clone()],
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        let manifest = &bundle.signed_coinbase_manifest.manifest;
        let expected_audit_leaf = prism_audit_commitment_leaf_hex(
            &bundle.reward_manifest,
            &bundle.payout_policy_manifest,
        )
        .unwrap();

        assert_eq!(
            bundle.witness_merkle_leaves_hex,
            vec![actual_template_wtxid]
        );
        assert!(!bundle
            .witness_merkle_leaves_hex
            .iter()
            .any(|leaf| leaf == &expected_audit_leaf));
        assert_eq!(
            bundle.audit_commitment_leaves_hex,
            vec![expected_audit_leaf.clone()]
        );
        assert_eq!(manifest.witness_nonce_hex, expected_audit_leaf);
        assert_ne!(manifest.witness_nonce_hex, "00".repeat(32));
        assert_eq!(
            manifest.witness_commitment_script_hex,
            consensus_witness_commitment_script_hex(
                &bundle.witness_merkle_leaves_hex,
                &manifest.witness_nonce_hex,
            )
        );
    }

    #[test]
    fn audit_bundle_can_build_and_verify_hybrid_ctv_settlement() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 100_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };

        let bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            PayoutPolicy::day_one_default(),
            50_000,
            config,
            None,
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        let decision = bundle.settlement_mode_decision.as_ref().unwrap();
        assert_eq!(decision.mode, SettlementMode::HybridCoinbaseCtvFanout);
        assert_eq!(decision.direct_recipient_count, 1);
        assert_eq!(decision.fanout_recipient_count, 1);
        let fanout_set = bundle.ctv_fanout_manifest_set.as_ref().unwrap();
        assert_eq!(fanout_set.fanout_count, 1);
        assert_eq!(fanout_set.covenant_output_value_sats, 40_000);
        assert_eq!(
            fanout_set.manifests[0].parent_coinbase_tx_hex,
            bundle.signed_coinbase_manifest.manifest.coinbase_tx_hex
        );
        assert!(bundle.witness_merkle_leaves_hex.is_empty());
        assert!(bundle
            .audit_commitment_leaves_hex
            .iter()
            .any(|leaf| { leaf == &fanout_set.manifests[0].commitment_witness_leaf_hex }));
        let expected_audit_root = audit_commitment_root_hex(&bundle.audit_commitment_leaves_hex)
            .expect("audit commitment leaves are valid");
        assert_eq!(
            bundle.audit_commitment_root_hex.as_deref(),
            Some(expected_audit_root.as_str())
        );
        assert_eq!(
            bundle.signed_coinbase_manifest.manifest.witness_nonce_hex,
            expected_audit_root
        );
        assert_eq!(
            bundle
                .signed_coinbase_manifest
                .manifest
                .outputs
                .iter()
                .map(|output| (output.recipient_id.as_str(), output.amount_sats))
                .collect::<Vec<_>>(),
            vec![("miner-a", 60_000), ("ctv-fanout-0", 40_000)]
        );

        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        assert_eq!(report.coinbase_value_sats, 100_000);
        assert_eq!(report.onchain_output_count, 2);
    }

    #[test]
    fn audit_bundle_can_build_and_verify_hybrid_ctv_settlement_with_fanout_fee() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 100_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };
        let fee_policy = FanoutFeeRatePolicy::new(1_000, 10_000);
        let expected_fee = estimate_ctv_fanout_fee_sats(1, &fee_policy).unwrap();

        let bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            PayoutPolicy::day_one_default(),
            50_000,
            config,
            Some(fee_policy),
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        let miner_b = bundle
            .payout_policy_manifest
            .accounts
            .iter()
            .find(|account| account.recipient_id == "miner-b")
            .unwrap();
        assert_eq!(miner_b.onchain_amount_sats, 40_000);
        assert_eq!(miner_b.settlement_fee_sats, expected_fee);
        assert_eq!(miner_b.carry_forward_balance_sats, 0);
        assert_eq!(
            bundle
                .payout_policy_manifest
                .onchain_entitlements
                .iter()
                .map(|entitlement| entitlement.weight)
                .sum::<u128>(),
            100_000
        );

        let fanout_set = bundle.ctv_fanout_manifest_set.as_ref().unwrap();
        let fanout = &fanout_set.manifests[0];
        let output = &fanout.precommitment.outputs[0];
        assert_eq!(fanout_set.covenant_output_value_sats, 40_000);
        assert_eq!(fanout_set.fanout_fee_sats, expected_fee);
        assert_eq!(output.gross_amount_sats, 40_000);
        assert_eq!(output.fee_sats, expected_fee);
        assert_eq!(output.amount_sats, 40_000 - expected_fee);
        assert_eq!(
            fanout.precommitment.fanout_output_sum_sats + fanout.precommitment.fanout_fee_sats,
            fanout.covenant_output_value_sats
        );

        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        assert_eq!(report.coinbase_value_sats, 100_000);
        assert_eq!(report.onchain_output_count, 2);
    }

    fn pool_fee_first_payout_policy(fee_bps: u16) -> PayoutPolicy {
        let mut payout_policy = PayoutPolicy::day_one_default();
        payout_policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps,
            recipient_id: "pool-fee".to_string(),
            order_key: "zzzzzzzz".to_string(),
            p2mr_program_hex: "ff".repeat(32),
        });
        payout_policy.coinbase_output_policy = CoinbaseOutputPolicy::PoolFeeFirst;
        payout_policy
    }

    #[test]
    fn canonical_policy_keeps_payout_policy_serialization_bytes() {
        let policy_json = serde_json::to_value(PayoutPolicy::day_one_default()).unwrap();
        assert!(policy_json.get("coinbase_output_policy").is_none());

        let manifest = apply_payout_policy(
            &build_prism_reward_manifest(
                &[share(1, "miner-a", "01", 1, 3, 1000)],
                &found_block(5, 1000),
            )
            .unwrap(),
            &[],
            &PayoutPolicy::day_one_default(),
        )
        .unwrap();
        assert_eq!(
            manifest.coinbase_output_policy,
            CoinbaseOutputPolicy::Canonical
        );
        let manifest_json = serde_json::to_value(&manifest).unwrap();
        assert!(manifest_json.get("coinbase_output_policy").is_none());
    }

    #[test]
    fn unknown_coinbase_output_policy_values_are_rejected() {
        let mut policy_json = serde_json::to_value(PayoutPolicy::day_one_default()).unwrap();
        policy_json["coinbase_output_policy"] = serde_json::json!("fee-first");
        assert!(serde_json::from_value::<PayoutPolicy>(policy_json.clone()).is_err());

        policy_json["coinbase_output_policy"] = serde_json::json!("pool-fee-first");
        let decoded = serde_json::from_value::<PayoutPolicy>(policy_json).unwrap();
        assert_eq!(
            decoded.coinbase_output_policy,
            CoinbaseOutputPolicy::PoolFeeFirst
        );
    }

    #[test]
    fn pool_fee_first_pins_positive_fee_at_vout_zero_in_plain_bundle() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };

        let bundle = build_audit_bundle(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            pool_fee_first_payout_policy(200),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        assert_eq!(
            bundle.payout_policy_manifest.coinbase_output_policy,
            CoinbaseOutputPolicy::PoolFeeFirst
        );
        let manifest_bytes =
            canonical_payout_policy_manifest_bytes(&bundle.payout_policy_manifest).unwrap();
        assert!(String::from_utf8(manifest_bytes)
            .unwrap()
            .contains("\"coinbase_output_policy\":\"pool-fee-first\""));
        assert_eq!(
            bundle
                .signed_coinbase_manifest
                .manifest
                .outputs
                .iter()
                .map(|output| (output.recipient_id.as_str(), output.amount_sats))
                .collect::<Vec<_>>(),
            vec![
                ("pool-fee", 20_000),
                ("miner-a", 588_000),
                ("miner-b", 392_000)
            ]
        );

        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        assert_eq!(
            report.coinbase_output_policy,
            CoinbaseOutputPolicy::PoolFeeFirst
        );
        let report_json = serde_json::to_value(&report).unwrap();
        assert_eq!(
            report_json.get("coinbase_output_policy"),
            Some(&serde_json::json!("pool-fee-first"))
        );
    }

    #[test]
    fn pool_fee_first_pins_sub_floor_fee_direct_at_vout_zero_in_hybrid_ctv() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 2,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };

        let bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            pool_fee_first_payout_policy(200),
            50_000,
            config,
            None,
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        // The 20,000-sat fee is below the 50,000-sat direct floor yet still
        // settles as a direct output at vout 0.
        let decision = bundle.settlement_mode_decision.as_ref().unwrap();
        assert_eq!(decision.mode, SettlementMode::HybridCoinbaseCtvFanout);
        assert!(decision
            .direct_recipients
            .iter()
            .any(|recipient| recipient.recipient_id == "pool-fee"));
        assert!(decision.fanout_chunks.iter().all(|chunk| chunk
            .recipients
            .iter()
            .all(|recipient| recipient.recipient_id != "pool-fee")));
        assert!(decision
            .reason
            .contains("pinned by the coinbase output policy"));

        assert_eq!(
            bundle
                .signed_coinbase_manifest
                .manifest
                .outputs
                .iter()
                .map(|output| (output.recipient_id.as_str(), output.amount_sats))
                .collect::<Vec<_>>(),
            vec![
                ("pool-fee", 20_000),
                ("miner-a", 588_000),
                ("ctv-fanout-0", 392_000)
            ]
        );

        let fanout_set = bundle.ctv_fanout_manifest_set.as_ref().unwrap();
        assert_eq!(fanout_set.manifests[0].parent_coinbase_vout, 2);

        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        assert_eq!(report.onchain_output_count, 3);
        assert_eq!(
            report.coinbase_output_policy,
            CoinbaseOutputPolicy::PoolFeeFirst
        );
    }

    #[test]
    fn pool_fee_first_keeps_fee_direct_when_direct_selection_would_exclude_it() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };

        let bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            pool_fee_first_payout_policy(200),
            50_000,
            config,
            None,
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        // Amount-priority selection alone would pick a miner for the single
        // direct slot; the policy hands that slot to the fee instead.
        let decision = bundle.settlement_mode_decision.as_ref().unwrap();
        assert_eq!(decision.mode, SettlementMode::HybridCoinbaseCtvFanout);
        assert_eq!(
            decision
                .direct_recipients
                .iter()
                .map(|recipient| recipient.recipient_id.as_str())
                .collect::<Vec<_>>(),
            vec!["pool-fee"]
        );
        assert_eq!(decision.fanout_recipient_count, 2);
        assert_eq!(
            bundle
                .signed_coinbase_manifest
                .manifest
                .outputs
                .iter()
                .map(|output| output.recipient_id.as_str())
                .collect::<Vec<_>>(),
            vec!["pool-fee", "ctv-fanout-0"]
        );
        assert_eq!(
            bundle.ctv_fanout_manifest_set.as_ref().unwrap().manifests[0].parent_coinbase_vout,
            1
        );

        verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
    }

    #[test]
    fn pool_fee_first_fails_when_the_fee_slot_cannot_fit_the_output_budget() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 1,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };
        let shares = vec![
            share(1, "miner-a", "01", 1, 3, 1000),
            share(2, "miner-b", "02", 2, 2, 1000),
        ];

        // Canonical settlement fits the same recipients into the one-output
        // budget as a single fanout chunk.
        let mut canonical_policy = pool_fee_first_payout_policy(200);
        canonical_policy.coinbase_output_policy = CoinbaseOutputPolicy::Canonical;
        build_audit_bundle_with_ctv_settlement_options(
            shares.clone(),
            found_block.clone(),
            Vec::new(),
            canonical_policy,
            2_000_000,
            config,
            None,
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        // Reserving the direct fee slot overflows the budget and job
        // construction fails instead of demoting the fee.
        let err = build_audit_bundle_with_ctv_settlement_options(
            shares,
            found_block,
            Vec::new(),
            pool_fee_first_payout_policy(200),
            2_000_000,
            config,
            None,
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap_err();

        assert!(matches!(err, PrismError::SettlementModeSelection { .. }));
        assert!(err.to_string().contains("more than 1"));
    }

    #[test]
    fn pool_fee_first_with_zero_fee_output_behaves_canonically() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };

        let bundle = build_audit_bundle(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            pool_fee_first_payout_policy(0),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        assert_eq!(
            bundle
                .payout_policy_manifest
                .pool_fee
                .as_ref()
                .unwrap()
                .amount_sats,
            0
        );
        assert_eq!(
            bundle
                .signed_coinbase_manifest
                .manifest
                .outputs
                .iter()
                .map(|output| output.recipient_id.as_str())
                .collect::<Vec<_>>(),
            vec!["miner-a", "miner-b"]
        );
        verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
    }

    #[test]
    fn pool_fee_first_without_a_pool_fee_policy_is_rejected() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let mut policy = PayoutPolicy::day_one_default();
        policy.coinbase_output_policy = CoinbaseOutputPolicy::PoolFeeFirst;

        let err = build_audit_bundle(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            policy,
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap_err();

        assert!(matches!(err, PrismError::PoolFeeFirstRequiresPoolFee));
    }

    #[test]
    fn verifier_rejects_pool_fee_first_bundle_without_a_pool_fee_policy() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };

        // A canonical no-fee bundle stamped as pool-fee-first after the fact
        // must not verify: the committed policy has no pool-fee manifest to
        // honor, which is distinct from a configured zero-bps fee.
        let mut bundle = build_audit_bundle(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            PayoutPolicy::day_one_default(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        bundle.payout_policy.coinbase_output_policy = CoinbaseOutputPolicy::PoolFeeFirst;
        bundle.payout_policy_manifest.coinbase_output_policy = CoinbaseOutputPolicy::PoolFeeFirst;

        let err = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap_err();
        assert!(matches!(err, PrismError::PoolFeeFirstRequiresPoolFee));
    }

    #[test]
    fn verifier_rejects_pool_fee_first_bundle_whose_fee_output_is_not_first() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };
        let mut canonical_policy = pool_fee_first_payout_policy(200);
        canonical_policy.coinbase_output_policy = CoinbaseOutputPolicy::Canonical;

        // Canonical construction routes the sub-floor fee into the fanout
        // chunk. Stamping the bundle as pool-fee-first afterwards must not
        // verify: the committed policy demands a direct vout-0 fee output.
        let mut bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            canonical_policy,
            50_000,
            config,
            None,
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        bundle.payout_policy.coinbase_output_policy = CoinbaseOutputPolicy::PoolFeeFirst;
        bundle.payout_policy_manifest.coinbase_output_policy = CoinbaseOutputPolicy::PoolFeeFirst;

        let err = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap_err();
        assert!(matches!(
            err,
            PrismError::AuditMismatch {
                artifact: "coinbase_output_policy"
            }
        ));
    }

    #[test]
    fn verifier_rejects_policy_downgrade_of_pool_fee_first_bundle() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };

        let mut bundle = build_audit_bundle(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            pool_fee_first_payout_policy(200),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        bundle.payout_policy.coinbase_output_policy = CoinbaseOutputPolicy::Canonical;
        bundle.payout_policy_manifest.coinbase_output_policy = CoinbaseOutputPolicy::Canonical;

        // The commitment leaves were built over the pool-fee-first manifest,
        // so a canonical downgrade breaks the audit commitment chain.
        let err = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap_err();
        assert!(matches!(
            err,
            PrismError::AuditMismatch {
                artifact: "audit_commitment_leaves"
            }
        ));
    }

    #[test]
    fn ctv_fanout_fee_charges_pool_fee_output() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };
        let fee_policy = FanoutFeeRatePolicy::new(1_000, 12_000);
        let expected_fanout_fee = estimate_ctv_fanout_fee_sats(2, &fee_policy).unwrap();
        let mut payout_policy = PayoutPolicy::day_one_default();
        payout_policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 200,
            recipient_id: "pool-fee".to_string(),
            order_key: "zzzzzzzz".to_string(),
            p2mr_program_hex: "ff".repeat(32),
        });

        let bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            payout_policy,
            50_000,
            config,
            Some(fee_policy),
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        let pool_fee = bundle.payout_policy_manifest.pool_fee.as_ref().unwrap();
        assert_eq!(pool_fee.amount_sats, 20_000);
        let pool_fee_account = bundle
            .payout_policy_manifest
            .accounts
            .iter()
            .find(|account| account.account_type == PayoutPolicyAccountType::PoolFee)
            .unwrap();
        assert_eq!(pool_fee_account.onchain_amount_sats, 20_000);
        assert!(pool_fee_account.settlement_fee_sats > 0);

        let miner_b = bundle
            .payout_policy_manifest
            .accounts
            .iter()
            .find(|account| account.recipient_id == "miner-b")
            .unwrap();
        assert_eq!(miner_b.onchain_amount_sats, 392_000);
        assert!(miner_b.settlement_fee_sats > 0);

        let fanout_set = bundle.ctv_fanout_manifest_set.as_ref().unwrap();
        let fanout = &fanout_set.manifests[0];
        assert_eq!(fanout_set.fanout_count, 1);
        assert_eq!(fanout.precommitment.outputs.len(), 2);
        assert_eq!(fanout.precommitment.anchor_vout, None);
        assert_eq!(fanout_set.fanout_fee_sats, expected_fanout_fee);
        assert_eq!(
            fanout.precommitment.fanout_output_sum_sats + fanout.precommitment.fanout_fee_sats,
            fanout.covenant_output_value_sats
        );

        let miner_output = fanout
            .precommitment
            .outputs
            .iter()
            .find(|output| output.recipient_id == "miner-b")
            .unwrap();
        assert_eq!(miner_output.gross_amount_sats, 392_000);
        assert_eq!(miner_output.fee_sats, miner_b.settlement_fee_sats);
        assert_eq!(miner_output.amount_sats, 392_000 - miner_output.fee_sats);

        let pool_fee_output = fanout
            .precommitment
            .outputs
            .iter()
            .find(|output| output.recipient_id == "pool-fee")
            .unwrap();
        assert_eq!(pool_fee_output.gross_amount_sats, 20_000);
        assert_eq!(
            pool_fee_output.fee_sats,
            pool_fee_account.settlement_fee_sats
        );
        assert_eq!(
            pool_fee_output.amount_sats,
            20_000 - pool_fee_output.fee_sats
        );
        assert_eq!(
            miner_output.fee_sats + pool_fee_output.fee_sats,
            expected_fanout_fee
        );
    }

    #[test]
    fn ctv_fanout_fee_charges_pool_only_fanout_chunk() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 2,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };
        let fee_policy = FanoutFeeRatePolicy::new(1_000, 12_000);
        let expected_fanout_fee = estimate_ctv_fanout_fee_sats(1, &fee_policy).unwrap();
        let mut payout_policy = PayoutPolicy::day_one_default();
        payout_policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 200,
            recipient_id: "pool-fee".to_string(),
            order_key: "zzzzzzzz".to_string(),
            p2mr_program_hex: "ff".repeat(32),
        });

        let bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            payout_policy,
            300_000,
            config,
            Some(fee_policy),
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();

        let decision = bundle.settlement_mode_decision.as_ref().unwrap();
        assert_eq!(decision.direct_recipient_count, 2);
        assert_eq!(decision.fanout_recipient_count, 1);

        let fanout_set = bundle.ctv_fanout_manifest_set.as_ref().unwrap();
        let fanout = &fanout_set.manifests[0];
        assert_eq!(fanout_set.fanout_fee_sats, expected_fanout_fee);
        assert_eq!(fanout.precommitment.fanout_fee_sats, expected_fanout_fee);
        assert_eq!(fanout.precommitment.anchor_vout, None);
        assert_eq!(fanout.precommitment.outputs.len(), 1);
        assert_eq!(fanout.covenant_output_value_sats, 20_000);
        assert_eq!(
            fanout.precommitment.fanout_output_sum_sats + fanout.precommitment.fanout_fee_sats,
            fanout.covenant_output_value_sats
        );

        let pool_fee_output = &fanout.precommitment.outputs[0];
        assert_eq!(pool_fee_output.recipient_id, "pool-fee");
        assert_eq!(pool_fee_output.gross_amount_sats, 20_000);
        assert_eq!(pool_fee_output.fee_sats, expected_fanout_fee);
        assert_eq!(pool_fee_output.amount_sats, 20_000 - expected_fanout_fee);

        let pool_fee_account = bundle
            .payout_policy_manifest
            .accounts
            .iter()
            .find(|account| account.account_type == PayoutPolicyAccountType::PoolFee)
            .unwrap();
        assert_eq!(pool_fee_account.settlement_fee_sats, expected_fanout_fee);

        for miner in ["miner-a", "miner-b"] {
            let account = bundle
                .payout_policy_manifest
                .accounts
                .iter()
                .find(|account| account.recipient_id == miner)
                .unwrap();
            assert_eq!(account.settlement_fee_sats, 0);
        }

        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        assert_eq!(report.coinbase_value_sats, 1_000_000);
        assert_eq!(report.onchain_output_count, 3);
    }

    /// Until #934 was fixed this block was refused: under canonical order
    /// the pool fee's 20,000 was alone in a fanout whose fee, at this rate,
    /// is 134,000. The builder now makes the fee output direct. It takes one
    /// of the two direct slots, so miner-b is paid through a fanout and
    /// bears that fanout's fee.
    #[test]
    fn ctv_fanout_fee_that_would_make_a_pool_only_chunk_dust_makes_the_fee_output_direct() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 2,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };
        let fee_policy = FanoutFeeRatePolicy::new(1_000_000, 10_000);
        let mut payout_policy = PayoutPolicy::day_one_default();
        payout_policy.pool_fee_policy = Some(PoolFeePolicy {
            fee_bps: 200,
            recipient_id: "pool-fee".to_string(),
            order_key: "zzzzzzzz".to_string(),
            p2mr_program_hex: "ff".repeat(32),
        });

        let bundle = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            payout_policy,
            300_000,
            config,
            Some(fee_policy),
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();

        let decision = bundle.settlement_mode_decision.as_ref().unwrap();
        assert_eq!(
            decision
                .direct_recipients
                .iter()
                .map(|recipient| (recipient.recipient_id.as_str(), recipient.amount_sats))
                .collect::<Vec<_>>(),
            vec![("miner-a", 588_000), ("pool-fee", 20_000)]
        );
        let fanout_set = bundle.ctv_fanout_manifest_set.as_ref().unwrap();
        assert_eq!(
            fanout_set
                .manifests
                .iter()
                .flat_map(|manifest| &manifest.precommitment.outputs)
                .map(|output| (
                    output.recipient_id.as_str(),
                    output.gross_amount_sats,
                    output.fee_sats,
                    output.amount_sats
                ))
                .collect::<Vec<_>>(),
            vec![("miner-b", 392_000, 134_000, 258_000)]
        );
        // Canonical order, with no pinned first output: the fee output is
        // last, where its order key puts it.
        assert_eq!(
            bundle
                .signed_coinbase_manifest
                .manifest
                .outputs
                .iter()
                .map(|output| (output.recipient_id.as_str(), output.amount_sats))
                .collect::<Vec<_>>(),
            vec![
                ("miner-a", 588_000),
                ("ctv-fanout-0", 392_000),
                ("pool-fee", 20_000)
            ]
        );
    }

    #[test]
    fn audit_bundle_rejects_fanout_fee_that_pushes_recipient_below_floor() {
        let found_block = FoundBlock {
            block_height: 101,
            coinbase_value_sats: 100_000,
            network_difficulty: 5,
            anchor_job_issued_at_ms: 1000,
        };
        let config = SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        };
        let fee_policy = FanoutFeeRatePolicy::new(1_000_000, 10_000);

        let err = build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "miner-a", "01", 1, 3, 1000),
                share(2, "miner-b", "02", 2, 2, 1000),
            ],
            found_block,
            Vec::new(),
            PayoutPolicy::day_one_default(),
            50_000,
            config,
            Some(fee_policy),
            Some("aaaaaaaa".to_string()),
            Vec::new(),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            PrismError::SettlementModeSelection { reason }
                if reason.contains("fanout fee would push a recipient below")
        ));
    }

    #[test]
    fn audit_bundle_verifier_rejects_missing_prism_audit_commitment_leaf() {
        let mut bundle = power_law_audit_bundle();
        let audit_leaf = prism_audit_commitment_leaf_hex(
            &bundle.reward_manifest,
            &bundle.payout_policy_manifest,
        )
        .unwrap();
        assert!(bundle.audit_commitment_leaves_hex.contains(&audit_leaf));
        bundle
            .audit_commitment_leaves_hex
            .retain(|leaf| leaf != &audit_leaf);

        assert!(matches!(
            verify_audit_bundle(&bundle, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch {
                artifact: "audit_commitment_leaves"
            })
        ));
    }

    #[test]
    fn ledger_attestation_binds_block_height_and_coinbase_value() {
        let bundle = power_law_audit_bundle();

        let mut replayed_height = bundle.clone();
        let mut wrong_height_manifest = bundle.reward_manifest.clone();
        wrong_height_manifest.block_height += 1;
        replayed_height.ledger_window_attestation = build_ledger_window_attestation(
            &wrong_height_manifest,
            &replayed_height.prior_balances,
            &ledger_signing_key(),
        )
        .unwrap();
        assert!(matches!(
            verify_audit_bundle(&replayed_height, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch {
                artifact: "ledger_attestation_scope"
            })
        ));

        let mut replayed_value = bundle.clone();
        let mut wrong_value_manifest = bundle.reward_manifest.clone();
        wrong_value_manifest.coinbase_value_sats += 1;
        replayed_value.ledger_window_attestation = build_ledger_window_attestation(
            &wrong_value_manifest,
            &replayed_value.prior_balances,
            &ledger_signing_key(),
        )
        .unwrap();
        assert!(matches!(
            verify_audit_bundle(&replayed_value, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch {
                artifact: "ledger_attestation_scope"
            })
        ));
    }

    #[test]
    fn verifier_rejects_unexpected_coinbase_value() {
        let bundle = power_law_audit_bundle();
        let report = verify_audit_bundle_against_coinbase_tx_hex_and_expected_coinbase_value(
            &bundle,
            &bundle.signed_coinbase_manifest.manifest.coinbase_tx_hex,
            &ledger_public_key_hex(),
            500_000_000,
        )
        .unwrap();
        assert_eq!(report.coinbase_value_sats, 500_000_000);

        assert!(matches!(
            verify_audit_bundle_against_coinbase_tx_hex_and_expected_coinbase_value(
                &bundle,
                &bundle.signed_coinbase_manifest.manifest.coinbase_tx_hex,
                &ledger_public_key_hex(),
                500_000_001,
            ),
            Err(PrismError::ExpectedCoinbaseValueMismatch {
                expected_coinbase_value_sats: 500_000_001,
                actual_coinbase_value_sats: 500_000_000,
            })
        ));
    }

    #[test]
    fn audit_bundle_verifier_accepts_coinbase_script_sig_suffix() {
        let fixture = load_policy_fixture(include_str!(
            "../fixtures/power-law-accrual.prism-fixture.json"
        ));
        let suffix = "111111112222222222222222".to_string();
        let bundle = build_audit_bundle_with_coinbase_script_sig_suffix(
            fixture.shares,
            fixture.found_block,
            power_law_prior_balances(),
            PayoutPolicy::day_one_default(),
            Some(suffix.clone()),
            &manifest_signing_key(),
            &ledger_signing_key(),
        )
        .unwrap();
        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();

        assert_eq!(
            bundle.coinbase_script_sig_suffix_hex.as_deref(),
            Some(suffix.as_str())
        );
        assert_eq!(
            bundle
                .signed_coinbase_manifest
                .manifest
                .coinbase_script_sig_suffix_hex,
            suffix
        );
        assert!(bundle
            .signed_coinbase_manifest
            .manifest
            .coinbase_script_sig_hex
            .ends_with(&suffix));
        assert!(report.coinbase_tx_hex.contains(&suffix));
    }

    #[test]
    fn audit_bundle_verifier_rejects_tampered_share_window() {
        let mut bundle = power_law_audit_bundle();
        bundle.shares[0].share_difficulty += 1;

        assert!(matches!(
            verify_audit_bundle(&bundle, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch {
                artifact: "reward_manifest"
            })
        ));
    }

    #[test]
    fn audit_bundle_verifier_rejects_tampered_payout_policy_manifest() {
        let mut bundle = power_law_audit_bundle();
        bundle.payout_policy_manifest.accounts[0].gross_amount_sats += 1;

        assert!(matches!(
            verify_audit_bundle(&bundle, &ledger_public_key_hex()),
            Err(PrismError::AuditMismatch {
                artifact: "payout_policy_manifest"
            })
        ));
    }

    #[test]
    fn audit_bundle_verifier_rejects_tampered_signed_coinbase_manifest() {
        let mut bundle = power_law_audit_bundle();
        bundle.signed_coinbase_manifest.manifest.outputs[0].amount_sats += 1;

        assert!(matches!(
            verify_audit_bundle(&bundle, &ledger_public_key_hex()),
            Err(PrismError::Builder(
                BuilderError::SignatureVerificationFailed
            ))
        ));
    }

    #[test]
    fn audit_bundle_verifier_rejects_wrong_onchain_coinbase_hex() {
        let bundle = power_law_audit_bundle();

        assert!(matches!(
            verify_audit_bundle_against_coinbase_tx_hex(&bundle, "00", &ledger_public_key_hex()),
            Err(PrismError::AuditCoinbaseTxMismatch)
        ));
    }
}
