//! The audit verifier binds each CTV fanout output's fee to its recipient.
//!
//! A pool signs its own bundles, so it can pay a fanout chunk's recipients
//! anything whose sums still hold, and build the covenant, commitment leaf
//! and coinbase to match. It can also list other fanout chunks in the
//! settlement decision than the ones it built, so that the fee accounting
//! charges other fees. These tests do both with the public builders, the way
//! a pool would, and take the result through `verify_audit_bundle` and
//! through the `qbit-prism-audit-verify` binary a miner runs. Where the
//! builders refuse what a pool could still write by hand, a test states the
//! precommitment itself and commits to it as the builders would.
//!
//!   cargo test -p qbit-prism --test audit_fanout_output_fees

use qbit_pool_builder::{
    build_signed_manifest, CoinbaseBuildRequest, ManifestSigningKey, WeightedEntitlement,
};
use qbit_prism::{
    apply_estimated_proportional_fanout_fee, audit_commitment_root_hex,
    build_audit_bundle_with_ctv_settlement_options, build_ctv_fanout_manifest_from_precommitment,
    build_ctv_fanout_manifest_set, canonical_ctv_fanout_precommitment_bytes,
    canonical_payout_policy_manifest_bytes, estimate_ctv_fanout_fee_sats,
    prepare_ctv_fanout_precommitment, prism_audit_commitment_leaf_hex, verify_audit_bundle,
    verify_ctv_fanout_manifest_set, AcceptedShare, AuditBundle, CtvFanoutPayout,
    CtvFanoutPrecommitment, CtvFanoutPrecommitmentInput, FanoutFeeRatePolicy, FoundBlock,
    PayoutPolicy, PrismError, SettlementFanoutChunk, SettlementMode, SettlementModeConfig,
    SettlementRecipient, CTV_FANOUT_COMMITMENT_LEAF_TAG,
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, process::Command};

/// A fanout output's fee is not the one the payout policy manifest records
/// for its recipient.
const OUTPUT_FEE: &str = "ctv_fanout_output_fee";
/// The settlement decision does not list as many fanout chunks as it counts.
const CHUNK_COUNT: &str = "ctv_fanout_chunk_count";
/// A fanout chunk in the settlement decision does not list the recipients
/// its manifest's outputs pay.
const CHUNK_RECIPIENTS: &str = "ctv_fanout_chunk_recipients";
/// The fanout output at vout 0 does not pay its gross amount less its fee.
const OUTPUT_0_NET_AMOUNT: &str = "fanout output 0 gross amount must equal amount plus fee";

fn manifest_signing_key() -> ManifestSigningKey {
    ManifestSigningKey::from_seed_hex(&"42".repeat(32)).unwrap()
}

fn ledger_signing_key() -> ManifestSigningKey {
    ManifestSigningKey::from_seed_hex(&"43".repeat(32)).unwrap()
}

fn ledger_public_key_hex() -> String {
    ledger_signing_key().public_key_hex()
}

fn share(
    share_seq: u64,
    miner_id: &str,
    order_key: &str,
    p2mr_byte: u8,
    weight: u128,
) -> AcceptedShare {
    AcceptedShare {
        share_seq,
        share_id: format!("share-{share_seq}"),
        miner_id: miner_id.to_string(),
        order_key: order_key.to_string(),
        p2mr_program_hex: hex::encode([p2mr_byte; 32]),
        share_difficulty: weight,
        network_difficulty: 10,
        template_height: 100,
        job_id: "job-1000".to_string(),
        job_issued_at_ms: 1000,
        accepted_at_ms: 1000,
        ntime: 1_800_000_000,
        credit_policy: None,
    }
}

/// A 1,000,000 sat block split 5:3:2. miner-a is paid by the coinbase;
/// miner-b (300,000) and miner-c (200,000) share one fanout chunk.
fn honest_bundle(fee_policy: Option<FanoutFeeRatePolicy>) -> AuditBundle {
    let bundle = build_audit_bundle_with_ctv_settlement_options(
        vec![
            share(1, "miner-a", "01", 1, 5),
            share(2, "miner-b", "02", 2, 3),
            share(3, "miner-c", "03", 3, 2),
        ],
        FoundBlock {
            block_height: 101,
            coinbase_value_sats: 1_000_000,
            network_difficulty: 10,
            anchor_job_issued_at_ms: 1000,
        },
        Vec::new(),
        PayoutPolicy::day_one_default(),
        400_000,
        SettlementModeConfig {
            max_coinbase_settlement_outputs: 16,
            max_direct_coinbase_outputs: 1,
            max_fanout_recipients_per_transaction: 10,
            reserved_coinbase_outputs: 0,
        },
        fee_policy,
        Some("aaaaaaaa".to_string()),
        Vec::new(),
        &manifest_signing_key(),
        &ledger_signing_key(),
    )
    .unwrap();

    let decision = bundle.settlement_mode_decision.as_ref().unwrap();
    assert_eq!(decision.mode, SettlementMode::HybridCoinbaseCtvFanout);
    assert_eq!(decision.direct_recipients.len(), 1);
    assert_eq!(decision.direct_recipients[0].recipient_id, "miner-a");
    assert_eq!(decision.fanout_chunks.len(), 1);
    let payouts = fanout_payouts(&bundle);
    assert_eq!(
        payouts
            .iter()
            .map(|payout| (payout.recipient_id.as_str(), payout.gross_amount_sats))
            .collect::<Vec<_>>(),
        vec![("miner-b", 300_000), ("miner-c", 200_000)]
    );
    bundle
}

/// The bundle's single fanout chunk, as the payouts it was built from.
fn fanout_payouts(bundle: &AuditBundle) -> Vec<CtvFanoutPayout> {
    let set = bundle.ctv_fanout_manifest_set.as_ref().unwrap();
    assert_eq!(set.manifests.len(), 1);
    set.manifests[0]
        .precommitment
        .outputs
        .iter()
        .map(|output| CtvFanoutPayout {
            recipient_id: output.recipient_id.clone(),
            order_key: output.order_key.clone(),
            p2mr_program_hex: output.p2mr_program_hex.clone(),
            gross_amount_sats: output.gross_amount_sats,
            fee_sats: output.fee_sats,
            amount_sats: output.amount_sats,
        })
        .collect()
}

fn recorded_fee_sats(bundle: &AuditBundle, recipient_id: &str) -> u64 {
    bundle
        .payout_policy_manifest
        .accounts
        .iter()
        .find(|account| account.recipient_id == recipient_id)
        .unwrap()
        .settlement_fee_sats
}

/// The bundle a pool gets by paying the fanout chunk's recipients `payouts`
/// instead: a fanout template and covenant for them, the commitment leaf and
/// root that follow, a coinbase paying that covenant under the pool's own
/// signature, and the fanout manifest spending it. The shares, the ledger
/// attestation, the payout policy manifest with its commitment leaf, the
/// settlement decision and the fee policy are those of `honest`.
fn bundle_paying_fanout(honest: &AuditBundle, payouts: Vec<CtvFanoutPayout>) -> AuditBundle {
    bundle_stating_fanout(honest, payouts, |_| {})
}

/// A precommitment's hash and the commitment leaf of that hash, as the
/// builders derive them: the leaf is what the coinbase commits to.
fn precommitment_commitments(precommitment: &CtvFanoutPrecommitment) -> (String, String) {
    let precommitment_sha256 =
        Sha256::digest(canonical_ctv_fanout_precommitment_bytes(precommitment).unwrap());
    let mut leaf_preimage = CTV_FANOUT_COMMITMENT_LEAF_TAG.as_bytes().to_vec();
    leaf_preimage.extend_from_slice(&precommitment_sha256);
    (
        hex::encode(precommitment_sha256),
        hex::encode(Sha256::digest(leaf_preimage)),
    )
}

/// [`bundle_paying_fanout`], with the precommitment the builders made for
/// `payouts` passed through `restate` before anything commits to it. The
/// transactions, the covenant and every sum are those of `payouts`; what
/// `restate` writes is what the coinbase commits to and the manifest shows.
/// A pool can do this for any field that is in no transaction, an output's
/// gross amount among them, whether or not the builders would accept it.
fn bundle_stating_fanout(
    honest: &AuditBundle,
    payouts: Vec<CtvFanoutPayout>,
    restate: impl Fn(&mut CtvFanoutPrecommitment),
) -> AuditBundle {
    let honest_precommitment =
        &honest.ctv_fanout_manifest_set.as_ref().unwrap().manifests[0].precommitment;
    let prepared = prepare_ctv_fanout_precommitment(CtvFanoutPrecommitmentInput {
        block_height: honest_precommitment.block_height,
        chunk_index: 0,
        chunk_count: 1,
        coinbase_value_sats: honest_precommitment.coinbase_value_sats,
        settlement_mode: honest_precommitment.settlement_mode.clone(),
        reward_manifest_sha256_hex: honest_precommitment.reward_manifest_sha256_hex.clone(),
        payout_policy_manifest_sha256_hex: hex::encode(Sha256::digest(
            canonical_payout_policy_manifest_bytes(&honest.payout_policy_manifest).unwrap(),
        )),
        payouts,
    })
    .unwrap();
    // This file's derivation of the two commitments is the builders' own.
    assert_eq!(
        precommitment_commitments(&prepared.precommitment),
        (
            prepared.precommitment_sha256_hex.clone(),
            prepared.commitment_witness_leaf_hex.clone()
        )
    );
    let mut stated = prepared.precommitment.clone();
    restate(&mut stated);
    let (stated_sha256_hex, stated_leaf_hex) = precommitment_commitments(&stated);

    let leaves = vec![
        honest.audit_commitment_leaves_hex[0].clone(),
        stated_leaf_hex.clone(),
    ];
    let root = audit_commitment_root_hex(&leaves).unwrap();
    let mut entitlements = honest
        .settlement_mode_decision
        .as_ref()
        .unwrap()
        .direct_recipients
        .iter()
        .map(|recipient| WeightedEntitlement {
            recipient_id: recipient.recipient_id.clone(),
            order_key: recipient.order_key.clone(),
            p2mr_program_hex: recipient.p2mr_program_hex.clone(),
            weight: u128::from(recipient.amount_sats),
        })
        .collect::<Vec<_>>();
    entitlements.push(WeightedEntitlement {
        recipient_id: prepared.covenant_recipient_id.clone(),
        order_key: prepared.covenant_order_key.clone(),
        p2mr_program_hex: prepared.covenant_p2mr_program_hex.clone(),
        weight: u128::from(prepared.covenant_output_value_sats),
    });
    let signed_coinbase_manifest = build_signed_manifest(
        CoinbaseBuildRequest {
            block_height: honest.reward_manifest.block_height,
            coinbase_value_sats: honest.reward_manifest.coinbase_value_sats,
            entitlements,
            witness_nonce_hex: Some(root.clone()),
            witness_merkle_leaves_hex: honest.witness_merkle_leaves_hex.clone(),
            coinbase_script_sig_suffix_hex: honest.coinbase_script_sig_suffix_hex.clone(),
            pinned_first_output: None,
        },
        &manifest_signing_key(),
    )
    .unwrap();
    let covenant_vout = signed_coinbase_manifest
        .manifest
        .outputs
        .iter()
        .find(|output| output.recipient_id == prepared.covenant_recipient_id)
        .unwrap()
        .vout;
    let manifest = build_ctv_fanout_manifest_from_precommitment(
        prepared.precommitment,
        signed_coinbase_manifest.manifest.coinbase_tx_hex.clone(),
        u32::try_from(covenant_vout).unwrap(),
    )
    .unwrap();

    // The set's own fields are sums and identities that restating leaves
    // alone, so only its manifest takes the stated precommitment.
    let mut fanout_set = build_ctv_fanout_manifest_set(vec![manifest]).unwrap();
    fanout_set.manifests[0].precommitment = stated;
    fanout_set.manifests[0].precommitment_sha256_hex = stated_sha256_hex;
    fanout_set.manifests[0].commitment_witness_leaf_hex = stated_leaf_hex;

    let mut bundle = honest.clone();
    bundle.audit_commitment_leaves_hex = leaves;
    bundle.audit_commitment_root_hex = Some(root);
    bundle.ctv_fanout_manifest_set = Some(fanout_set);
    bundle.signed_coinbase_manifest = signed_coinbase_manifest;
    bundle
}

/// Runs `qbit-prism-audit-verify` on `bundle` against the bundle's own
/// coinbase, as a miner holding the mined coinbase would.
fn run_audit_verify(bundle: &AuditBundle, label: &str) -> std::process::Output {
    let bundle_path = std::env::temp_dir().join(format!(
        "qbit-prism-audit-fanout-output-fees-{label}-{}.json",
        std::process::id()
    ));
    fs::write(&bundle_path, serde_json::to_vec(bundle).unwrap()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_qbit-prism-audit-verify"))
        .arg(&bundle_path)
        .arg("--coinbase-tx-hex")
        .arg(&bundle.signed_coinbase_manifest.manifest.coinbase_tx_hex)
        .arg("--ledger-writer-public-key-hex")
        .arg(ledger_public_key_hex())
        .arg("--expected-coinbase-value-sats")
        .arg(bundle.found_block.coinbase_value_sats.to_string())
        .output()
        .unwrap();
    let _ = fs::remove_file(&bundle_path);
    output
}

fn assert_verifies(bundle: &AuditBundle, label: &str) {
    verify_audit_bundle(bundle, &ledger_public_key_hex()).unwrap();
    let output = run_audit_verify(bundle, label);
    assert!(
        output.status.success(),
        "{label}: stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The library refuses `bundle` as a mismatch in `artifact`, and the binary
/// refuses it with the message a miner reads for that artifact.
fn assert_refused(bundle: &AuditBundle, artifact: &str, label: &str) {
    match verify_audit_bundle(bundle, &ledger_public_key_hex()) {
        Err(PrismError::AuditMismatch { artifact: refused }) => {
            assert_eq!(refused, artifact, "{label}")
        }
        Err(other) => panic!("{label}: refused for another reason: {other}"),
        Ok(_) => panic!("{label}: the bundle verified"),
    }
    let output = run_audit_verify(bundle, label);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{label}: the binary accepted it");
    assert!(output.stdout.is_empty(), "{label}: a report was printed");
    assert!(
        stderr.contains(&format!("audit bundle mismatch in {artifact}")),
        "{label}: stderr: {stderr}"
    );
}

/// The forged bundle states the honest bundle's sums and policy manifest.
fn assert_same_sums(forged: &AuditBundle, honest: &AuditBundle) {
    let forged_set = forged.ctv_fanout_manifest_set.as_ref().unwrap();
    let honest_set = honest.ctv_fanout_manifest_set.as_ref().unwrap();
    assert_eq!(
        forged_set.covenant_output_value_sats,
        honest_set.covenant_output_value_sats
    );
    assert_eq!(forged.payout_policy_manifest, honest.payout_policy_manifest);
    assert_eq!(
        forged.settlement_mode_decision,
        honest.settlement_mode_decision
    );
    assert_eq!(forged.ctv_fanout_fee_policy, honest.ctv_fanout_fee_policy);
    for (forged, honest) in forged_set.manifests[0]
        .precommitment
        .outputs
        .iter()
        .zip(&honest_set.manifests[0].precommitment.outputs)
    {
        assert_eq!(forged.recipient_id, honest.recipient_id);
        assert_eq!(forged.gross_amount_sats, honest.gross_amount_sats);
        assert_eq!(
            forged.amount_sats + forged.fee_sats,
            forged.gross_amount_sats
        );
    }
}

#[test]
fn audit_verify_refuses_a_fanout_fee_the_policy_manifest_does_not_record() {
    let honest = honest_bundle(Some(FanoutFeeRatePolicy::new(1_000, 12_000)));
    let payouts = fanout_payouts(&honest);
    let miner_b_fee = recorded_fee_sats(&honest, "miner-b");
    let miner_c_fee = recorded_fee_sats(&honest, "miner-c");
    assert!(miner_b_fee > miner_c_fee && miner_c_fee > 1);
    assert_eq!(recorded_fee_sats(&honest, "miner-a"), 0);
    assert_eq!(payouts[0].fee_sats, miner_b_fee);
    assert_eq!(payouts[1].fee_sats, miner_c_fee);
    assert_verifies(&honest, "honest-fee");
    // Rebuilding the honest payouts gives the honest bundle back, so what
    // the verifier refuses below is the moved fee and nothing else.
    assert_eq!(bundle_paying_fanout(&honest, payouts.clone()), honest);

    // miner-b pays part of miner-c's fee, then all of it. Each output still
    // pays its gross amount minus the fee it states, and the fanout's fee,
    // output sum and covenant value are the honest ones.
    for moved_sats in [1, miner_c_fee] {
        let mut forged_payouts = payouts.clone();
        forged_payouts[0].fee_sats += moved_sats;
        forged_payouts[0].amount_sats -= moved_sats;
        forged_payouts[1].fee_sats -= moved_sats;
        forged_payouts[1].amount_sats += moved_sats;
        let forged = bundle_paying_fanout(&honest, forged_payouts);

        assert_same_sums(&forged, &honest);
        let forged_set = forged.ctv_fanout_manifest_set.as_ref().unwrap();
        let honest_set = honest.ctv_fanout_manifest_set.as_ref().unwrap();
        assert_eq!(forged_set.fanout_fee_sats, honest_set.fanout_fee_sats);
        assert_eq!(
            forged_set.fanout_output_sum_sats,
            honest_set.fanout_output_sum_sats
        );
        assert_refused(&forged, OUTPUT_FEE, &format!("fee-moved-{moved_sats}"));
    }
}

#[test]
fn audit_verify_refuses_fanout_fees_without_a_fee_policy() {
    let honest = honest_bundle(None);
    let payouts = fanout_payouts(&honest);
    assert!(honest.ctv_fanout_fee_policy.is_none());
    assert!(honest
        .payout_policy_manifest
        .accounts
        .iter()
        .all(|account| account.settlement_fee_sats == 0));
    assert!(payouts.iter().all(|payout| payout.fee_sats == 0));
    assert_verifies(&honest, "honest-no-fee-policy");
    assert_eq!(bundle_paying_fanout(&honest, payouts.clone()), honest);

    // No fee policy is in the bundle, so no recipient owes a fanout fee.
    // The forged fanout takes one anyway: 1 sat from miner-b alone, then
    // 5,000 sats from each recipient. The covenant value is unchanged.
    for (label, fees) in [("one-sat", [1, 0]), ("both", [5_000, 5_000])] {
        let mut forged_payouts = payouts.clone();
        for (payout, fee_sats) in forged_payouts.iter_mut().zip(fees) {
            payout.fee_sats = fee_sats;
            payout.amount_sats -= fee_sats;
        }
        let forged = bundle_paying_fanout(&honest, forged_payouts);

        assert_same_sums(&forged, &honest);
        assert_eq!(
            forged
                .ctv_fanout_manifest_set
                .as_ref()
                .unwrap()
                .fanout_fee_sats,
            fees.iter().sum::<u64>()
        );
        assert_refused(&forged, OUTPUT_FEE, &format!("no-fee-policy-{label}"));
    }
}

fn fanout_chunk(chunk_index: usize, recipients: Vec<SettlementRecipient>) -> SettlementFanoutChunk {
    SettlementFanoutChunk {
        chunk_index,
        recipient_count: recipients.len(),
        amount_sats: recipients
            .iter()
            .map(|recipient| recipient.amount_sats)
            .sum(),
        recipients,
    }
}

/// The bundle a pool gets by listing `chunks` in the settlement decision in
/// place of the chunk it built, and charging what the fanout fee accounting
/// makes of that list: the payout policy manifest records those fees, its
/// commitment leaf follows, and the fanout's outputs carry them. The one
/// fanout manifest still pays miner-b and miner-c, each its gross amount
/// less the fee recorded for it.
fn bundle_listing_chunks(honest: &AuditBundle, chunks: Vec<SettlementFanoutChunk>) -> AuditBundle {
    let mut bundle = honest.clone();
    let mut charged_sats = BTreeMap::new();
    if let Some(fee_policy) = &bundle.ctv_fanout_fee_policy {
        for chunk in &chunks {
            let fees = apply_estimated_proportional_fanout_fee(
                &chunk.recipients,
                bundle.payout_policy_manifest.min_output_sats,
                fee_policy,
            )
            .unwrap();
            assert!(fees.carry_forward_recipients.is_empty());
            for recipient in fees.payable_recipients {
                charged_sats.insert(recipient.recipient_id, recipient.fee_sats);
            }
        }
    }
    let charged = |recipient_id: &str| charged_sats.get(recipient_id).copied().unwrap_or(0);
    bundle
        .settlement_mode_decision
        .as_mut()
        .unwrap()
        .fanout_chunks = chunks;
    for account in &mut bundle.payout_policy_manifest.accounts {
        account.settlement_fee_sats = charged(&account.recipient_id);
    }
    bundle.audit_commitment_leaves_hex[0] =
        prism_audit_commitment_leaf_hex(&bundle.reward_manifest, &bundle.payout_policy_manifest)
            .unwrap();
    let mut payouts = fanout_payouts(honest);
    for payout in &mut payouts {
        payout.fee_sats = charged(&payout.recipient_id);
        payout.amount_sats = payout.gross_amount_sats - payout.fee_sats;
    }
    bundle_paying_fanout(&bundle, payouts)
}

#[test]
fn audit_verify_refuses_a_fanout_chunk_list_its_manifests_do_not_pay() {
    let fee_policy = FanoutFeeRatePolicy::new(1_000, 12_000);
    let honest = honest_bundle(Some(fee_policy));
    let decision = honest.settlement_mode_decision.as_ref().unwrap();
    let honest_chunks = decision.fanout_chunks.clone();
    let miner_a = decision.direct_recipients[0].clone();
    let miner_b = honest_chunks[0].recipients[0].clone();
    let miner_c = honest_chunks[0].recipients[1].clone();
    assert_eq!(
        (miner_b.recipient_id.as_str(), miner_c.recipient_id.as_str()),
        ("miner-b", "miner-c")
    );
    // No share, account or output belongs to this recipient.
    let phantom = SettlementRecipient {
        recipient_id: "phantom".to_string(),
        order_key: "99".to_string(),
        p2mr_program_hex: hex::encode([9; 32]),
        amount_sats: 1_000_000_000_000,
    };
    let honest_fees = (
        recorded_fee_sats(&honest, "miner-b"),
        recorded_fee_sats(&honest, "miner-c"),
    );
    // What one recipient alone in a chunk is charged: the whole fee of a
    // one-output fanout, which is more than miner-c's share of the real one.
    let lone_fee = estimate_ctv_fanout_fee_sats(1, &fee_policy).unwrap();
    assert!(honest_fees.0 > 0 && honest_fees.1 > 0 && lone_fee > honest_fees.1);
    assert_verifies(&honest, "honest-chunks");
    // Listing the honest chunk gives the honest bundle back, so what the
    // verifier refuses below is the chunk list and nothing else.
    assert_eq!(
        bundle_listing_chunks(&honest, honest_chunks.clone()),
        honest
    );
    let recorded_fees = |bundle: &AuditBundle| {
        (
            recorded_fee_sats(bundle, "miner-b"),
            recorded_fee_sats(bundle, "miner-c"),
        )
    };

    // The phantom takes miner-b's fee and miner-c is listed alone in a second
    // chunk, so miner-b pays nothing and miner-c a whole fanout's fee. One
    // fanout manifest exists, as the decision still counts.
    let forged = bundle_listing_chunks(
        &honest,
        vec![
            fanout_chunk(0, vec![miner_b.clone(), phantom.clone()]),
            fanout_chunk(1, vec![miner_c.clone()]),
        ],
    );
    assert_eq!(recorded_fees(&forged), (0, lone_fee));
    assert_refused(&forged, CHUNK_COUNT, "phantom-and-second-chunk");

    // One chunk, as counted, that leaves miner-b out: the same two fees.
    let forged = bundle_listing_chunks(&honest, vec![fanout_chunk(0, vec![miner_c.clone()])]);
    assert_eq!(recorded_fees(&forged), (0, lone_fee));
    assert_refused(&forged, CHUNK_RECIPIENTS, "recipient-left-out");

    // One chunk that adds the phantom to both recipients: it is charged the
    // fee, and neither of them any.
    let forged = bundle_listing_chunks(
        &honest,
        vec![fanout_chunk(
            0,
            vec![miner_b.clone(), miner_c.clone(), phantom],
        )],
    );
    assert_eq!(recorded_fees(&forged), (0, 0));
    assert_refused(&forged, CHUNK_RECIPIENTS, "phantom-added");

    // The honest chunk, and a second one listing miner-a, whom the coinbase
    // pays in full: the policy manifest records a fanout fee no output takes.
    let forged = bundle_listing_chunks(
        &honest,
        vec![honest_chunks[0].clone(), fanout_chunk(1, vec![miner_a])],
    );
    assert_eq!(recorded_fees(&forged), honest_fees);
    assert_eq!(recorded_fee_sats(&forged, "miner-a"), lone_fee);
    assert_refused(&forged, CHUNK_COUNT, "direct-recipient-listed");

    // With no fee policy nothing is charged from the chunk list. It must
    // still state the gross amount each output settles.
    let honest = honest_bundle(None);
    let mut miner_b_overstated = miner_b;
    miner_b_overstated.amount_sats += 1;
    let forged = bundle_listing_chunks(
        &honest,
        vec![fanout_chunk(0, vec![miner_b_overstated, miner_c])],
    );
    assert_eq!(
        forged.ctv_fanout_manifest_set,
        honest.ctv_fanout_manifest_set
    );
    assert_refused(&forged, CHUNK_RECIPIENTS, "gross-amount-overstated");
}

#[test]
fn audit_verify_refuses_net_amounts_swapped_between_fanout_recipients() {
    // At this rate the chunk's fee is 2 sats, and its proportional split
    // charges miner-b and miner-c 1 sat each on different gross amounts.
    let honest = honest_bundle(Some(FanoutFeeRatePolicy::new(10, 10_000)));
    let payouts = fanout_payouts(&honest);
    let (miner_b, miner_c) = (&payouts[0], &payouts[1]);
    assert_eq!(miner_b.fee_sats, miner_c.fee_sats);
    assert_eq!(miner_b.fee_sats, recorded_fee_sats(&honest, "miner-b"));
    assert!(miner_b.fee_sats > 0 && miner_b.amount_sats > miner_c.amount_sats);
    assert_verifies(&honest, "honest-equal-fees");
    assert_eq!(bundle_paying_fanout(&honest, payouts.clone()), honest);

    // The fanout transaction pays miner-b what miner-c is owed and miner-c
    // what miner-b is owed. The builders make the transactions and the
    // covenant for those two amounts when told gross amounts that fit them;
    // the precommitment then states the gross amounts the policy manifest
    // entitles the two to, which is the only form the coverage accepts.
    let mut swapped = payouts.clone();
    swapped[0].amount_sats = miner_c.amount_sats;
    swapped[0].gross_amount_sats = miner_c.amount_sats + miner_b.fee_sats;
    swapped[1].amount_sats = miner_b.amount_sats;
    swapped[1].gross_amount_sats = miner_b.amount_sats + miner_c.fee_sats;
    let forged = bundle_stating_fanout(&honest, swapped, |precommitment| {
        precommitment.outputs[0].gross_amount_sats = miner_b.gross_amount_sats;
        precommitment.outputs[1].gross_amount_sats = miner_c.gross_amount_sats;
    });

    // Only the two net amounts differ from the honest bundle's fanout: every
    // sum, gross amount and fee is the honest one, as are the policy
    // manifest, the settlement decision and the fee policy.
    let forged_set = forged.ctv_fanout_manifest_set.as_ref().unwrap();
    let honest_set = honest.ctv_fanout_manifest_set.as_ref().unwrap();
    assert_eq!(
        forged_set.fanout_output_sum_sats,
        honest_set.fanout_output_sum_sats
    );
    assert_eq!(forged_set.fanout_fee_sats, honest_set.fanout_fee_sats);
    assert_eq!(
        forged_set.covenant_output_value_sats,
        honest_set.covenant_output_value_sats
    );
    assert_eq!(forged.payout_policy_manifest, honest.payout_policy_manifest);
    assert_eq!(
        forged.settlement_mode_decision,
        honest.settlement_mode_decision
    );
    assert_eq!(forged.ctv_fanout_fee_policy, honest.ctv_fanout_fee_policy);
    let forged_outputs = &forged_set.manifests[0].precommitment.outputs;
    let honest_outputs = &honest_set.manifests[0].precommitment.outputs;
    for (forged, honest) in forged_outputs.iter().zip(honest_outputs) {
        assert_eq!(forged.recipient_id, honest.recipient_id);
        assert_eq!(forged.script_pubkey_hex, honest.script_pubkey_hex);
        assert_eq!(forged.gross_amount_sats, honest.gross_amount_sats);
        assert_eq!(forged.fee_sats, honest.fee_sats);
    }
    assert_eq!(forged_outputs[0].amount_sats, honest_outputs[1].amount_sats);
    assert_eq!(forged_outputs[1].amount_sats, honest_outputs[0].amount_sats);

    // The structure check refuses the manifest set on its own.
    match verify_ctv_fanout_manifest_set(forged_set) {
        Err(PrismError::InvalidCtvFanoutManifest { reason }) => {
            assert_eq!(reason, OUTPUT_0_NET_AMOUNT)
        }
        Err(other) => panic!("the set was refused for another reason: {other}"),
        Ok(()) => panic!("a manifest set paying miner-b miner-c's net amount verified"),
    }
    // So does the bundle verifier, and the binary with the message a miner
    // reads.
    match verify_audit_bundle(&forged, &ledger_public_key_hex()) {
        Err(PrismError::InvalidCtvFanoutManifest { reason }) => {
            assert_eq!(reason, OUTPUT_0_NET_AMOUNT)
        }
        Err(other) => panic!("the bundle was refused for another reason: {other}"),
        Ok(_) => panic!("a bundle paying miner-b miner-c's net amount verified"),
    }
    let output = run_audit_verify(&forged, "net-amounts-swapped");
    assert!(!output.status.success(), "the binary accepted it");
    assert!(output.stdout.is_empty(), "a report was printed");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!("qbit-prism-audit-verify: invalid CTV fanout manifest: {OUTPUT_0_NET_AMOUNT}\n")
    );
}
