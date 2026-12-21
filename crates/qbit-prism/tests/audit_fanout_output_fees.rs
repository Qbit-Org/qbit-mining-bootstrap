//! The audit verifier binds each CTV fanout output's fee to its recipient.
//!
//! A pool signs its own bundles, so it can pay a fanout chunk's recipients
//! anything whose sums still hold, and build the covenant, commitment leaf
//! and coinbase to match. These tests do that with the public builders, the
//! way a pool would, and take the result through `verify_audit_bundle` and
//! through the `qbit-prism-audit-verify` binary a miner runs.
//!
//!   cargo test -p qbit-prism --test audit_fanout_output_fees

use qbit_pool_builder::{
    build_signed_manifest, CoinbaseBuildRequest, ManifestSigningKey, WeightedEntitlement,
};
use qbit_prism::{
    audit_commitment_root_hex, build_audit_bundle_with_ctv_settlement_options,
    build_ctv_fanout_manifest_from_precommitment, build_ctv_fanout_manifest_set,
    prepare_ctv_fanout_precommitment, verify_audit_bundle, AcceptedShare, AuditBundle,
    CtvFanoutPayout, CtvFanoutPrecommitmentInput, FanoutFeeRatePolicy, FoundBlock, PayoutPolicy,
    PrismError, SettlementMode, SettlementModeConfig,
};
use std::{fs, process::Command};

/// What `qbit-prism-audit-verify` prints for a fanout output whose fee is
/// not the one the payout policy manifest records for its recipient.
const FEE_REFUSAL: &str = "audit bundle mismatch in ctv_fanout_output_fee";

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
/// attestation, the payout policy manifest, the settlement decision and the
/// fee policy are the honest bundle's.
fn bundle_paying_fanout(honest: &AuditBundle, payouts: Vec<CtvFanoutPayout>) -> AuditBundle {
    let honest_precommitment =
        &honest.ctv_fanout_manifest_set.as_ref().unwrap().manifests[0].precommitment;
    let prepared = prepare_ctv_fanout_precommitment(CtvFanoutPrecommitmentInput {
        block_height: honest_precommitment.block_height,
        chunk_index: 0,
        chunk_count: 1,
        coinbase_value_sats: honest_precommitment.coinbase_value_sats,
        settlement_mode: honest_precommitment.settlement_mode.clone(),
        reward_manifest_sha256_hex: honest_precommitment.reward_manifest_sha256_hex.clone(),
        payout_policy_manifest_sha256_hex: honest_precommitment
            .payout_policy_manifest_sha256_hex
            .clone(),
        payouts,
    })
    .unwrap();

    let leaves = vec![
        honest.audit_commitment_leaves_hex[0].clone(),
        prepared.commitment_witness_leaf_hex.clone(),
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

    let mut bundle = honest.clone();
    bundle.audit_commitment_leaves_hex = leaves;
    bundle.audit_commitment_root_hex = Some(root);
    bundle.ctv_fanout_manifest_set = Some(build_ctv_fanout_manifest_set(vec![manifest]).unwrap());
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

fn assert_fee_refused(bundle: &AuditBundle, label: &str) {
    match verify_audit_bundle(bundle, &ledger_public_key_hex()) {
        Err(PrismError::AuditMismatch { artifact }) => {
            assert_eq!(artifact, "ctv_fanout_output_fee", "{label}")
        }
        Err(other) => panic!("{label}: refused for another reason: {other}"),
        Ok(_) => panic!("{label}: the bundle verified"),
    }
    let output = run_audit_verify(bundle, label);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{label}: the binary accepted it");
    assert!(output.stdout.is_empty(), "{label}: a report was printed");
    assert!(stderr.contains(FEE_REFUSAL), "{label}: stderr: {stderr}");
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
        assert_fee_refused(&forged, &format!("fee-moved-{moved_sats}"));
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
        assert_fee_refused(&forged, &format!("no-fee-policy-{label}"));
    }
}
