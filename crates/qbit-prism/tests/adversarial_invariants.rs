//! Adversarial invariant probes for PRISM pool accounting.
//!
//! Each test targets one of the seven verification questions. Tests that pass
//! document a confirmed vulnerability; tests that fail document a held
//! invariant.

use qbit_pool_builder::{
    build_manifest, is_p2mr_script_pubkey, CoinbaseBuildRequest, ManifestSigningKey,
    PayoutManifest, WeightedEntitlement, MAX_COINBASE_SCRIPT_SIG_LEN,
};
use qbit_prism::{
    apply_payout_policy, build_audit_bundle, build_audit_bundle_with_ctv_settlement_options,
    build_maturity_entries, compute_prism_window, current_carry_forward_balances,
    reverse_disconnected_blocks, update_maturity_states, verify_audit_bundle,
    verify_audit_bundle_against_coinbase_tx_hex, AcceptedShare, CarryForwardBalance,
    CoinbaseOutputPolicy, FanoutFeeRatePolicy, FoundBlock, PayoutMaturityEntry,
    PayoutMaturityState, PayoutPolicy, PayoutPolicyAccountType, PayoutPolicyAction, PoolFeePolicy,
    PrismRewardManifest, SettlementModeConfig, PRISM_WINDOW_MULTIPLIER,
    QBIT_COINBASE_MATURITY_BLOCKS,
};

fn p2mr(byte: u8) -> String {
    hex::encode([byte; 32])
}

fn signing_key() -> ManifestSigningKey {
    ManifestSigningKey::from_seed_hex(&"42".repeat(32)).unwrap()
}

fn ledger_signing_key() -> ManifestSigningKey {
    ManifestSigningKey::from_seed_hex(&"43".repeat(32)).unwrap()
}

fn attacker_ledger_signing_key() -> ManifestSigningKey {
    ManifestSigningKey::from_seed_hex(&"44".repeat(32)).unwrap()
}

fn ledger_public_key_hex() -> String {
    ledger_signing_key().public_key_hex()
}

fn entitlement(id: &str, order: &str, byte: u8, weight: u128) -> WeightedEntitlement {
    WeightedEntitlement {
        recipient_id: id.to_string(),
        order_key: order.to_string(),
        p2mr_program_hex: p2mr(byte),
        weight,
    }
}

fn share(
    seq: u64,
    miner: &str,
    order: &str,
    byte: u8,
    diff: u128,
    job_ms: i64,
    acc_ms: i64,
) -> AcceptedShare {
    AcceptedShare {
        share_seq: seq,
        share_id: format!("s-{seq}"),
        miner_id: miner.to_string(),
        order_key: order.to_string(),
        p2mr_program_hex: p2mr(byte),
        share_difficulty: diff,
        network_difficulty: 10,
        template_height: 100,
        job_id: format!("job-{job_ms}"),
        job_issued_at_ms: job_ms,
        accepted_at_ms: acc_ms,
        ntime: 1_800_000_000,
        credit_policy: None,
    }
}

fn found_block(net_diff: u128, anchor_ms: i64, coinbase: u64) -> FoundBlock {
    FoundBlock {
        block_height: 101,
        coinbase_value_sats: coinbase,
        network_difficulty: net_diff,
        anchor_job_issued_at_ms: anchor_ms,
    }
}

fn dummy_manifest(coinbase: u64, ents: Vec<WeightedEntitlement>) -> PrismRewardManifest {
    PrismRewardManifest {
        schema: "qbit.prism.reward-manifest.v1".to_string(),
        block_height: 101,
        coinbase_value_sats: coinbase,
        network_difficulty: 1,
        window_multiplier: PRISM_WINDOW_MULTIPLIER,
        requested_window_weight: 8,
        counted_window_weight: ents.iter().map(|e| e.weight).sum(),
        anchor_job_issued_at_ms: 1000,
        anchor_share_seq: 1,
        newest_share_seq: 1,
        oldest_share_seq: 1,
        cut: None,
        included_share_count: ents.len(),
        share_slice_digest_hex: "00".repeat(32),
        shares: Vec::new(),
        entitlements: ents,
    }
}

// ===========================================================================
// T1 — Value conservation
// ===========================================================================

#[test]
fn t1a_coinbase_outputs_sum_to_coinbase_value_exactly() {
    let values = [1_u64, 2, 17, 499, 50_000, 500_000_000, 21_000_000_000_000];
    let counts = [1_usize, 2, 3, 17, 64, 127, 499];
    for v in values {
        for &n in &counts {
            let ents = (0..n)
                .map(|i| {
                    entitlement(
                        &format!("m{i:03}"),
                        &format!("{i:06}"),
                        (i % 251 + 1) as u8,
                        (i as u128 % 19) + 1,
                    )
                })
                .collect::<Vec<_>>();
            let req = CoinbaseBuildRequest {
                block_height: 100,
                coinbase_value_sats: v,
                entitlements: ents,
                witness_nonce_hex: None,
                witness_merkle_leaves_hex: Vec::new(),
                coinbase_script_sig_suffix_hex: None,
                pinned_first_output: None,
            };
            let m = build_manifest(req).unwrap();
            let sum: u64 = m.outputs.iter().map(|o| o.amount_sats).sum();
            assert_eq!(sum, v, "outputs must sum to coinbase value");
        }
    }
}

#[test]
fn t1b_single_onchain_account_cannot_be_overpaid_above_candidate() {
    // Two entitlements: A large, B tiny (below floor). The historical policy
    // selected only A and paid the full coinbase, which made A's carry-forward
    // negative. The required behavior is now to reject instead of creating a
    // negative carry-forward through overpay.
    let coinbase = 100_000_u64;
    let policy = PayoutPolicy::day_one_default();
    let floor = policy.min_output_sats().unwrap();
    assert_eq!(floor, 14_720);

    let manifest = dummy_manifest(
        coinbase,
        vec![entitlement("A", "01", 1, 6), entitlement("B", "02", 2, 1)],
    );
    let err = apply_payout_policy(&manifest, &[], &policy).unwrap_err();

    assert!(matches!(
        err,
        qbit_prism::PrismError::PayoutExceedsCandidateBalance {
            coinbase_value_sats: 100_000,
            selected_candidate_balance_sats: 85_714
        }
    ));
    eprintln!(
        "T1b: selected candidate balance below coinbase is rejected; no negative carry is produced"
    );
}

#[test]
fn t1c_carry_forward_conserved_in_healthy_multi_block_sequence() {
    // Control case: a normal sequence where every block's selected accounts
    // capture ~all of the coinbase should conserve carry-forward exactly.
    let policy = PayoutPolicy::day_one_default();
    let coinbase = 500_000_000_u64;
    let manifest = dummy_manifest(
        coinbase,
        vec![entitlement("A", "01", 1, 50), entitlement("B", "02", 2, 50)],
    );
    let pm = apply_payout_policy(&manifest, &[], &policy).unwrap();
    let entries = build_maturity_entries("blk", 101, &pm);
    let balances = current_carry_forward_balances(&entries);
    let total_accrued: i128 = balances.iter().map(|b| b.balance_sats).sum();
    let total_onchain: u64 = pm
        .onchain_entitlements
        .iter()
        .map(|e| e.weight as u64)
        .sum();
    assert_eq!(total_onchain, coinbase);
    // In the healthy case, accrued == prior (0 here), so no value created.
    assert_eq!(total_accrued, 0, "healthy case: accrued == prior (0)");
}

// ===========================================================================
// T2 — Rust compute_prism_window vs SQL/Python snapshot_at_job_issue divergence
// ===========================================================================

#[test]
fn t2_rust_excludes_late_accepted_share_like_sql_python() {
    // Share 2 was issued before the anchor (job_ms=1000 <= anchor=1001) but
    // ACCEPTED after the anchor (acc_ms=2000 > 1001).
    //
    // Rust compute_prism_window filters ONLY on job_issued_at_ms (lib.rs:273),
    // so it INCLUDES share 2.
    //
    // SQL qbit_prism_window (sql:144-145) and Python snapshot_at_job_issue
    // (share_ledger.py:106-107) ALSO require accepted_at <= anchor, so they
    // EXCLUDE share 2. The ledger-ops doc (prism-ledger-ops.md:46-52) says the
    // accept-time filter is the intended contract.
    let shares = vec![
        share(1, "A", "01", 1, 10, 1000, 1000),
        share(2, "B", "02", 2, 10, 1000, 2000), // late accept
    ];
    let anchor = 1001_i64;
    let window = compute_prism_window(&shares, &found_block(10, anchor, 500_000_000)).unwrap();

    let seqs: Vec<u64> = window.shares.iter().map(|s| s.share_seq).collect();
    assert_eq!(seqs, vec![1], "Rust excludes the late-accepted share 2");
    assert_eq!(
        window.counted_window_weight, 10,
        "only the anchored share is counted"
    );
}

// ===========================================================================
// T3 — Payout floor attacks
// ===========================================================================

#[test]
fn t3a_all_below_floor_yields_no_onchain_recipients_error() {
    // coinbase above floor, but every account's gross is below floor.
    let policy = PayoutPolicy::day_one_default();
    let coinbase = 20_000_u64; // above floor (14_720)
    let manifest = dummy_manifest(
        coinbase,
        vec![entitlement("A", "01", 1, 1), entitlement("B", "02", 2, 1)],
    );
    // gross_A = gross_B = 10_000 < floor => neither selected.
    let err = apply_payout_policy(&manifest, &[], &policy).unwrap_err();
    assert!(
        matches!(err, qbit_prism::PrismError::NoOnchainRecipients),
        "all-below-floor must error, got {err:?}"
    );
    eprintln!("T3a: all-below-floor -> NoOnchainRecipients (block cannot be paid; coinbase forfeit unless operator mines separately)");
}

#[test]
fn t3b_exactly_at_floor_is_selected() {
    let policy = PayoutPolicy::day_one_default();
    let floor = policy.min_output_sats().unwrap();
    // Construct a single account whose candidate == floor exactly via prior.
    let manifest = dummy_manifest(
        floor * 2,
        vec![entitlement("A", "01", 1, 1), entitlement("B", "02", 2, 1)],
    );
    let prior = vec![CarryForwardBalance {
        recipient_id: "B".to_string(),
        order_key: "02".to_string(),
        p2mr_program_hex: p2mr(2),
        balance_sats: floor as i128,
    }];
    let pm = apply_payout_policy(&manifest, &prior, &policy).unwrap();
    let b = pm.accounts.iter().find(|a| a.recipient_id == "B").unwrap();
    assert!(b.candidate_balance_sats >= floor as i128);
    // Every on-chain output is >= floor (enforced at lib.rs:447).
    for e in &pm.onchain_entitlements {
        assert!(e.weight as u64 >= floor);
    }
    eprintln!("T3b: at-floor account selectable; no sub-floor on-chain output emitted");
}

#[test]
fn t3c_select_onchain_accounts_terminates_and_emits_no_subfloor_output() {
    // Stress: many accounts, some below floor. The selection loop must
    // terminate and never emit a sub-floor on-chain output.
    let policy = PayoutPolicy::day_one_default();
    let floor = policy.min_output_sats().unwrap();
    let mut ents = Vec::new();
    for i in 0..40u8 {
        ents.push(entitlement(
            &format!("m{i:03}"),
            &format!("{i:03}"),
            i,
            (i as u128) + 1,
        ));
    }
    let manifest = dummy_manifest(500_000_000, ents);
    let pm = apply_payout_policy(&manifest, &[], &policy).unwrap();
    for e in &pm.onchain_entitlements {
        assert!(
            e.weight as u64 >= floor,
            "sub-floor on-chain output emitted: {}",
            e.weight
        );
    }
}

#[test]
fn t3d_floor_attack_cannot_create_negative_carry_by_overpay() {
    // Same root cause as T1b, framed as a floor attack: selected recipients
    // must not absorb the full coinbase when their candidate balance is lower.
    let policy = PayoutPolicy::day_one_default();
    let coinbase = 50_000_u64;
    let manifest = dummy_manifest(
        coinbase,
        vec![
            entitlement("big", "01", 1, 9),
            entitlement("dust", "02", 2, 1),
        ],
    );
    let err = apply_payout_policy(&manifest, &[], &policy).unwrap_err();

    assert!(matches!(
        err,
        qbit_prism::PrismError::PayoutExceedsCandidateBalance {
            coinbase_value_sats: 50_000,
            selected_candidate_balance_sats: 45_000
        }
    ));
    eprintln!("T3d: floor attack rejected before any overpay-derived negative carry is emitted");
}

// The settlement of #974, decided by the pool operator on 2026-12-23: when
// selection passes over an account and the accounts left standing cannot
// carry the miner value, they are paid their whole balances and the pool fee
// output takes the rest. `apply_payout_policy`'s doc comment states the rule;
// t3e to t3j each hold one case of it, at the day-one floor of 14,720 sats.

const SETTLEMENT_FEE_BPS: u16 = 100;

fn policy_with_pool_fee(fee_bps: u16) -> PayoutPolicy {
    let mut policy = PayoutPolicy::day_one_default();
    policy.pool_fee_policy = Some(PoolFeePolicy {
        fee_bps,
        recipient_id: "pool-fee".to_string(),
        order_key: "zz".to_string(),
        p2mr_program_hex: p2mr(99),
    });
    assert_eq!(policy.min_output_sats().unwrap(), 14_720);
    policy
}

fn carried(id: &str, order: &str, byte: u8, balance_sats: i128) -> CarryForwardBalance {
    CarryForwardBalance {
        recipient_id: id.to_string(),
        order_key: order.to_string(),
        p2mr_program_hex: p2mr(byte),
        balance_sats,
    }
}

/// The coinbase whose value after a fee of `fee_bps` is `miner_value`.
fn coinbase_leaving(miner_value: u64, fee_bps: u16) -> u64 {
    (miner_value..)
        .find(|coinbase| coinbase - coinbase * u64::from(fee_bps) / 10_000 == miner_value)
        .unwrap()
}

/// `(earned this block, paid on chain, carried after)` of a miner account.
fn settled(manifest: &qbit_prism::PayoutPolicyManifest, recipient: &str) -> (u64, u64, i128) {
    let account = manifest
        .accounts
        .iter()
        .find(|account| account.recipient_id == recipient)
        .unwrap();
    assert_eq!(account.account_type, PayoutPolicyAccountType::Miner);
    assert_eq!(
        account.action,
        if account.onchain_amount_sats > 0 {
            PayoutPolicyAction::Onchain
        } else {
            PayoutPolicyAction::Accrued
        }
    );
    (
        account.gross_amount_sats,
        account.onchain_amount_sats,
        account.carry_forward_balance_sats,
    )
}

/// `(earned, swept, output)` of the pool fee.
fn pool_fee_output(manifest: &qbit_prism::PayoutPolicyManifest) -> (u64, u64, u64) {
    let pool_fee = manifest.pool_fee.as_ref().unwrap();
    (
        pool_fee.earned_pool_fee_sats,
        pool_fee.swept_dust_liability_sats,
        pool_fee.amount_sats,
    )
}

/// `(recipient, sats)` of every coinbase output the policy asks for.
fn onchain(manifest: &qbit_prism::PayoutPolicyManifest) -> Vec<(&str, u128)> {
    manifest
        .onchain_entitlements
        .iter()
        .map(|entitlement| (entitlement.recipient_id.as_str(), entitlement.weight))
        .collect()
}

/// One account passed over. B's balance reaches the floor but its prorated
/// share of the block does not, so selection drops it, and A alone holds less
/// than the miner value. Until #974 was settled that refused every build
/// while the inputs stood. Now A is paid its whole balance, the pool fee
/// output takes what is left, and B keeps its balance, this block's earnings
/// included, as carry.
#[test]
fn t3e_a_balance_at_the_floor_whose_share_falls_below_it_is_passed_over_and_the_pool_fee_takes_the_rest(
) {
    let policy = policy_with_pool_fee(SETTLEMENT_FEE_BPS);
    // A earns 90,000 of a miner value of 100,000 and carries nothing; B earns
    // 10,000 and carries 5,000. Weights equal to the gross amounts split the
    // miner value exactly.
    let coinbase = coinbase_leaving(100_000, SETTLEMENT_FEE_BPS);
    assert_eq!(coinbase, 101_010);
    let manifest = dummy_manifest(
        coinbase,
        vec![
            entitlement("A", "01", 1, 90_000),
            entitlement("B", "02", 2, 10_000),
        ],
    );

    // The premises. B's balance of 15,000 reaches the floor; its share of the
    // miner value prorated over both balances, with the one sat a remainder
    // can add, does not; and A's 90,000 alone is short of the miner value.
    let floor = policy.min_output_sats().unwrap();
    assert!(15_000 >= floor);
    assert!(100_000 * 15_000 / (90_000 + 15_000) + 1 < floor);

    let built = apply_payout_policy(&manifest, &[carried("B", "02", 2, 5_000)], &policy)
        .expect("a selection that falls short beside a pool fee is settled");
    assert_eq!(settled(&built, "A"), (90_000, 90_000, 0));
    assert_eq!(settled(&built, "B"), (10_000, 0, 15_000));
    assert_eq!(pool_fee_output(&built), (1_010, 10_000, 11_010));
    assert_eq!(onchain(&built), vec![("A", 90_000), ("pool-fee", 11_010)]);

    // Continuity: one sat less of carry leaves B below the floor, which was
    // always swept, and pays the same amounts on chain. Reaching the floor
    // changes what B carries and nothing else.
    let below_floor = apply_payout_policy(&manifest, &[carried("B", "02", 2, 4_719)], &policy)
        .expect("a sub-floor balance beside a pool fee is swept");
    assert_eq!(settled(&below_floor, "A"), (90_000, 90_000, 0));
    assert_eq!(settled(&below_floor, "B"), (10_000, 0, 14_719));
    assert_eq!(pool_fee_output(&below_floor), (1_010, 10_000, 11_010));
    assert_eq!(onchain(&below_floor), onchain(&built));
}

/// Several accounts passed over in one round, beside one that never reached
/// the floor: all of them carry, and the pool fee takes what all of them
/// earned.
#[test]
fn t3f_every_account_whose_share_falls_below_the_floor_is_passed_over_together() {
    let policy = policy_with_pool_fee(SETTLEMENT_FEE_BPS);
    let manifest = dummy_manifest(
        coinbase_leaving(100_000, SETTLEMENT_FEE_BPS),
        vec![
            entitlement("A", "01", 1, 66_000),
            entitlement("B", "02", 2, 10_000),
            entitlement("C", "03", 3, 10_000),
            entitlement("D", "04", 4, 10_000),
            entitlement("E", "05", 5, 4_000),
        ],
    );
    let prior = vec![
        carried("B", "02", 2, 5_000),
        carried("C", "03", 3, 5_000),
        carried("D", "04", 4, 5_000),
    ];
    // B, C and D hold 15,000 each: with A's 66,000 that covers the miner
    // value, and each one's share of it is 13,513, below the floor.
    assert_eq!(100_000 * 15_000 / (66_000 + 3 * 15_000), 13_513);

    let built = apply_payout_policy(&manifest, &prior, &policy).unwrap();
    assert_eq!(settled(&built, "A"), (66_000, 66_000, 0));
    for passed_over in ["B", "C", "D"] {
        assert_eq!(settled(&built, passed_over), (10_000, 0, 15_000));
    }
    assert_eq!(settled(&built, "E"), (4_000, 0, 4_000));
    assert_eq!(pool_fee_output(&built), (1_010, 34_000, 35_010));
    assert_eq!(onchain(&built), vec![("A", 66_000), ("pool-fee", 35_010)]);
}

/// The settlement applies only to a shortfall. When the accounts left
/// standing hold at least the miner value they share it in proportion to
/// their balances, as before #974: each is paid less than its balance,
/// nothing is swept, and the account passed over carries.
#[test]
fn t3g_standing_balances_that_cover_the_miner_value_share_it_and_nothing_is_swept() {
    let policy = policy_with_pool_fee(SETTLEMENT_FEE_BPS);
    let manifest = dummy_manifest(
        coinbase_leaving(100_000, SETTLEMENT_FEE_BPS),
        vec![
            entitlement("A", "01", 1, 50_000),
            entitlement("B", "02", 2, 40_000),
            entitlement("C", "03", 3, 10_000),
        ],
    );
    let prior = vec![
        carried("A", "01", 1, 10_000),
        carried("B", "02", 2, 10_000),
        carried("C", "03", 3, 5_000),
    ];
    // C's share of 100,000 over the balances 60,000, 50,000 and 15,000 is
    // 12,000, below the floor. A and B hold 110,000 without it.
    assert_eq!(100_000 * 15_000 / 125_000, 12_000);

    let built = apply_payout_policy(&manifest, &prior, &policy).unwrap();
    // 100,000 over 60,000 and 50,000: 54,545 and 45,454, and the sat left
    // goes to B, whose remainder is the larger.
    assert_eq!(settled(&built, "A"), (50_000, 54_545, 5_455));
    assert_eq!(settled(&built, "B"), (40_000, 45_455, 4_545));
    assert_eq!(settled(&built, "C"), (10_000, 0, 15_000));
    assert_eq!(pool_fee_output(&built), (1_010, 0, 1_010));
}

/// No account left standing: both balances reach the floor and together
/// cover the miner value, but each one's share of it is below the floor.
/// Nobody is paid, as when no balance reaches the floor at all: the pool fee
/// output takes the whole miner value and both accounts carry.
#[test]
fn t3h_when_every_share_falls_below_the_floor_the_pool_fee_takes_the_whole_miner_value() {
    let policy = policy_with_pool_fee(SETTLEMENT_FEE_BPS);
    let coinbase = coinbase_leaving(20_000, SETTLEMENT_FEE_BPS);
    assert_eq!(coinbase, 20_202);
    let manifest = dummy_manifest(
        coinbase,
        vec![entitlement("A", "01", 1, 1), entitlement("B", "02", 2, 1)],
    );
    let prior = vec![carried("A", "01", 1, 5_000), carried("B", "02", 2, 5_000)];

    let built = apply_payout_policy(&manifest, &prior, &policy).unwrap();
    assert_eq!(settled(&built, "A"), (10_000, 0, 15_000));
    assert_eq!(settled(&built, "B"), (10_000, 0, 15_000));
    assert_eq!(pool_fee_output(&built), (202, 20_000, 20_202));
    assert_eq!(onchain(&built), vec![("pool-fee", 20_202)]);
}

/// The settlement needs an output to take the rest. With no pool fee policy
/// there is none, and both shortfalls are refused as they were; a pool fee of
/// 0 bps is enough, and its output then holds the swept value alone.
#[test]
fn t3i_without_a_pool_fee_a_shortfall_is_still_refused_and_a_zero_bps_fee_settles_it() {
    let one_passed_over = dummy_manifest(
        100_000,
        vec![
            entitlement("A", "01", 1, 90_000),
            entitlement("B", "02", 2, 10_000),
        ],
    );
    let one_prior = vec![carried("B", "02", 2, 5_000)];
    let none_standing = dummy_manifest(
        20_000,
        vec![entitlement("A", "01", 1, 1), entitlement("B", "02", 2, 1)],
    );
    let none_prior = vec![carried("A", "01", 1, 5_000), carried("B", "02", 2, 5_000)];

    let no_fee = PayoutPolicy::day_one_default();
    assert!(no_fee.pool_fee_policy.is_none());
    let err = apply_payout_policy(&one_passed_over, &one_prior, &no_fee).unwrap_err();
    assert!(
        matches!(
            err,
            qbit_prism::PrismError::PayoutExceedsCandidateBalance {
                coinbase_value_sats: 100_000,
                selected_candidate_balance_sats: 90_000,
            }
        ),
        "{err:?}"
    );
    let err = apply_payout_policy(&none_standing, &none_prior, &no_fee).unwrap_err();
    assert!(
        matches!(err, qbit_prism::PrismError::NoOnchainRecipients),
        "{err:?}"
    );

    let zero_bps = policy_with_pool_fee(0);
    let built = apply_payout_policy(&one_passed_over, &one_prior, &zero_bps).unwrap();
    assert_eq!(settled(&built, "A"), (90_000, 90_000, 0));
    assert_eq!(settled(&built, "B"), (10_000, 0, 15_000));
    assert_eq!(pool_fee_output(&built), (0, 10_000, 10_000));
    assert_eq!(onchain(&built), vec![("A", 90_000), ("pool-fee", 10_000)]);
    let built = apply_payout_policy(&none_standing, &none_prior, &zero_bps).unwrap();
    assert_eq!(pool_fee_output(&built), (0, 20_000, 20_000));
    assert_eq!(onchain(&built), vec![("pool-fee", 20_000)]);
}

/// The settled block through the whole build: an audit bundle of the t3e
/// window builds, verifies, and its coinbase pays A and the pool fee and
/// nobody else.
#[test]
fn t3j_a_block_settled_by_the_pool_fee_builds_an_audit_bundle_that_verifies() {
    let shares = vec![
        share(1, "A", "01", 1, 9, 1000, 1000),
        share(2, "B", "02", 2, 1, 1000, 1000),
    ];
    let bundle = build_audit_bundle(
        shares,
        found_block(10, 1001, 101_010),
        vec![carried("B", "02", 2, 5_000)],
        policy_with_pool_fee(SETTLEMENT_FEE_BPS),
        &signing_key(),
        &ledger_signing_key(),
    )
    .expect("the settled window builds");
    let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
    verify_audit_bundle_against_coinbase_tx_hex(
        &bundle,
        &report.coinbase_tx_hex,
        &ledger_public_key_hex(),
    )
    .unwrap();

    let policy_manifest = &bundle.payout_policy_manifest;
    assert_eq!(settled(policy_manifest, "A"), (90_000, 90_000, 0));
    assert_eq!(settled(policy_manifest, "B"), (10_000, 0, 15_000));
    assert_eq!(pool_fee_output(policy_manifest), (1_010, 10_000, 11_010));
    let outputs = bundle
        .signed_coinbase_manifest
        .manifest
        .outputs
        .iter()
        .map(|output| (output.recipient_id.as_str(), output.amount_sats))
        .collect::<Vec<_>>();
    assert_eq!(outputs, vec![("A", 90_000), ("pool-fee", 11_010)]);

    // The block's ledger rows move B's balance by the 10,000 it earned and
    // was not paid, on top of the 5,000 earlier blocks' rows hold, and leave
    // A's where it was.
    let moved =
        current_carry_forward_balances(&build_maturity_entries("blk", 101, policy_manifest));
    assert_eq!(
        moved
            .iter()
            .map(|balance| (balance.recipient_id.as_str(), balance.balance_sats))
            .collect::<Vec<_>>(),
        vec![("B", 10_000)]
    );
}

/// The fix of #934, item 2, decided by the pool operator on 2026-12-23.
///
/// Under CTV settlement with canonical output order, a pool fee output below
/// the direct-output floor goes into a fanout chunk, and the fanout fee
/// check refuses a recipient whose amount after its share of the fanout fee
/// is below the payout floor. That refused every sweep that left the fee
/// output so small, a settled shortfall (#974) and plain sub-floor dust
/// alike. The builder now makes the fee output a direct coinbase output when
/// the check would refuse it, and only then: `ctv_settlement_with_fee_output_direct`
/// states the rule. The coinbase keeps canonical order, so the fee output
/// sits where its order key puts it and not at vout 0, and a verifier
/// accepts the bundle unchanged.
#[test]
fn t3k_under_ctv_settlement_a_swept_fee_output_the_fanout_fee_would_refuse_is_paid_directly() {
    // A and B share the window `a_weight` to `b_weight`; B carries `b_carry`
    // in. Outputs of 50,000 or more are direct; the rest go to a fanout.
    let build = |coinbase: u64,
                 (a_weight, b_weight): (u128, u128),
                 b_carry: i128,
                 fee_bps: u16,
                 output_policy: CoinbaseOutputPolicy| {
        let mut policy = policy_with_pool_fee(fee_bps);
        policy.coinbase_output_policy = output_policy;
        let prior = if b_carry == 0 {
            Vec::new()
        } else {
            vec![carried("B", "02", 2, b_carry)]
        };
        build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "A", "01", 1, a_weight, 1000, 1000),
                share(2, "B", "02", 2, b_weight, 1000, 1000),
            ],
            found_block(100, 1001, coinbase),
            prior,
            policy,
            50_000,
            SettlementModeConfig {
                max_coinbase_settlement_outputs: 16,
                max_direct_coinbase_outputs: 2,
                max_fanout_recipients_per_transaction: 10,
                reserved_coinbase_outputs: 0,
            },
            Some(FanoutFeeRatePolicy::new(1_000, 12_000)),
            None,
            Vec::new(),
            &signing_key(),
            &ledger_signing_key(),
        )
        .unwrap()
    };
    let coinbase_outputs = |bundle: &qbit_prism::AuditBundle| {
        bundle
            .signed_coinbase_manifest
            .manifest
            .outputs
            .iter()
            .map(|output| (output.recipient_id.clone(), output.amount_sats))
            .collect::<Vec<_>>()
    };
    let direct = |bundle: &qbit_prism::AuditBundle| {
        bundle
            .settlement_mode_decision
            .as_ref()
            .unwrap()
            .direct_recipients
            .iter()
            .map(|recipient| (recipient.recipient_id.clone(), recipient.amount_sats))
            .collect::<Vec<_>>()
    };

    // `(coinbase, weights, B's carry, fee bps)`, then what A is paid and the
    // fee output's `(earned, swept, amount)`.
    let made_direct = [
        // The case of #974 at 100 bps: a fee output of 11,010.
        (
            (101_010, (9, 1), 5_000, 100),
            90_000,
            (1_010, 10_000, 11_010),
        ),
        // The same at 0 bps: 10,000.
        ((100_000, (9, 1), 5_000, 0), 90_000, (0, 10_000, 10_000)),
        // Plain sub-floor dust, swept before the settlement of #974 too:
        // 1,000.
        ((100_000, (99, 1), 0, 0), 99_000, (0, 1_000, 1_000)),
    ];
    for ((coinbase, weights, b_carry, fee_bps), a_paid, fee_output) in made_direct {
        let bundle = build(
            coinbase,
            weights,
            b_carry,
            fee_bps,
            CoinbaseOutputPolicy::Canonical,
        );
        let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
        verify_audit_bundle_against_coinbase_tx_hex(
            &bundle,
            &report.coinbase_tx_hex,
            &ledger_public_key_hex(),
        )
        .unwrap();
        assert_eq!(pool_fee_output(&bundle.payout_policy_manifest), fee_output);
        // Both outputs are direct, and no fanout is left.
        assert_eq!(
            direct(&bundle),
            vec![
                ("A".to_string(), a_paid),
                ("pool-fee".to_string(), fee_output.2)
            ]
        );
        assert!(bundle.ctv_fanout_manifest_set.is_none());
        // Canonical order: A's order key is before the pool fee's.
        assert_eq!(
            coinbase_outputs(&bundle),
            vec![
                ("A".to_string(), a_paid),
                ("pool-fee".to_string(), fee_output.2)
            ]
        );

        // `pool-fee-first` order builds the same partition, as it did
        // before, with the fee output first.
        let pinned_first = build(
            coinbase,
            weights,
            b_carry,
            fee_bps,
            CoinbaseOutputPolicy::PoolFeeFirst,
        );
        verify_audit_bundle(&pinned_first, &ledger_public_key_hex()).unwrap();
        assert_eq!(direct(&pinned_first), direct(&bundle));
        assert_eq!(
            coinbase_outputs(&pinned_first),
            vec![
                ("pool-fee".to_string(), fee_output.2),
                ("A".to_string(), a_paid)
            ]
        );
    }

    // A fee output that keeps the payout floor in its fanout is left there:
    // the case of #974 at 2,000 bps, 25,000 earned and 10,000 swept.
    let bundle = build(
        125_000,
        (9, 1),
        5_000,
        2_000,
        CoinbaseOutputPolicy::Canonical,
    );
    verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
    let policy_manifest = &bundle.payout_policy_manifest;
    assert_eq!(pool_fee_output(policy_manifest), (25_000, 10_000, 35_000));
    assert_eq!(settled(policy_manifest, "B"), (10_000, 0, 15_000));
    assert_eq!(direct(&bundle), vec![("A".to_string(), 90_000)]);
    assert_eq!(
        coinbase_outputs(&bundle),
        vec![
            ("A".to_string(), 90_000),
            ("ctv-fanout-0".to_string(), 35_000)
        ]
    );

    // Nothing swept at 0 bps: no fee output exists, and none is made.
    let bundle = build(100_000, (8, 2), 0, 0, CoinbaseOutputPolicy::Canonical);
    verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
    let policy_manifest = &bundle.payout_policy_manifest;
    assert_eq!(pool_fee_output(policy_manifest), (0, 0, 0));
    assert_eq!(onchain(policy_manifest), vec![("A", 80_000), ("B", 20_000)]);
    assert_eq!(direct(&bundle), vec![("A".to_string(), 80_000)]);
}

/// What the fix of #934 leaves refused, pinned as it stands (#784): a
/// miner's output that its fanout's fee takes below the payout floor. The
/// fallback is for the pool fee output alone. C's 14,730 is alone in a
/// fanout whose fee of 161 leaves it 14,569, and the block is not built,
/// with or without a pool fee output beside it.
#[test]
fn t3l_under_ctv_settlement_a_miner_the_fanout_fee_takes_below_the_floor_is_still_refused() {
    const REFUSAL: &str = "cannot select a settlement mode: fanout fee would push a recipient \
                           below the payout floor";
    let build = |coinbase: u64, fee_bps: u16, output_policy: CoinbaseOutputPolicy| {
        let mut policy = policy_with_pool_fee(fee_bps);
        policy.coinbase_output_policy = output_policy;
        build_audit_bundle_with_ctv_settlement_options(
            vec![
                share(1, "A", "01", 1, 85_270, 1000, 1000),
                share(2, "C", "02", 2, 14_730, 1000, 1000),
            ],
            found_block(100_000, 1001, coinbase),
            Vec::new(),
            policy,
            50_000,
            SettlementModeConfig {
                max_coinbase_settlement_outputs: 16,
                max_direct_coinbase_outputs: 2,
                max_fanout_recipients_per_transaction: 10,
                reserved_coinbase_outputs: 0,
            },
            Some(FanoutFeeRatePolicy::new(1_000, 12_000)),
            None,
            Vec::new(),
            &signing_key(),
            &ledger_signing_key(),
        )
    };
    // No fee output (0 bps, nothing swept); a fee output of 25,000 that
    // keeps the floor in the same fanout; and the same under
    // `pool-fee-first`.
    for (coinbase, fee_bps, output_policy) in [
        (100_000, 0, CoinbaseOutputPolicy::Canonical),
        (125_000, 2_000, CoinbaseOutputPolicy::Canonical),
        (125_000, 2_000, CoinbaseOutputPolicy::PoolFeeFirst),
    ] {
        let err = build(coinbase, fee_bps, output_policy).unwrap_err();
        assert_eq!(err.to_string(), REFUSAL, "{coinbase} at {fee_bps} bps");
    }
}

// ===========================================================================
// T4 — Hostile miner (ledger-layer; transport checks live in Python)
// ===========================================================================

#[test]
fn t4_rust_window_does_not_dedup_or_validate_share_id_uniqueness() {
    // compute_prism_window trusts the caller-supplied share slice. Duplicate
    // share_seq / share_id values are NOT deduplicated by the engine; the
    // caller (coordinator / SQL UNIQUE constraint) is the only guard. A
    // memory-backend ledger that bypasses the coordinator's header dedup
    // would double-count.
    let mut s = share(1, "A", "01", 1, 10, 1000, 1000);
    let mut dup = s.clone();
    dup.share_id = "s-1".to_string(); // same seq, different id
    let _ = &mut s;
    let shares = vec![s, dup];
    let result = compute_prism_window(&shares, &found_block(10, 1001, 500_000_000));
    assert!(
        matches!(result, Err(qbit_prism::PrismError::DuplicateShareId { .. })),
        "Rust rejects duplicate share_id before counting: {result:?}"
    );
}

// ===========================================================================
// T5 — Audit verifier soundness
// ===========================================================================

#[test]
fn t5a_verifier_rejects_bundle_that_omits_a_miners_shares() {
    // A dishonest operator exports a bundle that DROPS one miner's shares.
    // The on-chain coinbase matches the manipulated bundle, but verification
    // must only accept a bundle signed by the canonical ledger writer key.
    let key = signing_key();
    let all_shares = vec![
        share(1, "A", "01", 1, 10, 1000, 1000),
        share(2, "B", "02", 2, 10, 1000, 1000),
        share(3, "C", "03", 3, 10, 1000, 1000),
    ];
    let fb = found_block(10, 1001, 500_000_000);
    let full = build_audit_bundle(
        all_shares.clone(),
        fb.clone(),
        Vec::new(),
        PayoutPolicy::day_one_default(),
        &key,
        &ledger_signing_key(),
    )
    .unwrap();

    // Dishonest bundle: omit miner C entirely.
    let truncated_shares: Vec<AcceptedShare> = all_shares
        .into_iter()
        .filter(|s| s.miner_id != "C")
        .collect();
    let dishonest = build_audit_bundle(
        truncated_shares,
        fb,
        Vec::new(),
        PayoutPolicy::day_one_default(),
        &key,
        &attacker_ledger_signing_key(),
    )
    .unwrap();

    // The full bundle verifies; the self-signed truncated bundle is not signed
    // by the canonical ledger writer.
    let full_report = verify_audit_bundle(&full, &ledger_public_key_hex()).unwrap();
    let dishonest_report = verify_audit_bundle(&dishonest, &ledger_public_key_hex());

    // Both match their own on-chain coinbase hex.
    verify_audit_bundle_against_coinbase_tx_hex(
        &full,
        &full_report.coinbase_tx_hex,
        &ledger_public_key_hex(),
    )
    .unwrap();
    assert!(dishonest_report.is_err(), "dishonest bundle is rejected");

    // The dishonest coinbase pays only A and B; C is gone. The verifier
    // The verifier rejects it before the omitted recipient can be treated as canonical.
    let dishonest_recipients: Vec<&str> = dishonest
        .signed_coinbase_manifest
        .manifest
        .outputs
        .iter()
        .map(|o| o.recipient_id.as_str())
        .collect();
    assert!(!dishonest_recipients.contains(&"C"), "C was omitted");
    assert!(dishonest_recipients.contains(&"A") && dishonest_recipients.contains(&"B"));
    eprintln!("T5a: verifier rejects dishonest bundle omitting miner C; recipients={dishonest_recipients:?}");
}

#[test]
fn t5b_verifier_does_not_check_coinbase_value_equals_real_subsidy_plus_fees() {
    // The verifier trusts bundle.found_block.coinbase_value_sats. An operator
    // can declare a coinbase_value SMALLER than the real subsidy+fees, pay
    // miners less, and the verifier accepts (internally consistent).
    let key = signing_key();
    let shares = vec![share(1, "A", "01", 1, 10, 1000, 1000)];
    let real_subsidy = 500_000_000_u64;
    let lied_value = 1_000_000_u64; // operator under-reports
    let fb = FoundBlock {
        block_height: 101,
        coinbase_value_sats: lied_value,
        network_difficulty: 10,
        anchor_job_issued_at_ms: 1001,
    };
    let bundle = build_audit_bundle(
        shares,
        fb,
        Vec::new(),
        PayoutPolicy::day_one_default(),
        &key,
        &ledger_signing_key(),
    )
    .unwrap();
    let report = verify_audit_bundle(&bundle, &ledger_public_key_hex()).unwrap();
    assert_eq!(report.coinbase_value_sats, lied_value);
    assert_ne!(lied_value, real_subsidy);
    assert!(
        verify_audit_bundle_against_coinbase_tx_hex(&bundle, "00", &ledger_public_key_hex())
            .is_err()
    );
    eprintln!(
        "T5b: verifier accepted coinbase_value={lied_value} (real subsidy would be {real_subsidy}); no subsidy anchor"
    );
}

#[test]
fn t5c_verifier_rejects_prior_balances_not_signed_by_canonical_ledger() {
    // An operator can declare prior_balances = [] even when miners have real
    // accrued balances. Verification must reject that bundle unless the
    // canonical ledger writer signed the matching prior-balances digest.
    let key = signing_key();
    let shares = vec![share(1, "A", "01", 1, 10, 1000, 1000)];
    let fb = found_block(10, 1001, 500_000_000);

    // Truthful bundle: miner A has a prior accrued balance.
    let truthful = build_audit_bundle(
        shares.clone(),
        fb.clone(),
        vec![CarryForwardBalance {
            recipient_id: "A".to_string(),
            order_key: "01".to_string(),
            p2mr_program_hex: p2mr(1),
            balance_sats: 50_000,
        }],
        PayoutPolicy::day_one_default(),
        &key,
        &ledger_signing_key(),
    )
    .unwrap();

    // Dishonest bundle: claim no prior balance.
    let dishonest = build_audit_bundle(
        shares,
        fb,
        Vec::new(),
        PayoutPolicy::day_one_default(),
        &key,
        &attacker_ledger_signing_key(),
    )
    .unwrap();

    verify_audit_bundle(&truthful, &ledger_public_key_hex()).unwrap();
    assert!(verify_audit_bundle(&dishonest, &ledger_public_key_hex()).is_err());
    eprintln!("T5c: verifier rejects dishonest prior=0 bundle against canonical prior attestation");
}

// ===========================================================================
// T6 — Reorg / maturity boundary
// ===========================================================================

#[test]
fn t6a_mature_block_silently_reversed_when_maturity_state_is_stale() {
    // Block at height 200 is height-mature (tip=1200 >= 200+1000), but
    // update_maturity_states was never called, so state is still Immature.
    // reverse_disconnected_blocks then reverses it SILENTLY (no error),
    // because it only errors when state == Mature. The invariant "matured
    // payouts never silently reverse" depends on operational ordering
    // (maturity sweep BEFORE reorg processing), which the code does not
    // enforce.
    let policy = PayoutPolicy::day_one_default();
    let manifest = dummy_manifest(500_000_000, vec![entitlement("A", "01", 1, 1)]);
    let pm = apply_payout_policy(&manifest, &[], &policy).unwrap();
    let entries = build_maturity_entries("blk-200", 200, &pm);

    // Tip is at 1200 (height-mature) but state was never swept.
    let stale_entries = entries.clone(); // still Immature
    let tip = 1_200_u64;
    assert!(
        tip >= 200 + QBIT_COINBASE_MATURITY_BLOCKS,
        "height-mature by tip"
    );

    let reversed = reverse_disconnected_blocks(&stale_entries, &["blk-200".to_string()], tip);
    assert!(
        matches!(
            reversed,
            Err(qbit_prism::PrismError::MaturePayoutDisconnect { .. })
        ),
        "height-mature but state-stale block is refused"
    );

    // If the sweep HAD run first, reversal would correctly error.
    let swept = update_maturity_states(&entries, tip);
    let err = reverse_disconnected_blocks(&swept, &["blk-200".to_string()], tip);
    assert!(
        matches!(
            err,
            Err(qbit_prism::PrismError::MaturePayoutDisconnect { .. })
        ),
        "after a maturity sweep the reversal correctly errors"
    );
    eprintln!("T6a: height-mature stale-state block reversal is refused");
}

#[test]
fn t6b_double_disconnect_is_idempotent() {
    let policy = PayoutPolicy::day_one_default();
    let manifest = dummy_manifest(500_000_000, vec![entitlement("A", "01", 1, 1)]);
    let pm = apply_payout_policy(&manifest, &[], &policy).unwrap();
    let entries = build_maturity_entries("blk-a", 200, &pm);
    let once = reverse_disconnected_blocks(&entries, &["blk-a".to_string()], 1_199).unwrap();
    let twice = reverse_disconnected_blocks(&once, &["blk-a".to_string()], 1_199).unwrap();
    assert_eq!(once, twice, "double-disconnect is idempotent");
}

#[test]
fn t6c_disconnect_then_reconverge_to_replacement() {
    let policy = PayoutPolicy::day_one_default();
    let manifest = dummy_manifest(500_000_000, vec![entitlement("A", "01", 1, 1)]);
    let pm = apply_payout_policy(&manifest, &[], &policy).unwrap();
    let entries_a = build_maturity_entries("blk-a", 200, &pm);
    let reversed = reverse_disconnected_blocks(&entries_a, &["blk-a".to_string()], 1_199).unwrap();
    let entries_b = build_maturity_entries("blk-b", 200, &pm);
    let mut combined = reversed.clone();
    combined.extend(entries_b.clone());
    let combined_bal = current_carry_forward_balances(&combined);
    let repl_bal = current_carry_forward_balances(&entries_b);
    assert_eq!(
        combined_bal, repl_bal,
        "carry-forward reconverges to replacement branch"
    );
}

#[test]
fn t6d_reversed_block_accrual_is_dropped_from_owed_balances() {
    // When an immature block is reversed, its accrued carry-forward must
    // disappear from owed balances (the snapshot reverts to the prior entry).
    let account = |block_hash: &str,
                   block_height: u64,
                   gross_amount_sats: u64,
                   prior_balance_sats: i128,
                   onchain_amount_sats: u64,
                   carry_forward_balance_sats: i128| {
        PayoutMaturityEntry {
            block_hash: block_hash.to_string(),
            block_height,
            account_type: PayoutPolicyAccountType::Miner,
            recipient_id: "A".to_string(),
            order_key: "01".to_string(),
            p2mr_program_hex: p2mr(1),
            gross_amount_sats,
            prior_balance_sats,
            candidate_balance_sats: prior_balance_sats + i128::from(gross_amount_sats),
            onchain_amount_sats,
            settlement_fee_sats: 0,
            carry_forward_balance_sats,
            action: if onchain_amount_sats > 0 {
                PayoutPolicyAction::Onchain
            } else {
                PayoutPolicyAction::Accrued
            },
            state: PayoutMaturityState::Immature,
        }
    };

    // Prior mature block gave A a balance.
    let prior_entries = vec![account("blk-1", 100, 1_000, 0, 0, 1_000)];
    let prior_balances = current_carry_forward_balances(&prior_entries);
    assert!(!prior_balances.is_empty());

    // New immature block builds on the prior balance.
    let new_entries = vec![account("blk-2", 150, 250, 1_000, 0, 1_250)];
    let mut combined = prior_entries.clone();
    combined.extend(new_entries.clone());
    let before_reverse = current_carry_forward_balances(&combined);
    assert_eq!(before_reverse[0].balance_sats, 1_250);

    // Reverse the immature block-2: balances revert to the block-1 snapshot.
    let reversed = reverse_disconnected_blocks(&combined, &["blk-2".to_string()], 1_000).unwrap();
    let after_reverse = current_carry_forward_balances(&reversed);
    assert_eq!(
        after_reverse, prior_balances,
        "reversing immature block reverts to prior snapshot"
    );
    assert_eq!(after_reverse[0].balance_sats, 1_000);
}

// ===========================================================================
// T7 — Consensus invariants
// ===========================================================================

#[test]
fn t7a_every_coinbase_output_is_p2mr_plus_one_op_return_witness_commitment() {
    let req = CoinbaseBuildRequest {
        block_height: 100,
        coinbase_value_sats: 500_000_000,
        entitlements: vec![entitlement("A", "01", 1, 1), entitlement("B", "02", 2, 2)],
        witness_nonce_hex: None,
        witness_merkle_leaves_hex: Vec::new(),
        coinbase_script_sig_suffix_hex: None,
        pinned_first_output: None,
    };
    let m = build_manifest(req).unwrap();
    // All miner outputs are P2MR.
    for o in &m.outputs {
        let spk = hex::decode(&o.script_pubkey_hex).unwrap();
        assert!(
            is_p2mr_script_pubkey(&spk),
            "output {} is not P2MR",
            o.recipient_id
        );
    }
    // Exactly one OP_RETURN witness commitment (6a24aa21a9ed...).
    assert!(
        m.witness_commitment_script_hex.starts_with("6a24aa21a9ed"),
        "witness commitment is OP_RETURN"
    );
    // The commitment is appended as a final zero-value output in the tx hex.
    assert!(m.coinbase_tx_hex.contains(&m.witness_commitment_script_hex));
}

#[test]
fn t7b_coinbase_scriptsig_within_2_to_100_bytes_for_representative_heights() {
    let heights = [1_u64, 2, 16, 17, 255, 256, 65535, 65536, 4_294_967_295];
    for h in heights {
        let req = CoinbaseBuildRequest {
            block_height: h,
            coinbase_value_sats: 500_000_000,
            entitlements: vec![entitlement("A", "01", 1, 1)],
            witness_nonce_hex: None,
            witness_merkle_leaves_hex: Vec::new(),
            coinbase_script_sig_suffix_hex: None,
            pinned_first_output: None,
        };
        let m = build_manifest(req).unwrap();
        let script = hex::decode(&m.coinbase_script_sig_hex).unwrap();
        assert!(
            (2..=MAX_COINBASE_SCRIPT_SIG_LEN).contains(&script.len()),
            "height {h}: scriptSig len {} not in 2..=100",
            script.len()
        );
    }
}

#[test]
fn t7c_height_zero_rejected() {
    let req = CoinbaseBuildRequest {
        block_height: 0,
        coinbase_value_sats: 500_000_000,
        entitlements: vec![entitlement("A", "01", 1, 1)],
        witness_nonce_hex: None,
        witness_merkle_leaves_hex: Vec::new(),
        coinbase_script_sig_suffix_hex: None,
        pinned_first_output: None,
    };
    let err = build_manifest(req).unwrap_err();
    assert!(
        matches!(err, qbit_pool_builder::BuilderError::HeightOverflow),
        "height 0 rejected: {err:?}"
    );
}

#[test]
fn t7d_500_output_coinbase_under_max_block_weight() {
    // 500 P2MR outputs is well under 2,000,000 bytes (WSF=1), so the builder's
    // MAX_BLOCK_WEIGHT guard should allow it.
    let ents: Vec<WeightedEntitlement> = (0..500)
        .map(|i| {
            entitlement(
                &format!("m{i:03}"),
                &format!("{i:03}"),
                (i % 251 + 1) as u8,
                (i as u128) + 1,
            )
        })
        .collect();
    let req = CoinbaseBuildRequest {
        block_height: 100,
        coinbase_value_sats: 500_000_000,
        entitlements: ents,
        witness_nonce_hex: None,
        witness_merkle_leaves_hex: Vec::new(),
        coinbase_script_sig_suffix_hex: None,
        pinned_first_output: None,
    };
    let m: PayoutManifest = build_manifest(req).unwrap();
    let tx_bytes = m.coinbase_tx_hex.len() / 2;
    assert_eq!(m.outputs.len(), 500);
    assert!(
        tx_bytes < 2_000_000,
        "500-output coinbase is {tx_bytes} bytes (< 2M)"
    );
    let approx_per_output = tx_bytes / 500;
    let overflow_count = 2_000_000 / approx_per_output.max(1);
    eprintln!(
        "T7d: 500-output coinbase={tx_bytes} bytes; MAX_BLOCK_WEIGHT guard still has ~{overflow_count} comparable outputs of headroom"
    );
}

#[test]
fn t7e_coinbase_weight_bytes_are_reported_separately_from_entitlement_weight() {
    // The coordinator computes weight headroom as 2_000_000 - len(hex)//2
    // used by the coordinator, assuming WSF=1 so weight == serialized
    // bytes. The Rust builder exposes total_weight as the sum of entitlement
    // WEIGHTS, not block weight, and exposes byte weight separately.
    let req = CoinbaseBuildRequest {
        block_height: 100,
        coinbase_value_sats: 500_000_000,
        entitlements: vec![entitlement("A", "01", 1, 42)],
        witness_nonce_hex: None,
        witness_merkle_leaves_hex: Vec::new(),
        coinbase_script_sig_suffix_hex: None,
        pinned_first_output: None,
    };
    let m = build_manifest(req).unwrap();
    // total_weight is the entitlement weight (42), NOT the tx byte weight.
    assert_eq!(
        m.total_weight, 42,
        "total_weight is entitlement weight, not byte weight"
    );
    let tx_bytes = m.coinbase_tx_hex.len() / 2;
    assert_eq!(
        m.coinbase_weight_bytes, tx_bytes,
        "serialized byte weight is exposed explicitly"
    );
    assert_ne!(
        m.total_weight as usize, tx_bytes,
        "entitlement weight is not serialized byte weight"
    );
}

#[test]
fn t7f_builder_does_not_validate_p2mr_program_distinctness() {
    // Two distinct recipients can share the same P2MR program. The builder
    // accepts this (it keys outputs by recipient/order/program). This is not
    // inherently a consensus violation, but it means entitlements can be
    // split across two "accounts" that pay the same on-chain program, which
    // the floor policy treats independently.
    let req = CoinbaseBuildRequest {
        block_height: 100,
        coinbase_value_sats: 500_000_000,
        entitlements: vec![
            entitlement("A", "01", 7, 1),
            entitlement("B", "02", 7, 1), // same p2mr byte
        ],
        witness_nonce_hex: None,
        witness_merkle_leaves_hex: Vec::new(),
        coinbase_script_sig_suffix_hex: None,
        pinned_first_output: None,
    };
    let m = build_manifest(req).unwrap();
    assert_eq!(m.outputs.len(), 2);
    // Both outputs pay the same scriptPubKey.
    assert_eq!(
        m.outputs[0].script_pubkey_hex,
        m.outputs[1].script_pubkey_hex
    );
}

// Determinism cross-check: building twice yields identical bytes.
#[test]
fn t7g_coinbase_is_byte_reproducible() {
    let req = CoinbaseBuildRequest {
        block_height: 100,
        coinbase_value_sats: 500_000_000,
        entitlements: vec![entitlement("A", "01", 1, 1), entitlement("B", "02", 2, 2)],
        witness_nonce_hex: None,
        witness_merkle_leaves_hex: Vec::new(),
        coinbase_script_sig_suffix_hex: None,
        pinned_first_output: None,
    };
    let a = build_manifest(req.clone()).unwrap();
    let b = build_manifest(req).unwrap();
    assert_eq!(a.coinbase_tx_hex, b.coinbase_tx_hex);
    assert_eq!(a.coinbase_txid, b.coinbase_txid);
    assert_eq!(a.coinbase_wtxid, b.coinbase_wtxid);
}
