//! The settlement of a payout selection that falls short (#974), decided by
//! the pool operator on 2026-12-23, against the policy as it stood before,
//! which is kept here verbatim as the reference: random inputs, the case of
//! a second round of drops, and what a verifier from before makes of a
//! settled block.

use super::weighted_allocation_tests::SplitMix64;
use super::*;

/// The seed of the random inputs below. The test names their count.
const SEED: u64 = 0x0974_2026_1223_0001;

/// The program the pool fee is paid to in every case that has one.
const FEE_PROGRAM: u8 = 250;

/// `apply_payout_policy` as it stood before the settlement (at 6bf5c712),
/// verbatim but for its name. The helpers it calls are the ones the policy
/// still calls; the settlement changed none of them.
pub(super) fn apply_payout_policy_before_the_settlement(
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

    let mut onchain_amounts = Vec::new();
    let eligible_indices = eligible_onchain_accounts(&accounts, min_output_sats);
    // The miner value is at least the floor (checked above) until work on the
    // fee program takes its share. Below the floor no miner output can be
    // emitted, so the pool fee sweeps it as when no balance reaches the floor.
    if eligible_indices.is_empty() || miner_payout_value_sats < min_output_sats {
        if pool_fee.is_none() {
            return Err(PrismError::NoOnchainRecipients);
        }
        add_swept_dust_to_pool_fee(&mut pool_fee, miner_payout_value_sats)?;
    } else {
        let eligible_candidate_sum = selected_candidate_balance_sum(&accounts, &eligible_indices)?;
        if eligible_candidate_sum < u128::from(miner_payout_value_sats) {
            if pool_fee.is_none() {
                return Err(PrismError::PayoutExceedsCandidateBalance {
                    coinbase_value_sats: miner_payout_value_sats,
                    selected_candidate_balance_sats: eligible_candidate_sum,
                });
            }
            onchain_amounts = pay_in_full_and_sweep(
                &accounts,
                eligible_indices,
                miner_payout_value_sats,
                &mut pool_fee,
            )?;
        } else {
            match select_onchain_accounts(&accounts, miner_payout_value_sats, min_output_sats)? {
                // Work on the fee program leaves a small miner value beside
                // unchanged carries, so dropping the accounts whose share fell
                // below the floor can leave too little to carry it. That is
                // settled as when the eligible balances fall short, instead
                // of failing each build while the work is in the window.
                OnchainSelection::Short(standing) if fee_program_gross_sats > 0 => {
                    onchain_amounts = pay_in_full_and_sweep(
                        &accounts,
                        standing,
                        miner_payout_value_sats,
                        &mut pool_fee,
                    )?;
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
                    onchain_amounts =
                        allocate_weighted_amounts(miner_payout_value_sats, &policy_weights)?;
                }
            }
        }
    }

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

fn program(byte: u8) -> String {
    hex::encode([byte; 32])
}

fn entitlement(index: usize, program_byte: u8, weight: u128) -> WeightedEntitlement {
    WeightedEntitlement {
        recipient_id: format!("miner-{index:02}"),
        order_key: format!("{index:02}"),
        p2mr_program_hex: program(program_byte),
        weight,
    }
}

fn carried(index: usize, program_byte: u8, balance_sats: i128) -> CarryForwardBalance {
    CarryForwardBalance {
        recipient_id: format!("miner-{index:02}"),
        order_key: format!("{index:02}"),
        p2mr_program_hex: program(program_byte),
        balance_sats,
    }
}

fn reward_manifest(
    coinbase_value_sats: u64,
    entitlements: Vec<WeightedEntitlement>,
) -> PrismRewardManifest {
    PrismRewardManifest {
        schema: "qbit.prism.reward-manifest.v1".to_string(),
        block_height: 101,
        coinbase_value_sats,
        network_difficulty: 1,
        window_multiplier: PRISM_WINDOW_MULTIPLIER,
        requested_window_weight: 8,
        counted_window_weight: entitlements.iter().map(|entry| entry.weight).sum(),
        anchor_job_issued_at_ms: 1_000,
        anchor_share_seq: 1,
        newest_share_seq: 1,
        oldest_share_seq: 1,
        cut: None,
        included_share_count: entitlements.len(),
        share_slice_digest_hex: "00".repeat(32),
        shares: Vec::new(),
        entitlements,
    }
}

fn policy(min_output_sats: Option<u64>, fee_bps: Option<u16>) -> PayoutPolicy {
    let mut policy = PayoutPolicy::day_one_default();
    policy.min_output_sats = min_output_sats;
    policy.pool_fee_policy = fee_bps.map(|fee_bps| PoolFeePolicy {
        fee_bps,
        recipient_id: "pool-fee".to_string(),
        order_key: "zz".to_string(),
        p2mr_program_hex: program(FEE_PROGRAM),
    });
    policy
}

struct Case {
    reward_manifest: PrismRewardManifest,
    prior_balances: Vec<CarryForwardBalance>,
    policy: PayoutPolicy,
}

/// A block of one to eight accounts drawn to sit where selection decides:
/// most balances are within a few sats of the floor or a small multiple of
/// it, beside accounts large enough to carry most of the miner value, ones
/// that carry and earn nothing, and ones in debt. One case in ten has no
/// pool fee, two in ten a fee of 0 bps, and one in eight work on the fee's
/// own program.
fn random_case(rng: &mut SplitMix64) -> Case {
    let min_output_sats = match rng.below(8) {
        0 => Some(1),
        1 => Some(2),
        2 => Some(1_000),
        3 => Some(100_000),
        _ => None,
    };
    let fee_bps = match rng.below(40) {
        0..=3 => None,
        4..=11 => Some(0),
        12 => Some(10_000),
        13..=20 => Some(1),
        21..=30 => Some(100),
        _ => Some(250),
    };
    let policy = policy(min_output_sats, fee_bps);
    let floor = policy.min_output_sats().unwrap();
    let jitter = |rng: &mut SplitMix64, span: u64| rng.below(span.max(1));

    let mut entitlements = Vec::new();
    let mut prior_balances = Vec::new();
    let accounts = 1 + rng.below(8) as usize;
    for index in 0..accounts {
        // One account in sixteen pays to the program of the account before
        // it, under its own recipient: the policy settles them as one.
        let program_byte = if index > 0 && rng.below(16) == 0 {
            index as u8
        } else {
            index as u8 + 1
        };
        let (gross, prior): (u64, i128) = match rng.below(20) {
            // Large: carries most of the value, with or without a carry.
            0..=5 => {
                let gross = floor * (2 + rng.below(40)) + jitter(rng, floor);
                let prior = match rng.below(5) {
                    0 => jitter(rng, floor),
                    1 => floor * rng.below(20) + jitter(rng, floor),
                    _ => 0,
                };
                (gross, i128::from(prior))
            }
            // At the floor: a balance from two sats below it to forty above.
            6..=11 => {
                let gross = jitter(rng, floor + 1);
                let balance = floor.saturating_sub(2) + rng.below(43);
                (gross, i128::from(balance) - i128::from(gross))
            }
            // Above the floor by up to half of it.
            12..=14 => {
                let gross = jitter(rng, floor + 1);
                let balance = floor + jitter(rng, floor / 2 + 1);
                (gross, i128::from(balance) - i128::from(gross))
            }
            // Below the floor.
            15..=16 => (
                jitter(rng, floor / 2 + 1),
                i128::from(jitter(rng, floor / 3 + 1)),
            ),
            // A carry and no work in the window.
            17..=18 => (
                0,
                i128::from(jitter(rng, 3 * floor + 1)) - i128::from(floor),
            ),
            // In debt.
            _ => (
                jitter(rng, 2 * floor + 1),
                -i128::from(jitter(rng, 4 * floor + 1)),
            ),
        };
        if gross > 0 {
            entitlements.push(entitlement(index, program_byte, u128::from(gross)));
        }
        if prior != 0 {
            prior_balances.push(carried(index, program_byte, prior));
        }
    }
    if rng.below(8) == 0 {
        let weight = 1 + floor * rng.below(10) + jitter(rng, floor);
        entitlements.push(entitlement(90, FEE_PROGRAM, u128::from(weight)));
        if rng.below(4) == 0 {
            prior_balances.push(carried(
                90,
                FEE_PROGRAM,
                i128::from(jitter(rng, 2 * floor + 1)),
            ));
        }
    }
    if entitlements.is_empty() {
        entitlements.push(entitlement(0, 1, u128::from(floor)));
    }

    // Seven cases in ten the weights are the gross amounts themselves: the
    // coinbase is the one whose value after the fee is their sum. The rest
    // scale it by a half to twice that.
    let weight_sum = entitlements
        .iter()
        .map(|entry| entry.weight as u64)
        .sum::<u64>();
    let miner_value = if rng.below(10) < 7 {
        weight_sum
    } else {
        weight_sum * (50 + rng.below(151)) / 100
    };
    let coinbase_value_sats = match fee_bps {
        Some(fee_bps) if fee_bps < 10_000 => {
            let coinbase = miner_value * 10_000 / (10_000 - u64::from(fee_bps));
            (coinbase..=coinbase + 2)
                .find(|coinbase| coinbase - coinbase * u64::from(fee_bps) / 10_000 >= miner_value)
                .unwrap()
        }
        _ => miner_value,
    };
    Case {
        reward_manifest: reward_manifest(coinbase_value_sats.max(1), entitlements),
        prior_balances,
        policy,
    }
}

fn miner_accounts(manifest: &PayoutPolicyManifest) -> Vec<&PayoutPolicyAccount> {
    manifest
        .accounts
        .iter()
        .filter(|account| account.account_type == PayoutPolicyAccountType::Miner)
        .collect()
}

/// What holds of every block the policy builds, settled or not: the outputs
/// sum to the block value; no miner output is below the floor (t3c); no
/// account is paid more than its balance (t3d) and each carries its balance
/// less what it was paid; what the pool fee output holds beyond the fee is
/// paid to no miner; and the carried balances grow by exactly that much.
/// Returns `(miner value, swept)`.
fn assert_block_invariants(case: &Case, manifest: &PayoutPolicyManifest) -> (u64, u64) {
    let floor = case.policy.min_output_sats().unwrap();
    let coinbase = case.reward_manifest.coinbase_value_sats;
    assert_eq!(manifest.coinbase_value_sats, coinbase);
    assert_eq!(
        manifest
            .onchain_entitlements
            .iter()
            .map(|entitlement| entitlement.weight)
            .sum::<u128>(),
        u128::from(coinbase)
    );
    assert_eq!(
        manifest
            .accounts
            .iter()
            .map(|account| account.onchain_amount_sats)
            .sum::<u64>(),
        coinbase
    );
    let (earned, swept, fee_output) = manifest.pool_fee.as_ref().map_or((0, 0, 0), |pool_fee| {
        (
            pool_fee.earned_pool_fee_sats,
            pool_fee.swept_dust_liability_sats,
            pool_fee.amount_sats,
        )
    });
    assert_eq!(fee_output, earned + swept);
    let miner_value = coinbase - earned;

    let miners = miner_accounts(manifest);
    let mut paid_sats = 0_u64;
    let mut carry_growth = 0_i128;
    for account in &miners {
        let balance = account.prior_balance_sats + i128::from(account.gross_amount_sats);
        assert_eq!(account.candidate_balance_sats, balance);
        let paid = account.onchain_amount_sats;
        assert!(paid == 0 || paid >= floor, "{paid} is below the floor");
        assert!(
            i128::from(paid) <= balance.max(0),
            "{paid} exceeds {balance}"
        );
        assert_eq!(
            account.carry_forward_balance_sats,
            balance - i128::from(paid)
        );
        assert_eq!(
            account.action,
            if paid > 0 {
                PayoutPolicyAction::Onchain
            } else {
                PayoutPolicyAction::Accrued
            }
        );
        paid_sats += paid;
        carry_growth += account.carry_forward_balance_sats - account.prior_balance_sats;
    }
    assert_eq!(
        miners
            .iter()
            .map(|account| account.gross_amount_sats)
            .sum::<u64>(),
        miner_value
    );
    assert_eq!(paid_sats + swept, miner_value);
    assert_eq!(carry_growth, i128::from(swept));
    (miner_value, swept)
}

#[derive(Default)]
struct Seen {
    built_as_before: usize,
    refused_as_before: usize,
    settled: usize,
    settled_with_nobody_paid: usize,
    settled_with_several_passed_over: usize,
    settled_paying_a_carried_balance: usize,
    settled_by_a_zero_bps_fee: usize,
    refused_shortfall_without_a_pool_fee: usize,
    built_as_before_with_a_sweep: usize,
    built_as_before_on_fee_program_work: usize,
    built_as_before_on_a_miner_value_below_the_floor: usize,
}

/// Every input the policy built before the settlement builds to the same
/// manifest, byte for byte; every input it refused for another reason is
/// refused the same; and every input it refused as a shortfall beside a pool
/// fee now builds, to the rule the operator chose.
#[test]
fn the_settlement_changes_only_the_shortfalls_the_policy_refused_and_settles_each_by_the_rule() {
    const CASES: usize = 200_000;
    let mut rng = SplitMix64(SEED);
    let mut seen = Seen::default();
    for case_index in 0..CASES {
        let case = random_case(&mut rng);
        let before = apply_payout_policy_before_the_settlement(
            &case.reward_manifest,
            &case.prior_balances,
            &case.policy,
        );
        let after = apply_payout_policy(&case.reward_manifest, &case.prior_balances, &case.policy);
        let floor = case.policy.min_output_sats().unwrap();
        match (before, after) {
            (Ok(before), Ok(after)) => {
                assert_eq!(after, before, "case {case_index}");
                assert_eq!(
                    serde_json::to_vec(&after).unwrap(),
                    serde_json::to_vec(&before).unwrap(),
                    "case {case_index}"
                );
                let (miner_value, swept) = assert_block_invariants(&case, &after);
                seen.built_as_before += 1;
                seen.built_as_before_on_a_miner_value_below_the_floor +=
                    usize::from(miner_value < floor);
                seen.built_as_before_with_a_sweep += usize::from(swept > 0);
                let fee_share = after.pool_fee.as_ref().map_or(0, |pool_fee| {
                    after.coinbase_value_sats * u64::from(pool_fee.fee_bps) / 10_000
                });
                seen.built_as_before_on_fee_program_work += usize::from(
                    after
                        .pool_fee
                        .as_ref()
                        .is_some_and(|pool_fee| pool_fee.earned_pool_fee_sats > fee_share),
                );
            }
            (Err(before), Err(after)) => {
                assert_eq!(
                    format!("{after:?}"),
                    format!("{before:?}"),
                    "case {case_index}"
                );
                seen.refused_as_before += 1;
                // A shortfall is refused only where no pool fee output can
                // take the rest.
                if matches!(
                    after,
                    PrismError::PayoutExceedsCandidateBalance { .. }
                        | PrismError::NoOnchainRecipients
                ) {
                    assert!(case.policy.pool_fee_policy.is_none(), "case {case_index}");
                    seen.refused_shortfall_without_a_pool_fee += 1;
                }
            }
            (Ok(before), Err(after)) => {
                panic!(
                    "case {case_index} built before and is refused now: {after:?} for {before:?}"
                )
            }
            (Err(refusal), Ok(settled)) => {
                let (miner_value, swept) = assert_block_invariants(&case, &settled);
                let pool_fee = settled
                    .pool_fee
                    .as_ref()
                    .expect("only a pool fee settles a shortfall");
                // No work on the fee program: with it the shortfall was
                // settled before, by the same rule.
                assert_eq!(
                    pool_fee.earned_pool_fee_sats,
                    settled.coinbase_value_sats * u64::from(pool_fee.fee_bps) / 10_000,
                    "case {case_index}"
                );
                let miners = miner_accounts(&settled);
                let (paid, passed_over): (Vec<&PayoutPolicyAccount>, Vec<&PayoutPolicyAccount>) =
                    miners
                        .into_iter()
                        .partition(|account| account.onchain_amount_sats > 0);
                // A standing account is paid its whole balance and carries
                // nothing; every other account is paid nothing and carries
                // its balance before the block plus what it earned in it.
                for account in &paid {
                    assert_eq!(
                        i128::from(account.onchain_amount_sats),
                        account.candidate_balance_sats,
                        "case {case_index}"
                    );
                    assert_eq!(account.carry_forward_balance_sats, 0, "case {case_index}");
                }
                for account in &passed_over {
                    assert_eq!(
                        account.carry_forward_balance_sats,
                        account.prior_balance_sats + i128::from(account.gross_amount_sats),
                        "case {case_index}"
                    );
                }
                // What is swept is what the accounts not paid earned in the
                // block, less the part of it that paid the standing accounts'
                // carried balances.
                let earned_unpaid = passed_over
                    .iter()
                    .map(|account| i128::from(account.gross_amount_sats))
                    .sum::<i128>();
                let carried_paid = paid
                    .iter()
                    .map(|account| account.prior_balance_sats)
                    .sum::<i128>();
                assert_eq!(
                    i128::from(swept),
                    earned_unpaid - carried_paid,
                    "case {case_index}"
                );
                assert!(swept > 0, "case {case_index}");
                // The accounts paid are the ones selection left standing:
                // the refusal before named their balances.
                let paid_sum = paid
                    .iter()
                    .map(|account| u128::from(account.onchain_amount_sats))
                    .sum::<u128>();
                match refusal {
                    PrismError::NoOnchainRecipients => {
                        assert!(paid.is_empty(), "case {case_index}")
                    }
                    PrismError::PayoutExceedsCandidateBalance {
                        coinbase_value_sats,
                        selected_candidate_balance_sats,
                    } => {
                        assert!(!paid.is_empty(), "case {case_index}");
                        assert_eq!(coinbase_value_sats, miner_value, "case {case_index}");
                        assert_eq!(
                            selected_candidate_balance_sats, paid_sum,
                            "case {case_index}"
                        );
                    }
                    other => panic!("case {case_index} was refused before as {other:?}"),
                }
                let passed_over_at_the_floor = passed_over
                    .iter()
                    .filter(|account| account.candidate_balance_sats >= i128::from(floor))
                    .count();
                assert!(passed_over_at_the_floor > 0, "case {case_index}");
                seen.settled += 1;
                seen.settled_with_nobody_paid += usize::from(paid.is_empty());
                seen.settled_with_several_passed_over += usize::from(passed_over_at_the_floor > 1);
                seen.settled_paying_a_carried_balance += usize::from(carried_paid > 0);
                seen.settled_by_a_zero_bps_fee += usize::from(pool_fee.fee_bps == 0);
            }
        }
    }
    // The generator reaches every kind of input the comparison is about.
    eprintln!(
        "{CASES} cases: {} built as before ({} with a sweep, {} on fee-program work, {} on a miner \
         value below the floor), {} refused \
         as before ({} a shortfall with no pool fee), {} settled ({} with nobody paid, {} with \
         several passed over, {} paying a carried balance, {} by a 0-bps fee)",
        seen.built_as_before,
        seen.built_as_before_with_a_sweep,
        seen.built_as_before_on_fee_program_work,
        seen.built_as_before_on_a_miner_value_below_the_floor,
        seen.refused_as_before,
        seen.refused_shortfall_without_a_pool_fee,
        seen.settled,
        seen.settled_with_nobody_paid,
        seen.settled_with_several_passed_over,
        seen.settled_paying_a_carried_balance,
        seen.settled_by_a_zero_bps_fee,
    );
    assert_eq!(
        seen.built_as_before + seen.refused_as_before + seen.settled,
        CASES
    );
    assert!(seen.built_as_before >= CASES / 2);
    assert!(seen.built_as_before_with_a_sweep >= CASES / 10);
    assert!(seen.built_as_before_on_fee_program_work >= CASES / 20);
    assert!(seen.built_as_before_on_a_miner_value_below_the_floor >= CASES / 200);
    assert!(seen.refused_shortfall_without_a_pool_fee >= CASES / 100);
    assert!(seen.settled >= CASES / 20);
    assert!(seen.settled_with_nobody_paid >= CASES / 200);
    assert!(seen.settled_with_several_passed_over >= CASES / 200);
    assert!(seen.settled_paying_a_carried_balance >= CASES / 200);
    assert!(seen.settled_by_a_zero_bps_fee >= CASES / 200);
}

fn amounts(allocation: &[(WeightedEntitlement, u64)]) -> Vec<u64> {
    allocation.iter().map(|(_, amount)| *amount).collect()
}

/// `(earned this block, paid on chain, carried after)` of each miner account,
/// in canonical order.
fn settled(manifest: &PayoutPolicyManifest) -> Vec<(u64, u64, i128)> {
    miner_accounts(manifest)
        .iter()
        .map(|account| {
            (
                account.gross_amount_sats,
                account.onchain_amount_sats,
                account.carry_forward_balance_sats,
            )
        })
        .collect()
}

/// A second round of drops. When an account is dropped, the value is
/// prorated again over fewer balances, so every share left grows, but the
/// sats that rounding leaves are handed out afresh: an account that stood at
/// the floor on one of them can lose it and fall a sat short. Here that
/// leaves two large accounts 565 sats short of the miner value, and the
/// settlement pays them whole and sweeps the 565 the two small ones earned.
#[test]
fn a_second_round_passes_over_the_account_that_stood_on_a_remainder_sat() {
    const MINER_VALUE: u64 = 584_516_856;
    let balances = [201_120_350_u64, 383_395_941, 14_720, 14_720];
    let shares_over = |standing: &[usize]| {
        let weights = standing
            .iter()
            .map(|index| entitlement(*index, *index as u8 + 1, u128::from(balances[*index])))
            .collect::<Vec<_>>();
        amounts(&allocate_weighted_amounts(MINER_VALUE, &weights).unwrap())
    };
    // Round one: both small shares are 14,719 and a fraction, and the one
    // sat left goes to the first of them. The other is dropped.
    assert_eq!(
        shares_over(&[0, 1, 2, 3]),
        vec![201_110_415, 383_377_002, 14_720, 14_719]
    );
    // Round two: its share has grown, by less than a sat, and the sat left
    // now goes to a large account. It is dropped as well.
    assert_eq!(
        shares_over(&[0, 1, 2]),
        vec![201_115_480, 383_386_657, 14_719]
    );
    // Round three: the two large accounts hold less than the miner value.
    assert_eq!(balances[0] + balances[1] + 565, MINER_VALUE);

    // The large accounts earn their whole balance in this block; the small
    // ones earn 283 and 282 and carry the rest of their 14,720 in.
    let gross = [balances[0], balances[1], 283, 282];
    assert_eq!(gross.iter().sum::<u64>(), MINER_VALUE);
    let manifest = reward_manifest(
        MINER_VALUE,
        (0..4)
            .map(|index| entitlement(index, index as u8 + 1, u128::from(gross[index])))
            .collect(),
    );
    let prior_balances = vec![carried(2, 3, 14_720 - 283), carried(3, 4, 14_720 - 282)];
    let policy = policy(None, Some(0));
    assert_eq!(policy.min_output_sats().unwrap(), 14_720);

    let built = apply_payout_policy(&manifest, &prior_balances, &policy).unwrap();
    assert_eq!(
        settled(&built),
        vec![
            (balances[0], balances[0], 0),
            (balances[1], balances[1], 0),
            (283, 0, 14_720),
            (282, 0, 14_720),
        ]
    );
    let pool_fee = built.pool_fee.as_ref().unwrap();
    assert_eq!(
        (
            pool_fee.earned_pool_fee_sats,
            pool_fee.swept_dust_liability_sats,
            pool_fee.amount_sats
        ),
        (0, 565, 565)
    );
    let refusal =
        apply_payout_policy_before_the_settlement(&manifest, &prior_balances, &policy).unwrap_err();
    assert!(
        matches!(
            refusal,
            PrismError::PayoutExceedsCandidateBalance {
                coinbase_value_sats: MINER_VALUE,
                selected_candidate_balance_sats: 584_516_291,
            }
        ),
        "{refusal:?}"
    );
}

fn share(share_seq: u64, miner: &str, program_byte: u8, difficulty: u128) -> AcceptedShare {
    AcceptedShare {
        share_seq,
        share_id: format!("share-{share_seq}"),
        miner_id: miner.to_string(),
        order_key: miner.to_string(),
        p2mr_program_hex: program(program_byte),
        share_difficulty: difficulty,
        network_difficulty: 10,
        template_height: 100,
        job_id: "job-1".to_string(),
        job_issued_at_ms: 1_000,
        accepted_at_ms: 1_000,
        ntime: 1_800_000_000,
        credit_policy: None,
    }
}

/// What a verifier built before the settlement makes of a settled block. Its
/// first step on the payout policy is to recompute it from the bundle's own
/// window, prior balances and policy, and to return a refusal as it stands
/// (`verify_audit_bundle`). That recomputation is the reference above, so
/// such a verifier refuses the bundle with the shortfall refusal it always
/// gave; the verifier of this build accepts it.
#[test]
fn a_verifier_from_before_the_settlement_refuses_a_settled_block_as_a_shortfall() {
    let manifest_key = ManifestSigningKey::from_seed_hex(&"42".repeat(32)).unwrap();
    let ledger_key = ManifestSigningKey::from_seed_hex(&"43".repeat(32)).unwrap();
    let found_block = |coinbase_value_sats| FoundBlock {
        block_height: 101,
        coinbase_value_sats,
        network_difficulty: 10,
        anchor_job_issued_at_ms: 1_001,
    };
    let before = |bundle: &AuditBundle| {
        apply_payout_policy_before_the_settlement(
            &bundle.reward_manifest,
            &bundle.prior_balances,
            &bundle.payout_policy,
        )
        .unwrap_err()
        .to_string()
    };

    // One account passed over: the case of #974.
    let bundle = build_audit_bundle(
        vec![share(1, "a", 1, 9), share(2, "b", 2, 1)],
        found_block(101_010),
        vec![CarryForwardBalance {
            recipient_id: "b".to_string(),
            order_key: "b".to_string(),
            p2mr_program_hex: program(2),
            balance_sats: 5_000,
        }],
        policy(None, Some(100)),
        &manifest_key,
        &ledger_key,
    )
    .unwrap();
    verify_audit_bundle(&bundle, &ledger_key.public_key_hex()).unwrap();
    assert_eq!(
        settled(&bundle.payout_policy_manifest),
        vec![(90_000, 90_000, 0), (10_000, 0, 15_000)]
    );
    assert_eq!(
        before(&bundle),
        "on-chain payouts would exceed selected candidate balances: coinbase value 100000 > \
         selected candidate balance 90000"
    );

    // No account left standing.
    let bundle = build_audit_bundle(
        vec![share(1, "a", 1, 1), share(2, "b", 2, 1)],
        found_block(20_202),
        ["a", "b"]
            .into_iter()
            .zip([1_u8, 2])
            .map(|(miner, program_byte)| CarryForwardBalance {
                recipient_id: miner.to_string(),
                order_key: miner.to_string(),
                p2mr_program_hex: program(program_byte),
                balance_sats: 5_000,
            })
            .collect(),
        policy(None, Some(100)),
        &manifest_key,
        &ledger_key,
    )
    .unwrap();
    verify_audit_bundle(&bundle, &ledger_key.public_key_hex()).unwrap();
    assert_eq!(
        settled(&bundle.payout_policy_manifest),
        vec![(10_000, 0, 15_000), (10_000, 0, 15_000)]
    );
    assert_eq!(
        before(&bundle),
        "no on-chain payout recipient remains after applying minimum output floor"
    );
}
