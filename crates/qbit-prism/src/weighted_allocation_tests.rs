//! The payout policy's weighted allocation over the whole width the crate
//! supports (#974): bit for bit the amounts of the `u128` arithmetic it
//! replaced wherever that did not overflow, and exact where it did.

use super::*;

/// The seed of every random input below. Each test names its count.
const SEED: u64 = 0x0974_2026_1221_0001;

/// SplitMix64: deterministic and dependency-free.
pub(super) struct SplitMix64(pub(super) u64);

impl SplitMix64 {
    pub(super) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    pub(super) fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }

    /// A value of at most `max_bits` bits. Its width is drawn first, so small
    /// and large values are equally likely, and three draws in eight sit on
    /// an edge of that width (all ones, the top bit alone, all ones less a
    /// few): the carries a wide multiply or division gets wrong first.
    fn value(&mut self, max_bits: u32) -> u128 {
        if max_bits == 0 {
            return 0;
        }
        let bits = 1 + self.below(u64::from(max_bits)) as u32;
        let all_ones = u128::MAX >> (u128::BITS - bits);
        let uniform = (u128::from(self.next_u64()) << 64) | u128::from(self.next_u64());
        match self.below(8) {
            0 => all_ones,
            1 => 1 << (bits - 1),
            2 => all_ones - (uniform & all_ones & 0xF),
            _ => uniform & all_ones,
        }
    }
}

fn bit_length(value: u64) -> u32 {
    u64::BITS - value.leading_zeros()
}

fn entitlement(index: usize, weight: u128) -> WeightedEntitlement {
    WeightedEntitlement {
        recipient_id: format!("miner-{index:02}"),
        order_key: format!("{index:02}"),
        p2mr_program_hex: hex::encode([index as u8 + 1; 32]),
        weight,
    }
}

fn amounts(allocation: &[(WeightedEntitlement, u64)]) -> Vec<u64> {
    allocation.iter().map(|(_, amount)| *amount).collect()
}

fn reward_manifest(coinbase_value_sats: u64, weights: &[u128]) -> PrismRewardManifest {
    let entitlements = weights
        .iter()
        .enumerate()
        .map(|(index, weight)| entitlement(index, *weight))
        .collect::<Vec<_>>();
    PrismRewardManifest {
        schema: "qbit.prism.reward-manifest.v1".to_string(),
        block_height: 101,
        coinbase_value_sats,
        network_difficulty: 1,
        window_multiplier: PRISM_WINDOW_MULTIPLIER,
        requested_window_weight: 8,
        // Not read by the policy, and the weights may not sum within u128.
        counted_window_weight: 0,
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

/// What each miner is credited for the block, in entitlement order, through
/// the policy's entry point.
fn policy_gross_amounts(
    coinbase_value_sats: u64,
    weights: &[u128],
) -> Result<Vec<u64>, PrismError> {
    let manifest = apply_payout_policy(
        &reward_manifest(coinbase_value_sats, weights),
        &[],
        &PayoutPolicy::day_one_default(),
    )?;
    Ok(manifest
        .accounts
        .iter()
        .map(|account| account.gross_amount_sats)
        .collect())
}

/// The allocation as it stood before #974, verbatim: the product is formed in
/// `u128` and an overflow refuses the allocation. The reference the wide
/// arithmetic is compared against on every input this accepts.
fn allocate_weighted_amounts_in_u128(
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
            let product = u128::from(total_sats)
                .checked_mul(entitlement.weight)
                .ok_or(PrismError::PayoutPolicyOverflow)?;
            let base = product / total_weight;
            let remainder = product % total_weight;
            let amount = u64::try_from(base).map_err(|_| PrismError::PayoutPolicyOverflow)?;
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

/// `total_sats * weight` divided by `total_weight`, quotient and remainder,
/// without ever forming the product: the multiplication is done by doubling
/// and adding, and the running value is kept as a quotient and a remainder
/// below the divisor throughout. An independent route to the number
/// [`weighted_share`] computes, valid at every width.
fn weighted_share_by_doubling(total_sats: u64, weight: u128, total_weight: u128) -> (u128, u128) {
    assert!(weight <= total_weight && total_weight > 0);
    // The sum of two values below the divisor, as (whether it reached the
    // divisor, what is left), without overflowing.
    let add = |left: u128, right: u128| {
        if left >= total_weight - right {
            (1, left - (total_weight - right))
        } else {
            (0, left + right)
        }
    };
    let (weight_quotient, weight_remainder) = if weight == total_weight {
        (1, 0)
    } else {
        (0, weight)
    };
    let (mut quotient, mut remainder) = (0_u128, 0_u128);
    for bit in (0..u64::BITS).rev() {
        let (reached, doubled) = add(remainder, remainder);
        quotient = 2 * quotient + reached;
        remainder = doubled;
        if (total_sats >> bit) & 1 == 1 {
            let (reached, sum) = add(remainder, weight_remainder);
            quotient += weight_quotient + reached;
            remainder = sum;
        }
    }
    (quotient, remainder)
}

/// A share whose product fits `u128`, as the arithmetic before #974 needed:
/// the weight is drawn below 2^(128 - the total's width).
fn in_range_share(rng: &mut SplitMix64) -> (u64, u128, u128) {
    loop {
        let total_sats = rng.value(64) as u64;
        let weight = rng.value(128 - bit_length(total_sats));
        let total_weight = weight.saturating_add(rng.value(128));
        if total_weight > 0 {
            return (total_sats, weight, total_weight);
        }
    }
}

/// A share whose product does not fit `u128`.
fn past_u128_share(rng: &mut SplitMix64) -> (u64, u128, u128) {
    loop {
        let total_sats = rng.value(64) as u64;
        let weight = rng.value(128);
        if u128::from(total_sats).checked_mul(weight).is_none() {
            return (total_sats, weight, weight.saturating_add(rng.value(128)));
        }
    }
}

#[test]
fn weighted_share_matches_the_u128_arithmetic_on_random_in_range_inputs() {
    const CASES: usize = 1_000_000;
    let mut rng = SplitMix64(SEED);
    for case in 0..CASES {
        let (total_sats, weight, total_weight) = in_range_share(&mut rng);
        let product = u128::from(total_sats)
            .checked_mul(weight)
            .expect("the input is in range");
        let expected = (product / total_weight, product % total_weight);
        assert_eq!(
            weighted_share(total_sats, weight, total_weight)
                .map(|(amount, remainder)| (u128::from(amount), remainder)),
            Some(expected),
            "case {case}: {total_sats} * {weight} / {total_weight}"
        );
        // The reference the tests past u128 rely on agrees here too, where
        // the answer is known.
        assert_eq!(
            weighted_share_by_doubling(total_sats, weight, total_weight),
            expected,
            "case {case}: {total_sats} * {weight} / {total_weight}"
        );
    }
}

#[test]
fn allocation_matches_the_u128_allocation_on_random_in_range_inputs() {
    const CASES: usize = 100_000;
    let mut rng = SplitMix64(SEED ^ 1);
    let mut handed_out_remainders = 0_usize;
    for case in 0..CASES {
        let total_sats = rng.value(64) as u64;
        // Up to 16 weights whose products with the total fit `u128`, and
        // whose sum does. One weight in three repeats its neighbour's, so
        // remainders tie and the canonical order decides who gets a sat; the
        // keys are drawn from a few values so that order runs through the
        // order key, the recipient and the program.
        let max_bits = (128 - bit_length(total_sats)).min(123);
        let count = 1 + rng.below(16) as usize;
        let mut entitlements: Vec<WeightedEntitlement> = Vec::with_capacity(count);
        for index in 0..count {
            let weight = match entitlements.last() {
                Some(previous) if rng.below(3) == 0 => previous.weight,
                _ => rng.value(max_bits),
            };
            entitlements.push(WeightedEntitlement {
                recipient_id: format!("miner-{}", rng.below(4)),
                order_key: format!("{}", rng.below(4)),
                p2mr_program_hex: hex::encode([index as u8 + 1; 32]),
                weight,
            });
        }

        let expected = allocate_weighted_amounts_in_u128(total_sats, &entitlements);
        let actual = allocate_weighted_amounts(total_sats, &entitlements);
        match (expected, actual) {
            (Ok(expected), Ok(actual)) => {
                assert_eq!(
                    actual, expected,
                    "case {case}: {total_sats} over {entitlements:?}"
                );
                let total_weight = entitlements
                    .iter()
                    .map(|entitlement| entitlement.weight)
                    .sum::<u128>();
                let rounded_down = entitlements
                    .iter()
                    .map(|entitlement| u128::from(total_sats) * entitlement.weight / total_weight)
                    .sum::<u128>();
                if rounded_down < u128::from(total_sats) {
                    handed_out_remainders += 1;
                }
            }
            // In range, the one refusal is a weight total of zero.
            (Err(PrismError::PayoutPolicyOverflow), Err(PrismError::PayoutPolicyOverflow)) => {
                assert!(entitlements
                    .iter()
                    .all(|entitlement| entitlement.weight == 0));
            }
            (expected, actual) => panic!(
                "case {case}: {total_sats} over {entitlements:?}: {actual:?}, was {expected:?}"
            ),
        }
    }
    // The comparison covers the order remainders are handed out in, not only
    // allocations that divide evenly.
    assert!(handed_out_remainders > CASES / 2, "{handed_out_remainders}");
}

#[test]
fn allocation_is_exact_when_the_product_exceeds_u128() {
    // By hand. 2^34 sats over the weights 2^94 - 1 and 2^94: the first
    // product is 2^34 short of 2^128 and the second is 2^128 itself. Against
    // a total of 2^95 - 1 the shares are 2^33 - 1 and 2^33, and the sat left
    // goes to the first, whose remainder is the larger.
    let edge = [(1_u128 << 94) - 1, 1 << 94];
    let edge_total = (1_u128 << 95) - 1;
    assert_eq!(
        weighted_share(1 << 34, edge[0], edge_total),
        Some(((1 << 33) - 1, edge_total - (1 << 33)))
    );
    assert_eq!(
        weighted_share(1 << 34, edge[1], edge_total),
        Some((1 << 33, 1 << 33))
    );
    assert_eq!(
        policy_gross_amounts(1 << 34, &edge).unwrap(),
        vec![1 << 33, 1 << 33]
    );

    // A 21,000,000,000-sat coinbase over three programs near 2^100, the
    // scale `window.rs` documents for a mainnet-sized target. Every product
    // is past 2^128; the amounts are computed in unbounded integers.
    let mainnet = [
        0x000c_0000_1234_5678_9abc_def0_1357_u128,
        0x0010_0000_0000_fedc_ba98_7654_3210,
        0x000a_0000_0000_0000_0000_0000_0001,
    ];
    let mainnet_total = mainnet.iter().sum::<u128>();
    assert!(mainnet
        .iter()
        .all(|weight| 21_000_000_000_u128.checked_mul(*weight).is_none()));
    assert_eq!(
        mainnet
            .iter()
            .map(|weight| weighted_share(21_000_000_000, *weight, mainnet_total))
            .collect::<Vec<_>>(),
        vec![
            Some((6_631_579_357, 1_837_858_231_543_640_792_508_500_116_280)),
            Some((8_842_105_010, 2_259_601_342_786_245_818_973_058_260_400)),
            Some((5_526_315_631, 1_923_880_948_727_049_130_130_692_811_240)),
        ]
    );
    // The two sats left go to the two largest remainders.
    assert_eq!(
        policy_gross_amounts(21_000_000_000, &mainnet).unwrap(),
        vec![6_631_579_357, 8_842_105_011, 5_526_315_632]
    );

    // Random shares past u128 against the doubling reference, which
    // `weighted_share_matches_the_u128_arithmetic_on_random_in_range_inputs`
    // holds to the `u128` arithmetic where that is exact.
    const CASES: usize = 1_000_000;
    let mut rng = SplitMix64(SEED ^ 2);
    for case in 0..CASES {
        let (total_sats, weight, total_weight) = past_u128_share(&mut rng);
        assert_eq!(
            weighted_share(total_sats, weight, total_weight)
                .map(|(amount, remainder)| (u128::from(amount), remainder)),
            Some(weighted_share_by_doubling(total_sats, weight, total_weight)),
            "case {case}: {total_sats} * {weight} / {total_weight}"
        );
    }
}

#[test]
fn allocation_past_u128_still_sums_to_the_total() {
    const CASES: usize = 50_000;
    let mut rng = SplitMix64(SEED ^ 3);
    for case in 0..CASES {
        // Up to 16 weights, the first with a product past u128, the rest of
        // any size the sum still has room for.
        let (total_sats, first_weight, _) = past_u128_share(&mut rng);
        let mut weights = vec![first_weight];
        let mut total_weight = first_weight;
        for _ in 0..rng.below(16) {
            let weight = rng.value(128).min(u128::MAX - total_weight);
            weights.push(weight);
            total_weight += weight;
        }
        let entitlements = weights
            .iter()
            .enumerate()
            .map(|(index, weight)| entitlement(index, *weight))
            .collect::<Vec<_>>();

        let allocation = allocate_weighted_amounts(total_sats, &entitlements)
            .unwrap_or_else(|err| panic!("case {case}: {total_sats} over {weights:?}: {err:?}"));
        assert_eq!(
            amounts(&allocation)
                .iter()
                .map(|amount| u128::from(*amount))
                .sum::<u128>(),
            u128::from(total_sats),
            "case {case}: {total_sats} over {weights:?}"
        );
        // Each amount is its exact share rounded down, or one sat more.
        for ((_, amount), weight) in allocation.iter().zip(&weights) {
            let (floor, _) = weighted_share_by_doubling(total_sats, *weight, total_weight);
            assert!(
                u128::from(*amount) == floor || u128::from(*amount) == floor + 1,
                "case {case}: {amount} for {weight} of {weights:?}, exact share {floor}"
            );
        }
    }

    // And through the policy, at the largest total and the largest coinbase:
    // three weights that sum to u128::MAX.
    let largest = [
        (1_u128 << 127) - 1,
        (1 << 126) + 12_345,
        (1 << 126) - 12_345,
    ];
    assert_eq!(largest.iter().sum::<u128>(), u128::MAX);
    assert_eq!(
        policy_gross_amounts(u64::MAX, &largest).unwrap(),
        vec![
            9_223_372_036_854_775_807,
            4_611_686_018_427_387_904,
            4_611_686_018_427_387_904
        ]
    );
}

#[test]
fn allocation_refuses_a_weight_total_beyond_u128() {
    let overflow = |result: Result<Vec<u64>, PrismError>| {
        assert!(
            matches!(result, Err(PrismError::PayoutPolicyOverflow)),
            "{result:?}"
        );
    };
    // One past u128::MAX, across two programs: refused by the allocation.
    let beyond = [u128::MAX, 1];
    overflow(
        allocate_weighted_amounts(
            21_000_000_000,
            &[entitlement(0, beyond[0]), entitlement(1, beyond[1])],
        )
        .map(|allocation| amounts(&allocation)),
    );
    overflow(policy_gross_amounts(21_000_000_000, &beyond));
    // And on one program, where the policy adds the weights up first.
    let mut one_program = reward_manifest(21_000_000_000, &beyond);
    one_program.entitlements[1].p2mr_program_hex =
        one_program.entitlements[0].p2mr_program_hex.clone();
    overflow(
        apply_payout_policy(&one_program, &[], &PayoutPolicy::day_one_default())
            .map(|manifest| vec![manifest.coinbase_value_sats]),
    );

    // The weights are summed before anything is divided, so a sum that
    // would wrap round to a weight's own size is refused as well, and for an
    // allocation of nothing too.
    for total_sats in [0, 21_000_000_000] {
        overflow(
            allocate_weighted_amounts(
                total_sats,
                &[
                    entitlement(0, 1 << 127),
                    entitlement(1, 1 << 127),
                    entitlement(2, 1 << 127),
                ],
            )
            .map(|allocation| amounts(&allocation)),
        );
    }

    // u128::MAX itself is a total like any other: the share of the weight
    // that is all of it but one is the whole value less a fraction of a sat,
    // and it gets that sat back as the larger remainder.
    assert_eq!(
        weighted_share(21_000_000_000, u128::MAX - 1, u128::MAX),
        Some((20_999_999_999, u128::MAX - 21_000_000_000))
    );
    assert_eq!(
        weighted_share(21_000_000_000, 1, u128::MAX),
        Some((0, 21_000_000_000))
    );
    assert_eq!(
        policy_gross_amounts(21_000_000_000, &[u128::MAX - 1, 1]).unwrap(),
        vec![21_000_000_000, 0]
    );
}

#[test]
fn allocation_boundaries_hold_through_the_payout_policy() {
    // A single weight takes the whole value, whatever its size.
    for weight in [1, u128::from(u64::MAX), 1 << 94, u128::MAX] {
        assert_eq!(
            weighted_share(u64::MAX, weight, weight),
            Some((u64::MAX, 0))
        );
        assert_eq!(
            policy_gross_amounts(21_000_000_000, &[weight]).unwrap(),
            vec![21_000_000_000]
        );
    }

    // A weight total of zero has nothing to divide by: refused, as before,
    // for no entitlement and for entitlements that all weigh nothing.
    assert_eq!(weighted_share(21_000_000_000, 0, 0), None);
    for weights in [&[][..], &[0, 0][..]] {
        let result = policy_gross_amounts(21_000_000_000, weights);
        assert!(
            matches!(result, Err(PrismError::PayoutPolicyOverflow)),
            "{result:?}"
        );
    }

    // A total of zero sats allocates nothing to anyone, at any width.
    assert_eq!(
        amounts(
            &allocate_weighted_amounts(0, &[entitlement(0, u128::MAX - 7), entitlement(1, 7)])
                .unwrap()
        ),
        vec![0, 0]
    );

    // The allocation never passes a weight above the total. The helper is
    // still exact there while the quotient fits 64 bits, and declines at the
    // first one that does not instead of returning it truncated.
    assert_eq!(weighted_share(1, 3, 2), Some((1, 1)));
    assert_eq!(weighted_share((1 << 63) - 1, 2, 1), Some((u64::MAX - 1, 0)));
    assert_eq!(weighted_share(1 << 63, 2, 1), None);
    assert_eq!(weighted_share(u64::MAX, 1 << 101, 1 << 100), None);
}

/// Multiplying every weight by one factor changes no share. The small weights
/// are in the range the `u128` arithmetic covered; scaled by an odd factor of
/// 110 bits their products are all past it, and the policy must settle the
/// block identically: what each miner is credited, who is selected, what is
/// paid on chain and carried, and the pool fee.
#[test]
fn scaling_every_weight_past_u128_leaves_the_payout_unchanged() {
    const COINBASE: u64 = 100_000_000;
    // Two pairs of equal weights tie on their remainders, and the two miners
    // of weight 1 are credited less than the floor.
    let small = [7_u128, 11, 13, 1_009, 5_003, 5_003, 1, 1];
    let factor = (1_u128 << 109) + 0x0123_4567_89ab_cdef_0123_4567;
    let scaled = small.map(|weight| weight * factor);
    // Even the miner value, the coinbase less the fee, overflows on each.
    assert!(scaled
        .iter()
        .all(|weight| u128::from(COINBASE / 2).checked_mul(*weight).is_none()));

    let mut policy = PayoutPolicy::day_one_default();
    policy.pool_fee_policy = Some(PoolFeePolicy {
        fee_bps: 125,
        recipient_id: "pool-fee".to_string(),
        order_key: "zz".to_string(),
        p2mr_program_hex: hex::encode([0xfe; 32]),
    });
    // A carry that lifts one of the smallest miners over the floor, and one
    // for a miner with no work in the window.
    let prior_balances = vec![
        CarryForwardBalance {
            recipient_id: "miner-06".to_string(),
            order_key: "06".to_string(),
            p2mr_program_hex: hex::encode([7; 32]),
            balance_sats: 20_000_000,
        },
        CarryForwardBalance {
            recipient_id: "miner-90".to_string(),
            order_key: "90".to_string(),
            p2mr_program_hex: hex::encode([0x90; 32]),
            balance_sats: 1_000,
        },
    ];

    let from_small =
        apply_payout_policy(&reward_manifest(COINBASE, &small), &prior_balances, &policy).unwrap();
    let from_scaled = apply_payout_policy(
        &reward_manifest(COINBASE, &scaled),
        &prior_balances,
        &policy,
    )
    .unwrap();
    assert_eq!(from_scaled, from_small);
    // The block is one that selection has work on: seven miners and the pool
    // fee are paid, and the last miner accrues below the floor.
    assert_eq!(from_small.onchain_entitlements.len(), 8);
    assert_eq!(
        from_small
            .accounts
            .iter()
            .filter(|account| account.action == PayoutPolicyAction::Accrued)
            .map(|account| account.recipient_id.as_str())
            .collect::<Vec<_>>(),
        vec!["miner-07", "miner-90"]
    );
}
