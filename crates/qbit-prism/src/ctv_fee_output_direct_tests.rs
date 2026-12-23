//! The builder's fallback for a pool fee output the fanout fee check refuses
//! (#934, decided by the pool operator on 2026-12-23), against the CTV
//! builder as it stood on the base, which is kept here verbatim as the
//! reference: random blocks, and one test for each edge of the rule.

use super::payout_settlement_tests::apply_payout_policy_before_the_settlement;
use super::weighted_allocation_tests::SplitMix64;
use super::*;

/// The seed of the random blocks below. The test names their count.
const SEED: u64 = 0x0934_2026_1223_0001;

/// The refusal of the fanout fee check, as the builder prints it.
const REFUSAL: &str =
    "cannot select a settlement mode: fanout fee would push a recipient below the payout floor";

/// What the decision's reason ends with when the fallback made the pool fee
/// output direct.
const FALLBACK_REASON: &str = "1 direct settlement slot(s) taken by the pool fee output, which \
                               the fanout fee check refuses in a fanout";

const FLOOR: u64 = 14_720;

/// The program the pool fee is paid to.
const FEE_PROGRAM: u8 = 250;

/// The CTV builder as it stood on the base (origin/3.x.x at 72f1716a),
/// verbatim but for its name and for the payout policy it calls, which is
/// the policy of the base too (`apply_payout_policy_before_the_settlement`).
/// Every other helper it calls is the one the builder still calls.
#[allow(clippy::too_many_arguments)]
fn build_audit_bundle_body_with_ctv_settlement_options_parallel_at_the_base(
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
            let mut payout_manifest = apply_payout_policy_before_the_settlement(
                &reward_manifest,
                &prior_balances,
                &payout_policy,
            )?;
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
            let fee_recipients = if let Some(fee_policy) = ctv_fanout_fee_policy.as_ref() {
                apply_ctv_fanout_fee_accounting(
                    &mut payout_manifest,
                    &settlement_decision,
                    fee_policy,
                )?
            } else {
                BTreeMap::new()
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

fn program(byte: u8) -> String {
    hex::encode([byte; 32])
}

/// A block to settle through CTV. A miner is `(order key, window weight,
/// balance carried in)`; its recipient is `m` and the order key.
#[derive(Clone, Debug)]
struct Block {
    coinbase: u64,
    miners: Vec<(String, u128, i128)>,
    fee_bps: Option<u16>,
    fee_order_key: String,
    output_policy: CoinbaseOutputPolicy,
    direct_floor_sats: u64,
    config: SettlementModeConfig,
    fee_policy: Option<FanoutFeeRatePolicy>,
    /// Whether the pool fee's program, and the miners' programs, are given
    /// in uppercase hex. The settlement spells every program in lowercase.
    fee_program_in_uppercase: bool,
    miner_programs_in_uppercase: bool,
}

fn config(
    max_coinbase_settlement_outputs: usize,
    max_direct_coinbase_outputs: usize,
    max_fanout_recipients_per_transaction: usize,
) -> SettlementModeConfig {
    SettlementModeConfig {
        max_coinbase_settlement_outputs,
        max_direct_coinbase_outputs,
        max_fanout_recipients_per_transaction,
        reserved_coinbase_outputs: 0,
    }
}

/// A block at a pool fee of 0 bps whose weights are its miners' gross
/// amounts: canonical order, outputs of 50,000 or more direct, 1,000 sats per
/// 1,000 weight at the launch premium, two direct outputs and ten recipients
/// a fanout at most.
fn block(miners: &[(&str, u128, i128)]) -> Block {
    Block {
        coinbase: miners.iter().map(|(_, weight, _)| *weight as u64).sum(),
        miners: miners
            .iter()
            .map(|(order_key, weight, carried)| (order_key.to_string(), *weight, *carried))
            .collect(),
        fee_bps: Some(0),
        fee_order_key: "zz".to_string(),
        output_policy: CoinbaseOutputPolicy::Canonical,
        direct_floor_sats: 50_000,
        config: config(16, 2, 10),
        fee_policy: Some(FanoutFeeRatePolicy::new(1_000, 12_000)),
        fee_program_in_uppercase: false,
        miner_programs_in_uppercase: false,
    }
}

impl Block {
    /// The coinbase and ledger signing keys, derived once.
    fn keys() -> &'static (ManifestSigningKey, ManifestSigningKey) {
        static KEYS: std::sync::OnceLock<(ManifestSigningKey, ManifestSigningKey)> =
            std::sync::OnceLock::new();
        KEYS.get_or_init(|| {
            (
                ManifestSigningKey::from_seed_hex(&"42".repeat(32)).unwrap(),
                ManifestSigningKey::from_seed_hex(&"43".repeat(32)).unwrap(),
            )
        })
    }

    fn manifest_key() -> &'static ManifestSigningKey {
        &Self::keys().0
    }

    fn ledger_key() -> &'static ManifestSigningKey {
        &Self::keys().1
    }

    /// A miner's program: `a1` repeated for the first, `a2` for the second,
    /// so that its hex has letters and uppercase is another spelling.
    fn miner_program(&self, index: usize) -> String {
        let program = program(0xa1 + index as u8);
        if self.miner_programs_in_uppercase {
            program.to_ascii_uppercase()
        } else {
            program
        }
    }

    fn window_weight(&self) -> u128 {
        self.miners
            .iter()
            .map(|(_, weight, _)| *weight)
            .sum::<u128>()
            .max(1)
    }

    fn shares(&self) -> Vec<AcceptedShare> {
        self.miners
            .iter()
            .enumerate()
            .filter(|(_, (_, weight, _))| *weight > 0)
            .map(|(index, (order_key, weight, _))| AcceptedShare {
                share_seq: index as u64 + 1,
                share_id: format!("share-{index}"),
                miner_id: format!("m{order_key}"),
                order_key: order_key.clone(),
                p2mr_program_hex: self.miner_program(index),
                share_difficulty: *weight,
                network_difficulty: self.window_weight(),
                template_height: 100,
                job_id: "job-1".to_string(),
                job_issued_at_ms: 1_000,
                accepted_at_ms: 1_000,
                ntime: 1_800_000_000,
                credit_policy: None,
            })
            .collect()
    }

    fn found_block(&self) -> FoundBlock {
        FoundBlock {
            block_height: 101,
            coinbase_value_sats: self.coinbase,
            network_difficulty: self.window_weight(),
            anchor_job_issued_at_ms: 1_001,
        }
    }

    fn prior_balances(&self) -> Vec<CarryForwardBalance> {
        self.miners
            .iter()
            .enumerate()
            .filter(|(_, (_, _, carried))| *carried != 0)
            .map(|(index, (order_key, _, carried))| CarryForwardBalance {
                recipient_id: format!("m{order_key}"),
                order_key: order_key.clone(),
                p2mr_program_hex: self.miner_program(index),
                balance_sats: *carried,
            })
            .collect()
    }

    fn policy(&self) -> PayoutPolicy {
        let mut policy = PayoutPolicy::day_one_default();
        policy.coinbase_output_policy = self.output_policy;
        policy.pool_fee_policy = self.fee_bps.map(|fee_bps| PoolFeePolicy {
            fee_bps,
            recipient_id: "pool-fee".to_string(),
            order_key: self.fee_order_key.clone(),
            p2mr_program_hex: if self.fee_program_in_uppercase {
                program(FEE_PROGRAM).to_ascii_uppercase()
            } else {
                program(FEE_PROGRAM)
            },
        });
        policy
    }

    fn build(&self) -> Result<AuditBundleBody, PrismError> {
        build_audit_bundle_body_with_ctv_settlement_options_parallel(
            &self.shares(),
            self.found_block(),
            None,
            self.prior_balances(),
            self.policy(),
            self.direct_floor_sats,
            self.config,
            self.fee_policy,
            None,
            Vec::new(),
            Self::manifest_key(),
            Self::ledger_key(),
            Parallelism::serial(),
        )
    }

    fn build_at_the_base(&self) -> Result<AuditBundleBody, PrismError> {
        build_audit_bundle_body_with_ctv_settlement_options_parallel_at_the_base(
            &self.shares(),
            self.found_block(),
            None,
            self.prior_balances(),
            self.policy(),
            self.direct_floor_sats,
            self.config,
            self.fee_policy,
            None,
            Vec::new(),
            Self::manifest_key(),
            Self::ledger_key(),
            Parallelism::serial(),
        )
    }

    /// The block built, held to the verifier and to the base: the verifier
    /// accepts it, and the base builds the same bytes or refuses.
    fn built(&self) -> AuditBundleBody {
        let body = self
            .build()
            .unwrap_or_else(|error| panic!("{error}: {self:?}"));
        verify_audit_parts(&body, &self.shares(), &Self::ledger_key().public_key_hex())
            .unwrap_or_else(|error| panic!("{error}: {self:?}"));
        if let Ok(base) = self.build_at_the_base() {
            assert_eq!(body, base, "{self:?}");
        }
        body
    }

    /// The refusal of a block that does not build, which is the base's too.
    fn refused(&self) -> String {
        let refusal = match self.build() {
            Ok(_) => panic!("built, where a refusal was expected: {self:?}"),
            Err(refusal) => refusal.to_string(),
        };
        assert_eq!(
            self.build_at_the_base().unwrap_err().to_string(),
            refusal,
            "{self:?}"
        );
        refusal
    }
}

/// `(recipient, sats)` of the direct outputs, in canonical order.
fn direct(body: &AuditBundleBody) -> Vec<(&str, u64)> {
    body.settlement_mode_decision
        .as_ref()
        .unwrap()
        .direct_recipients
        .iter()
        .map(|recipient| (recipient.recipient_id.as_str(), recipient.amount_sats))
        .collect()
}

/// `(recipient, gross, fee, paid)` of every fanout output, chunk by chunk.
fn fanouts(body: &AuditBundleBody) -> Vec<Vec<(&str, u64, u64, u64)>> {
    body.ctv_fanout_manifest_set
        .iter()
        .flat_map(|set| &set.manifests)
        .map(|manifest| {
            manifest
                .precommitment
                .outputs
                .iter()
                .map(|output| {
                    (
                        output.recipient_id.as_str(),
                        output.gross_amount_sats,
                        output.fee_sats,
                        output.amount_sats,
                    )
                })
                .collect()
        })
        .collect()
}

/// `(recipient, sats)` of the coinbase outputs, by vout.
fn coinbase_outputs(body: &AuditBundleBody) -> Vec<(&str, u64)> {
    body.signed_coinbase_manifest
        .manifest
        .outputs
        .iter()
        .map(|output| (output.recipient_id.as_str(), output.amount_sats))
        .collect()
}

fn used_the_fallback(body: &AuditBundleBody) -> bool {
    body.settlement_mode_decision
        .as_ref()
        .unwrap()
        .reason
        .ends_with(FALLBACK_REASON)
}

/// The rule's first half: the pool fee output is made direct when the fanout
/// fee check refuses it, and only then. A fee output that keeps the payout
/// floor in its fanout stays there, and the bundle is the base's.
#[test]
fn the_fee_output_is_direct_only_when_the_fanout_fee_check_refuses_it() {
    // A earns 99,000 and is direct. 1,000 of dust is swept: the fee output,
    // alone in a fanout whose fee is 161.
    let swept = block(&[("01", 99_000, 0), ("02", 1_000, 0)]);
    assert_eq!(swept.build_at_the_base().unwrap_err().to_string(), REFUSAL);
    let body = swept.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("m01", 99_000), ("pool-fee", 1_000)]);
    assert!(fanouts(&body).is_empty());
    assert_eq!(
        body.settlement_mode_decision.as_ref().unwrap().mode,
        SettlementMode::DirectCoinbase
    );
    // Canonical order, and no pinned first output: the fee output is last
    // because its order key is.
    assert_eq!(
        coinbase_outputs(&body),
        vec![("m01", 99_000), ("pool-fee", 1_000)]
    );

    // At 2,000 bps the fee output is 26,000 and keeps the floor in its
    // fanout. Nothing changes: it stays there, and the base builds the same.
    let mut kept = block(&[("01", 99_000, 0), ("02", 1_000, 0)]);
    (kept.coinbase, kept.fee_bps) = (125_000, Some(2_000));
    let base = kept.build_at_the_base().unwrap();
    let body = kept.built();
    assert_eq!(body, base);
    assert!(!used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("m01", 99_000)]);
    assert_eq!(
        fanouts(&body),
        vec![vec![("pool-fee", 26_000, 161, 25_839)]]
    );

    // The boundary. A fee output of 14,881 is left exactly the floor by its
    // fanout's fee of 161 and stays in the fanout; one of 14,880 is at the
    // floor before the fee and a sat below it after, and is made direct.
    let at_the_floor_after_the_fee =
        block(&[("01", 100_000, 0), ("02", 7_441, 0), ("03", 7_440, 0)]);
    let body = at_the_floor_after_the_fee.built();
    assert!(!used_the_fallback(&body));
    assert_eq!(fanouts(&body), vec![vec![("pool-fee", 14_881, 161, FLOOR)]]);
    let a_sat_below_after_the_fee =
        block(&[("01", 100_000, 0), ("02", 7_440, 0), ("03", 7_440, 0)]);
    assert_eq!(
        a_sat_below_after_the_fee
            .build_at_the_base()
            .unwrap_err()
            .to_string(),
        REFUSAL
    );
    let body = a_sat_below_after_the_fee.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("m01", 100_000), ("pool-fee", 14_880)]);
}

/// A direct-output limit of zero cannot hold a direct fee output, so the
/// fallback has nothing to offer and the block is refused as before.
#[test]
fn a_direct_output_limit_of_zero_leaves_the_block_refused() {
    let mut no_direct_outputs = block(&[("01", 99_000, 0), ("02", 1_000, 0)]);
    no_direct_outputs.config = config(16, 0, 10);
    assert_eq!(no_direct_outputs.refused(), REFUSAL);
}

/// The coinbase output cap. Where it cannot hold a direct fee output beside
/// the fanout the miners need, the block is refused as before. Where it can
/// once a direct miner gives up its output, that miner is paid through the
/// fanout and bears its share of the fee.
#[test]
fn the_coinbase_output_cap_holds_with_the_fee_output_direct() {
    // One output: a direct fee output and a fanout for A are two.
    let mut one_output = block(&[("01", 99_000, 0), ("02", 1_000, 0)]);
    one_output.config = config(1, 2, 10);
    assert_eq!(one_output.refused(), REFUSAL);

    // Two outputs. The base's choice is A direct and one fanout of B and the
    // fee output, which it refuses. With the fee output direct only one
    // output is left, a fanout of A and B.
    let mut two_outputs = block(&[("01", 99_000, 0), ("02", 60_000, 0), ("03", 1_000, 0)]);
    two_outputs.config = config(2, 2, 10);
    assert_eq!(
        two_outputs.build_at_the_base().unwrap_err().to_string(),
        REFUSAL
    );
    let body = two_outputs.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("pool-fee", 1_000)]);
    // The fanout's fee of 213 is split 133 to 80.
    assert_eq!(
        fanouts(&body),
        vec![vec![
            ("m01", 99_000, 133, 98_867),
            ("m02", 60_000, 80, 59_920)
        ]]
    );
    assert_eq!(
        coinbase_outputs(&body),
        vec![("ctv-fanout-0", 159_000), ("pool-fee", 1_000)]
    );
}

/// Every direct slot taken. The fee output takes a slot like any pinned
/// output, so the miner that would have had the last one is paid through a
/// fanout and bears its share of that fanout's fee, as under
/// `pool-fee-first` order.
#[test]
fn a_direct_fee_output_takes_a_direct_slot_from_the_smallest_direct_miner() {
    let mut one_direct_slot = block(&[("01", 150_000, 0), ("02", 49_000, 0), ("03", 1_000, 0)]);
    one_direct_slot.config = config(16, 1, 10);
    one_direct_slot.direct_floor_sats = 100_000;
    assert_eq!(
        one_direct_slot.build_at_the_base().unwrap_err().to_string(),
        REFUSAL
    );
    let body = one_direct_slot.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("pool-fee", 1_000)]);
    assert_eq!(
        fanouts(&body),
        vec![vec![
            ("m01", 150_000, 161, 149_839),
            ("m02", 49_000, 52, 48_948)
        ]]
    );

    // The partition is the one `pool-fee-first` order builds; only the
    // coinbase order differs, where that order puts the fee output first.
    let mut pool_fee_first = one_direct_slot.clone();
    pool_fee_first.output_policy = CoinbaseOutputPolicy::PoolFeeFirst;
    let pinned_by_the_policy = pool_fee_first.built();
    assert_eq!(direct(&pinned_by_the_policy), direct(&body));
    assert_eq!(fanouts(&pinned_by_the_policy), fanouts(&body));
    assert_eq!(
        coinbase_outputs(&pinned_by_the_policy),
        vec![("pool-fee", 1_000), ("ctv-fanout-0", 199_000)]
    );
    assert_eq!(
        coinbase_outputs(&body),
        vec![("ctv-fanout-0", 199_000), ("pool-fee", 1_000)]
    );
}

/// A fee output of zero is no recipient and is never made direct, and a
/// refusal that is a miner's alone (#784) is not touched: with no fee
/// output, with a fee output that keeps the floor, and under
/// `pool-fee-first` order, the block is refused as on the base.
#[test]
fn a_refusal_that_is_a_miners_alone_stands_and_no_fee_output_is_invented() {
    // C's 14,730 is alone in a fanout whose fee of 161 leaves it 14,569.
    let miners = [("01", 85_270_u128, 0_i128), ("02", 14_730, 0)];

    // 0 bps and nothing swept: the fee output is zero.
    let zero_fee_output = block(&miners);
    let policy_manifest = apply_payout_policy(
        &build_prism_reward_manifest(&zero_fee_output.shares(), &zero_fee_output.found_block())
            .unwrap(),
        &[],
        &zero_fee_output.policy(),
    )
    .unwrap();
    assert_eq!(policy_manifest.pool_fee.as_ref().unwrap().amount_sats, 0);
    assert_eq!(zero_fee_output.refused(), REFUSAL);

    // No pool fee policy at all.
    let mut no_fee_policy = block(&miners);
    no_fee_policy.fee_bps = None;
    assert_eq!(no_fee_policy.refused(), REFUSAL);

    // A fee output of 25,000 shares C's fanout and keeps the floor in it: C
    // is left 14,651 by its 79 of the fee of 213, and the check refuses C
    // alone.
    let mut fee_output_keeps_the_floor = block(&miners);
    (
        fee_output_keeps_the_floor.coinbase,
        fee_output_keeps_the_floor.fee_bps,
    ) = (125_000, Some(2_000));
    assert_eq!(fee_output_keeps_the_floor.refused(), REFUSAL);

    // The same under `pool-fee-first`, where the output policy has pinned
    // the fee output already.
    let mut pool_fee_first = block(&miners);
    pool_fee_first.output_policy = CoinbaseOutputPolicy::PoolFeeFirst;
    (pool_fee_first.coinbase, pool_fee_first.fee_bps) = (125_000, Some(2_000));
    assert_eq!(pool_fee_first.refused(), REFUSAL);

    // A refusal that is a miner's alone stands even where a direct fee
    // output would have let the miner through. M, C and a fee output of
    // 14,800 share a fanout whose fee is 264: C keeps 14,719 and is refused,
    // the fee output keeps the floor. In a fanout of M and C alone, whose
    // fee is 213, C would keep exactly the floor.
    let would_be_let_through = {
        let mut block = block(&[
            ("01", 60_000, 0),
            ("02", 14_762, 0),
            ("03", 7_400, 0),
            ("04", 7_400, 0),
        ]);
        block.direct_floor_sats = 100_000;
        block
    };
    let recipient =
        |recipient_id: &str, order_key: &str, byte: u8, amount_sats| SettlementRecipient {
            recipient_id: recipient_id.to_string(),
            order_key: order_key.to_string(),
            p2mr_program_hex: program(byte),
            amount_sats,
        };
    let (m, c, fee_output) = (
        recipient("m01", "01", 1, 60_000),
        recipient("m02", "02", 2, 14_762),
        recipient("pool-fee", "zz", FEE_PROGRAM, 14_800),
    );
    assert_eq!(
        allocate_proportional_fee_for_test(&[m.clone(), c.clone(), fee_output], 264),
        vec![
            ("m01".to_string(), 59_823),
            ("m02".to_string(), 14_719),
            ("pool-fee".to_string(), 14_756)
        ]
    );
    assert_eq!(
        allocate_proportional_fee_for_test(&[m, c], 213),
        vec![("m01".to_string(), 59_829), ("m02".to_string(), FLOOR)]
    );
    assert_eq!(would_be_let_through.refused(), REFUSAL);

    // With nothing refused, a zero fee output is in no partition.
    let builds = block(&[("01", 80_000, 0), ("02", 20_000, 0)]);
    let body = builds.built();
    assert!(!used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("m01", 80_000)]);
    assert_eq!(fanouts(&body), vec![vec![("m02", 20_000, 161, 19_839)]]);
}

/// The fee output leaving its chunk leaves the miners in it a larger share
/// of the fanout fee. Where that takes a miner below the floor the fallback
/// is not used, and the block is refused as before: no miner is paid below
/// the floor by this change.
#[test]
fn a_miner_the_fee_outputs_leaving_would_take_below_the_floor_keeps_the_block_refused() {
    // M is paid 14,870 and 10,000 of dust is swept. Sharing a fanout's fee
    // of 213 with the fee output, M keeps 14,743; alone in a fanout whose fee
    // is 161, it would keep 14,709.
    let pushed_below = block(&[("01", 14_870, 0), ("02", 10_000, 0)]);
    let recipient =
        |recipient_id: &str, order_key: &str, byte: u8, amount_sats| SettlementRecipient {
            recipient_id: recipient_id.to_string(),
            order_key: order_key.to_string(),
            p2mr_program_hex: program(byte),
            amount_sats,
        };
    let net = |recipients: &[SettlementRecipient], fee_sats| {
        allocate_proportional_fee_for_test(recipients, fee_sats)
    };
    let (miner, fee_output) = (
        recipient("m01", "01", 1, 14_870),
        recipient("pool-fee", "zz", FEE_PROGRAM, 10_000),
    );
    assert_eq!(
        net(&[miner.clone(), fee_output], 213),
        vec![("m01".to_string(), 14_743), ("pool-fee".to_string(), 9_914)]
    );
    assert_eq!(net(&[miner], 161), vec![("m01".to_string(), 14_709)]);
    assert_eq!(pushed_below.refused(), REFUSAL);

    // 130 more for M, and both fanouts leave it the floor: the block builds.
    let kept_above = block(&[("01", 15_000, 0), ("02", 10_000, 0)]);
    assert_eq!(
        kept_above.build_at_the_base().unwrap_err().to_string(),
        REFUSAL
    );
    let body = kept_above.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("pool-fee", 10_000)]);
    assert_eq!(fanouts(&body), vec![vec![("m01", 15_000, 161, 14_839)]]);
}

/// What each recipient keeps of a fanout whose fee is split over all of
/// them: the first round of the fanout fee check.
fn allocate_proportional_fee_for_test(
    recipients: &[SettlementRecipient],
    fee_sats: u64,
) -> Vec<(String, u64)> {
    // A floor of one sat refuses nobody, so every recipient is charged.
    apply_proportional_fanout_fee(recipients, fee_sats, 1)
        .unwrap()
        .payable_recipients
        .into_iter()
        .map(|recipient| (recipient.recipient_id, recipient.net_amount_sats))
        .collect()
}

/// Several chunks. Chunks are cut from the fanout recipients in canonical
/// order, so with the fee output gone the chunks after its place are cut
/// anew: recipients change chunks, and a chunk can disappear. The check runs
/// on the new chunks, and a miner one of them leaves below the floor keeps
/// the block refused.
#[test]
fn the_chunks_after_the_fee_outputs_place_are_cut_anew_and_checked_again() {
    // Two recipients a fanout. The fee output's order key puts it fourth of
    // six, in the second chunk with miner 03: 1,000 of dust swept.
    let six = |last: u128| {
        let mut six = block(&[
            ("01", 20_000, 0),
            ("02", 20_000, 0),
            ("03", 20_000, 0),
            ("06", 20_000, 0),
            ("07", last, 0),
            ("09", 1_000, 0),
        ]);
        six.fee_order_key = "05".to_string();
        six.config = config(16, 2, 2);
        six
    };
    let moved = six(20_000);
    assert_eq!(moved.build_at_the_base().unwrap_err().to_string(), REFUSAL);
    let body = moved.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("pool-fee", 1_000)]);
    // 03 now shares a chunk with 06, and 07 is alone in a third chunk whose
    // fee of 161 it bears whole.
    assert_eq!(
        fanouts(&body),
        vec![
            vec![("m01", 20_000, 107, 19_893), ("m02", 20_000, 106, 19_894)],
            vec![("m03", 20_000, 107, 19_893), ("m06", 20_000, 106, 19_894)],
            vec![("m07", 20_000, 161, 19_839)],
        ]
    );
    // Canonical order puts the fee output first here, by its order key.
    assert_eq!(
        coinbase_outputs(&body),
        vec![
            ("pool-fee", 1_000),
            ("ctv-fanout-0", 40_000),
            ("ctv-fanout-1", 40_000),
            ("ctv-fanout-2", 20_000),
        ]
    );

    // 07 at 14,850 would keep 14,759 beside 06, as the base cut the chunks,
    // and 14,689 alone, as they are cut with the fee output gone.
    assert_eq!(six(14_850).refused(), REFUSAL);
}

/// A fee output smaller than the fee it would bear: alone in a fanout whose
/// fee is more than the output, or one sat beside a miner. Both are made
/// direct, however small.
#[test]
fn a_fee_output_smaller_than_its_fanouts_fee_is_made_direct() {
    let less_than_the_fee = block(&[("01", 99_900, 0), ("02", 100, 0)]);
    assert_eq!(
        less_than_the_fee
            .build_at_the_base()
            .unwrap_err()
            .to_string(),
        REFUSAL
    );
    let body = less_than_the_fee.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("m01", 99_900), ("pool-fee", 100)]);
    assert!(fanouts(&body).is_empty());

    let mut one_sat = block(&[("01", 20_000, 0), ("02", 1, 0)]);
    one_sat.config = config(16, 1, 10);
    assert_eq!(
        one_sat.build_at_the_base().unwrap_err().to_string(),
        REFUSAL
    );
    let body = one_sat.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("pool-fee", 1)]);
    assert_eq!(fanouts(&body), vec![vec![("m01", 20_000, 161, 19_839)]]);
}

/// The pool fee's program given in uppercase hex, as a configuration may give
/// it. The settlement spells every program in lowercase, the payout policy
/// manifest keeps it as it was given, and the verifier compares the two as
/// they are spelled, so no verifier accepts a CTV bundle with such a fee
/// output (the mismatch is recorded on #934 and is not changed here). The
/// fallback must not build what no verifier accepts: a block the base
/// refuses stays refused.
#[test]
fn a_fee_program_in_uppercase_hex_leaves_the_block_refused_as_on_the_base() {
    let fee_program_in_uppercase = |miners: &[(&str, u128, i128)], coinbase: u64, fee_bps: u16| {
        let mut block = block(miners);
        (block.coinbase, block.fee_bps) = (coinbase, Some(fee_bps));
        block.fee_program_in_uppercase = true;
        block
    };
    // 1,000 of dust swept at 0 bps, and a fee of 1,010 at 100 bps with
    // nothing swept: with the program in lowercase the fallback builds both.
    for (miners, coinbase, fee_bps) in [
        ([("01", 99_000_u128, 0_i128), ("02", 1_000, 0)], 100_000, 0),
        ([("01", 80_000, 0), ("02", 20_000, 0)], 101_010, 100),
    ] {
        let uppercase = fee_program_in_uppercase(&miners, coinbase, fee_bps);
        assert_eq!(uppercase.refused(), REFUSAL);
        let mut lowercase = uppercase.clone();
        lowercase.fee_program_in_uppercase = false;
        assert!(used_the_fallback(&lowercase.built()));
    }

    // With no fee output, a fee program in uppercase is in no bundle, and
    // the block builds and verifies as on the base.
    let no_fee_output =
        fee_program_in_uppercase(&[("01", 80_000, 0), ("02", 20_000, 0)], 100_000, 0);
    assert!(!used_the_fallback(&no_fee_output.built()));

    // What the base builds it still builds, to the same bytes, although no
    // verifier accepts it: 20,000 swept, which keeps the floor in its fanout.
    let kept = fee_program_in_uppercase(
        &[("01", 80_000, 0), ("02", 10_000, 0), ("03", 10_000, 0)],
        100_000,
        0,
    );
    let body = kept.build().unwrap();
    assert_eq!(body, kept.build_at_the_base().unwrap());
    assert_eq!(
        verify_audit_parts(&body, &kept.shares(), &Block::ledger_key().public_key_hex())
            .unwrap_err()
            .to_string(),
        "audit bundle mismatch in ctv_settlement_coverage"
    );
}

/// The same for a miner's program in uppercase hex beside a pool fee program
/// in lowercase: the fee output is spelled alike in the manifest and in the
/// partition, the miner is not, and no verifier accepts the bundle. The
/// block the base refuses stays refused.
#[test]
fn a_miners_program_in_uppercase_hex_leaves_the_block_refused_as_on_the_base() {
    let mut miners_in_uppercase = block(&[("01", 99_000, 0), ("02", 1_000, 0)]);
    miners_in_uppercase.miner_programs_in_uppercase = true;
    assert_eq!(miners_in_uppercase.refused(), REFUSAL);

    let mut lowercase = miners_in_uppercase.clone();
    lowercase.miner_programs_in_uppercase = false;
    assert!(used_the_fallback(&lowercase.built()));
}

/// Pins what issue #934 records, as the settlement of #974 reaches it; it is
/// not changed here, and whoever settles the spelling of programs changes
/// this test. With the pool fee's program given in uppercase hex, a
/// shortfall the payout policy settles has a positive fee output, and under
/// CTV settlement no verifier accepts a bundle with such an output. Where
/// that output stays in a fanout, or is direct by its amount, the block is
/// built all the same: the base refused it in the payout policy, and this
/// build's own verifier refuses the bundle. Where the output is small enough
/// for the fanout fee check to refuse it, the fallback does not apply and
/// the block is refused. A pool whose programs are in lowercase hex is not
/// affected.
#[test]
fn issue_934_a_settled_shortfall_under_ctv_with_an_uppercase_fee_program_builds_a_bundle_no_verifier_accepts(
) {
    const SHORTFALL: &str = "on-chain payouts would exceed selected candidate balances: coinbase \
                             value 100000 > selected candidate balance 90000";
    let ledger_public_key_hex = Block::ledger_key().public_key_hex();
    // The case of #974: A earns 90,000; B earns 10,000 and carries 5,000.
    let settled = |coinbase: u64, fee_bps: u16, direct_floor_sats: u64| {
        let mut block = block(&[("01", 9, 0), ("02", 1, 5_000)]);
        (block.coinbase, block.fee_bps) = (coinbase, Some(fee_bps));
        block.direct_floor_sats = direct_floor_sats;
        block.fee_program_in_uppercase = true;
        block
    };

    // At 2,000 bps the fee output is 35,000: in a fanout when outputs of
    // 50,000 or more are direct, and direct by its amount when outputs of
    // 20,000 or more are.
    for (direct_floor_sats, fee_output_is_direct) in [(50_000, false), (20_000, true)] {
        let uppercase = settled(125_000, 2_000, direct_floor_sats);
        assert_eq!(
            uppercase.build_at_the_base().unwrap_err().to_string(),
            SHORTFALL
        );
        let body = uppercase.build().unwrap();
        assert!(!used_the_fallback(&body));
        assert_eq!(
            direct(&body).contains(&("pool-fee", 35_000)),
            fee_output_is_direct
        );
        assert_eq!(
            verify_audit_parts(&body, &uppercase.shares(), &ledger_public_key_hex)
                .unwrap_err()
                .to_string(),
            "audit bundle mismatch in ctv_settlement_coverage"
        );

        // The same block with the program in lowercase builds and verifies.
        let mut lowercase = uppercase.clone();
        lowercase.fee_program_in_uppercase = false;
        assert!(!used_the_fallback(&lowercase.built()));
    }

    // At 0 bps the fee output is 10,000, which the fanout fee check
    // refuses. The fallback does not build what no verifier accepts, so the
    // block is refused, now by that check.
    let small = settled(100_000, 0, 50_000);
    assert_eq!(
        small.build_at_the_base().unwrap_err().to_string(),
        SHORTFALL
    );
    assert_eq!(small.build().unwrap_err().to_string(), REFUSAL);
}

/// The fallback's condition is the check's own verdict, not its first
/// round. Here the fee output keeps the floor when the fanout's fee is split
/// over both recipients of its chunk, and miner 04 does not; 04 is refused,
/// the fee of 213 is then the fee output's alone, and the fee output is
/// refused too. So the fee output is one of the recipients the check
/// refuses, and the fallback applies. With the fee output direct, 04 shares
/// a chunk with miner 05, keeps the floor, and the block builds.
#[test]
fn a_fee_output_the_check_refuses_only_after_a_miner_of_its_chunk_is_made_direct() {
    // Two recipients a fanout and one direct slot; no amount reaches the
    // direct floor. The fee output, 14,880 of dust swept, has the order key
    // 03, between the miners.
    let mut later_round = block(&[
        ("01", 20_000, 0),
        ("02", 20_000, 0),
        ("04", 14_760, 0),
        ("05", 1_000_000, 0),
        ("06", 7_440, 0),
        ("07", 7_440, 0),
    ]);
    later_round.fee_order_key = "03".to_string();
    later_round.config = config(16, 1, 2);
    later_round.direct_floor_sats = 10_485_760;

    // The fee output's chunk on the base: the first round leaves the fee
    // output 14,773 and miner 04 14,654; the check refuses both.
    let recipient =
        |recipient_id: &str, order_key: &str, byte: u8, amount_sats| SettlementRecipient {
            recipient_id: recipient_id.to_string(),
            order_key: order_key.to_string(),
            p2mr_program_hex: program(byte),
            amount_sats,
        };
    let chunk = [
        recipient("pool-fee", "03", FEE_PROGRAM, 14_880),
        recipient("m04", "04", 3, 14_760),
    ];
    assert_eq!(
        allocate_proportional_fee_for_test(&chunk, 213),
        vec![
            ("pool-fee".to_string(), 14_773),
            ("m04".to_string(), 14_654)
        ]
    );
    let refused = apply_proportional_fanout_fee(&chunk, 213, FLOOR).unwrap();
    assert!(refused.payable_recipients.is_empty());
    assert_eq!(
        refused
            .carry_forward_recipients
            .iter()
            .map(|recipient| recipient.recipient_id.as_str())
            .collect::<Vec<_>>(),
        vec!["pool-fee", "m04"]
    );

    assert_eq!(
        later_round.build_at_the_base().unwrap_err().to_string(),
        REFUSAL
    );
    let body = later_round.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("pool-fee", 14_880)]);
    assert_eq!(
        fanouts(&body),
        vec![
            vec![("m01", 20_000, 107, 19_893), ("m02", 20_000, 106, 19_894)],
            vec![("m04", 14_760, 3, 14_757), ("m05", 1_000_000, 210, 999_790)],
        ]
    );
}

/// What the fallback can cost a miner, at its bound. The fee output takes
/// one direct slot, so at most one miner gives up its own, and the check run
/// again leaves that miner the floor or refuses the block. At 1,000,000 sats
/// per 1,000 weight a fanout of one recipient costs 134,000: a miner owed
/// 148,720 pays all of it and keeps exactly the floor, and one owed a sat
/// less keeps the block refused.
#[test]
fn a_miner_that_gives_up_its_direct_slot_keeps_the_floor_or_the_block_is_refused() {
    let displaced = |owed: u128| {
        let mut block = block(&[("01", 500_000, 0), ("02", owed, 0), ("03", 1_000, 0)]);
        block.direct_floor_sats = 100_000;
        block.fee_policy = Some(FanoutFeeRatePolicy::new(1_000_000, 10_000));
        block
    };
    let at_the_bound = displaced(148_720);
    assert_eq!(
        at_the_bound.build_at_the_base().unwrap_err().to_string(),
        REFUSAL
    );
    let body = at_the_bound.built();
    assert!(used_the_fallback(&body));
    assert_eq!(direct(&body), vec![("m01", 500_000), ("pool-fee", 1_000)]);
    assert_eq!(fanouts(&body), vec![vec![("m02", 148_720, 134_000, FLOOR)]]);

    assert_eq!(displaced(148_719).refused(), REFUSAL);
}

/// The case of #974, which the settlement of the payout policy builds and
/// the base refused in the policy: at 100 bps and at 0 bps its fee output is
/// below the floor, and the fallback makes it direct.
#[test]
fn the_settled_shortfall_of_974_builds_with_its_fee_output_direct() {
    for (coinbase, fee_bps, fee_output) in [(101_010, 100, 11_010), (100_000, 0, 10_000)] {
        let mut settled = block(&[("01", 9, 0), ("02", 1, 5_000)]);
        (settled.coinbase, settled.fee_bps) = (coinbase, Some(fee_bps));
        assert_eq!(
            settled.build_at_the_base().unwrap_err().to_string(),
            "on-chain payouts would exceed selected candidate balances: coinbase value 100000 > \
             selected candidate balance 90000"
        );
        let body = settled.built();
        assert!(used_the_fallback(&body));
        assert_eq!(
            direct(&body),
            vec![("m01", 90_000), ("pool-fee", fee_output)]
        );
        assert_eq!(
            coinbase_outputs(&body),
            vec![("m01", 90_000), ("pool-fee", fee_output)]
        );
    }
}

/// A block of one to seven miners (large, around the floor, dust, middling,
/// some carrying a balance in), with or without a pool fee, under either
/// output order, with the fee output's order key before, among or after the
/// miners', and with output limits from one output and no direct output up
/// to the defaults.
fn random_block(rng: &mut SplitMix64) -> Block {
    fn pick<T: Copy>(rng: &mut SplitMix64, of: &[T]) -> T {
        of[rng.below(of.len() as u64) as usize]
    }
    let miners = (0..1 + rng.below(7))
        .map(|index| {
            let weight = match rng.below(10) {
                0..=2 => 20_000 + rng.below(380_000),
                3..=5 => 14_600 + rng.below(500),
                6..=7 => 1 + rng.below(3_000),
                _ => 15_000 + rng.below(45_000),
            };
            let carried = match rng.below(8) {
                0 => rng.below(15_000),
                1 => 14_000 + rng.below(1_500),
                _ => 0,
            };
            (
                format!("{:02}", 10 + index * 10),
                u128::from(weight),
                i128::from(carried),
            )
        })
        .collect::<Vec<_>>();
    let fee_bps = match rng.below(10) {
        0 => None,
        1..=5 => Some(0),
        6..=7 => Some(100),
        _ => Some(2_000),
    };
    let output_policy = if fee_bps.is_some() && rng.below(7) == 0 {
        CoinbaseOutputPolicy::PoolFeeFirst
    } else {
        CoinbaseOutputPolicy::Canonical
    };
    let miner_value = miners
        .iter()
        .map(|(_, weight, _)| *weight as u64)
        .sum::<u64>();
    Block {
        coinbase: miner_value * 10_000 / (10_000 - u64::from(fee_bps.unwrap_or(0))),
        miners,
        fee_bps,
        fee_order_key: pick(rng, &["zz", "00", "15", "35"]).to_string(),
        output_policy,
        direct_floor_sats: pick(rng, &[20_000, 50_000, 100_000, 10_485_760]),
        config: SettlementModeConfig {
            max_coinbase_settlement_outputs: pick(rng, &[1, 2, 3, 4, 16]),
            max_direct_coinbase_outputs: pick(rng, &[0, 1, 2, 3, 12]),
            max_fanout_recipients_per_transaction: pick(rng, &[1, 2, 3, 10]),
            reserved_coinbase_outputs: usize::from(rng.below(8) == 0),
        },
        fee_policy: match rng.below(10) {
            0 => None,
            1..=6 => Some(FanoutFeeRatePolicy::new(1_000, 12_000)),
            7..=8 => Some(FanoutFeeRatePolicy::new(5_000, 12_000)),
            _ => Some(FanoutFeeRatePolicy::new(100_000, 10_000)),
        },
        fee_program_in_uppercase: false,
        miner_programs_in_uppercase: false,
    }
}

/// The settlement the base would choose for a block's payout policy
/// manifest, and whether the fanout fee check refuses the pool fee output in
/// it: `(recipients, the base's partition, the fee output if refused)`.
fn refused_fee_output(
    block: &Block,
    policy_manifest: &PayoutPolicyManifest,
) -> (
    Vec<SettlementRecipient>,
    SettlementModeDecision,
    Option<SettlementRecipient>,
) {
    let recipients =
        settlement_recipients_from_entitlements(&policy_manifest.onchain_entitlements).unwrap();
    let chosen = select_settlement_mode_with_pinned_direct(
        &recipients,
        block.direct_floor_sats,
        &block.config,
        pinned_settlement_recipient_for_policy(policy_manifest).as_ref(),
    )
    .unwrap();
    let fee_output = recipients
        .iter()
        .find(|recipient| recipient.recipient_id == "pool-fee")
        .cloned();
    let refused = fee_output.filter(|fee_output| {
        chosen.fanout_chunks.iter().any(|chunk| {
            chunk.recipients.contains(fee_output)
                && apply_proportional_fanout_fee(
                    &chunk.recipients,
                    estimate_ctv_fanout_fee_sats(
                        chunk.recipients.len(),
                        block.fee_policy.as_ref().unwrap(),
                    )
                    .unwrap(),
                    FLOOR,
                )
                .unwrap()
                .carry_forward_recipients
                .iter()
                .any(|refused| refused.recipient_id == "pool-fee")
        })
    });
    (recipients, chosen, refused)
}

/// What holds of a bundle the fallback built: it was needed, it is the
/// `pool-fee-first` partition in canonical coinbase order, and it pays
/// nobody below the floor. Returns whether a direct miner gave up its slot
/// and whether the chunks were cut anew.
fn assert_fallback(block: &Block, body: &AuditBundleBody) -> (bool, bool) {
    assert_eq!(block.output_policy, CoinbaseOutputPolicy::Canonical);
    let fee_policy = block.fee_policy.as_ref().expect("no fee, no refusal");
    let decision = body.settlement_mode_decision.as_ref().unwrap();

    // Without the fallback the check refuses this block, and the fee output
    // is one of the recipients it refuses.
    let mut unsettled = apply_payout_policy(
        &body.reward_manifest,
        &body.prior_balances,
        &body.payout_policy,
    )
    .unwrap();
    let (recipients, chosen, refused) = refused_fee_output(block, &unsettled);
    let fee_output = refused.expect("the fee output was not refused");
    assert!(fee_output.amount_sats > 0);
    assert_eq!(
        apply_ctv_fanout_fee_accounting(&mut unsettled, &chosen, fee_policy)
            .unwrap_err()
            .to_string(),
        REFUSAL
    );

    // The partition is the one a pin by the output policy gives; only the
    // reason says the fallback took the slot.
    let mut pinned = select_settlement_mode_with_pinned_direct(
        &recipients,
        block.direct_floor_sats,
        &block.config,
        Some(&fee_output),
    )
    .unwrap();
    assert!(pinned
        .reason
        .ends_with("1 direct settlement slot(s) pinned by the coinbase output policy"));
    pinned.reason.clone_from(&decision.reason);
    assert_eq!(*decision, pinned);
    assert!(decision.direct_recipients.contains(&fee_output));
    assert!(decision
        .fanout_chunks
        .iter()
        .all(|chunk| !chunk.recipients.contains(&fee_output)));
    assert!(decision.direct_recipient_count <= block.config.max_direct_coinbase_outputs);
    assert!(
        decision.coinbase_settlement_output_count <= block.config.max_coinbase_settlement_outputs
    );

    // Nobody is paid below the floor: every fanout output after its fee,
    // and every direct miner.
    for chunk in fanouts(body) {
        for (recipient, gross, fee, paid) in chunk {
            assert_eq!(gross - fee, paid);
            assert!(paid >= FLOOR, "{recipient} is paid {paid}");
        }
    }
    for (recipient, sats) in direct(body) {
        assert!(
            recipient == "pool-fee" || sats >= FLOOR,
            "{recipient} is paid {sats}"
        );
    }

    // Canonical coinbase order, the fee output where its order key puts it.
    let outputs = &body.signed_coinbase_manifest.manifest.outputs;
    assert!(outputs.windows(2).all(|pair| {
        (
            &pair[0].order_key,
            &pair[0].recipient_id,
            &pair[0].p2mr_program_hex,
        ) < (
            &pair[1].order_key,
            &pair[1].recipient_id,
            &pair[1].p2mr_program_hex,
        )
    }));
    assert!(outputs
        .iter()
        .any(|output| output.recipient_id == "pool-fee"
            && output.amount_sats == fee_output.amount_sats));

    // At most one miner gives up a direct slot to the fee output.
    let gave_up_a_slot = chosen
        .direct_recipients
        .iter()
        .filter(|recipient| !decision.direct_recipients.contains(recipient))
        .count();
    assert!(
        gave_up_a_slot <= 1,
        "{gave_up_a_slot} miners gave up a slot"
    );
    let gave_up_a_slot = gave_up_a_slot == 1;
    let without_the_fee_output = |chunks: &[SettlementFanoutChunk]| {
        chunks
            .iter()
            .map(|chunk| {
                chunk
                    .recipients
                    .iter()
                    .filter(|recipient| **recipient != fee_output)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .filter(|chunk| !chunk.is_empty())
            .collect::<Vec<_>>()
    };
    let cut_anew = without_the_fee_output(&chosen.fanout_chunks)
        != without_the_fee_output(&decision.fanout_chunks);
    (gave_up_a_slot, cut_anew)
}

/// The refusals of a shortfall by the payout policy of the base, which the
/// policy now settles (#974).
fn is_shortfall(refusal: &str) -> bool {
    refusal.starts_with("on-chain payouts would exceed selected candidate balances")
        || refusal == "no on-chain payout recipient remains after applying minimum output floor"
}

#[derive(Debug, Default)]
struct Seen {
    built_as_the_base: usize,
    built_as_the_base_with_the_fee_output_in_a_fanout: usize,
    built_as_the_base_under_pool_fee_first: usize,
    refused_as_the_base: usize,
    refused_by_the_fee_check: usize,
    refused_with_the_fee_output_refused: usize,
    settled_shortfall_refused_by_the_settlement: usize,
    settled_shortfall_built_without_the_fallback: usize,
    fallback: usize,
    fallback_on_a_settled_shortfall: usize,
    fallback_taking_a_direct_slot_from_a_miner: usize,
    fallback_cutting_the_chunks_anew: usize,
    fallback_with_a_fanout_left: usize,
}

/// Every block the base builds is built to the same bytes; every block it
/// refuses is refused the same, built by the settlement of the payout policy
/// alone, or built by the fallback, and then to the rule.
#[test]
fn the_fallback_changes_only_blocks_the_base_refuses_and_builds_each_by_the_rule() {
    const CASES: usize = 1_000;
    let mut rng = SplitMix64(SEED);
    let mut seen = Seen::default();
    for case_index in 0..CASES {
        let block = random_block(&mut rng);
        let now = block.build();
        if let Ok(body) = &now {
            verify_audit_parts(body, &block.shares(), &Block::ledger_key().public_key_hex())
                .unwrap_or_else(|error| panic!("case {case_index}: {error}: {block:?}"));
        }
        match (block.build_at_the_base(), now) {
            (Ok(base), Ok(now)) => {
                assert_eq!(now, base, "case {case_index}: {block:?}");
                assert_eq!(
                    canonical_audit_bundle_bytes_from_parts(&now, &block.shares()).unwrap(),
                    canonical_audit_bundle_bytes_from_parts(&base, &block.shares()).unwrap(),
                    "case {case_index}"
                );
                assert!(!used_the_fallback(&now), "case {case_index}");
                seen.built_as_the_base += 1;
                seen.built_as_the_base_under_pool_fee_first +=
                    usize::from(block.output_policy == CoinbaseOutputPolicy::PoolFeeFirst);
                seen.built_as_the_base_with_the_fee_output_in_a_fanout += usize::from(
                    fanouts(&now)
                        .iter()
                        .flatten()
                        .any(|(recipient, ..)| *recipient == "pool-fee"),
                );
            }
            (Err(base), Err(now)) => {
                // A shortfall the payout policy now settles (#974) can be
                // refused further on, by the settlement. Any other refusal
                // is the base's, a shortfall with no pool fee included.
                if is_shortfall(&base.to_string()) && !is_shortfall(&now.to_string()) {
                    seen.settled_shortfall_refused_by_the_settlement += 1;
                } else {
                    assert_eq!(now.to_string(), base.to_string(), "case {case_index}");
                    assert!(
                        !is_shortfall(&now.to_string()) || block.fee_bps.is_none(),
                        "case {case_index}"
                    );
                    seen.refused_as_the_base += 1;
                }
                if now.to_string() == REFUSAL {
                    seen.refused_by_the_fee_check += 1;
                    let policy_manifest = apply_payout_policy(
                        &build_prism_reward_manifest(&block.shares(), &block.found_block())
                            .unwrap(),
                        &block.prior_balances(),
                        &block.policy(),
                    )
                    .unwrap();
                    if block.output_policy == CoinbaseOutputPolicy::Canonical {
                        let (recipients, _, refused) = refused_fee_output(&block, &policy_manifest);
                        if let Some(fee_output) = refused {
                            // The fallback applied and was not used: the
                            // limits cannot hold a direct fee output, or the
                            // check refuses the partition with it direct.
                            let with_it_direct = select_settlement_mode_with_pinned_direct(
                                &recipients,
                                block.direct_floor_sats,
                                &block.config,
                                Some(&fee_output),
                            )
                            .and_then(|pinned| {
                                apply_ctv_fanout_fee_accounting(
                                    &mut policy_manifest.clone(),
                                    &pinned,
                                    block.fee_policy.as_ref().unwrap(),
                                )
                            });
                            assert!(with_it_direct.is_err(), "case {case_index}: {block:?}");
                            seen.refused_with_the_fee_output_refused += 1;
                        }
                    }
                }
            }
            (Ok(_), Err(now)) => {
                panic!("case {case_index} built on the base and is refused now: {now}: {block:?}")
            }
            (Err(base), Ok(now)) => {
                let base = base.to_string();
                let shortfall = is_shortfall(&base);
                if used_the_fallback(&now) {
                    assert!(base == REFUSAL || shortfall, "case {case_index}: {base}");
                    let (gave_up_a_slot, cut_anew) = assert_fallback(&block, &now);
                    seen.fallback += 1;
                    seen.fallback_on_a_settled_shortfall += usize::from(shortfall);
                    seen.fallback_taking_a_direct_slot_from_a_miner += usize::from(gave_up_a_slot);
                    seen.fallback_cutting_the_chunks_anew += usize::from(cut_anew);
                    seen.fallback_with_a_fanout_left += usize::from(!fanouts(&now).is_empty());
                } else {
                    assert!(shortfall, "case {case_index}: {base}: {block:?}");
                    seen.settled_shortfall_built_without_the_fallback += 1;
                }
            }
        }
    }
    eprintln!("{CASES} cases: {seen:#?}");
    assert_eq!(
        seen.built_as_the_base
            + seen.refused_as_the_base
            + seen.settled_shortfall_refused_by_the_settlement
            + seen.settled_shortfall_built_without_the_fallback
            + seen.fallback,
        CASES
    );
    // The generator reaches every kind of block the comparison is about.
    assert!(seen.built_as_the_base >= CASES / 4);
    assert!(seen.built_as_the_base_with_the_fee_output_in_a_fanout >= CASES / 100);
    assert!(seen.built_as_the_base_under_pool_fee_first >= CASES / 100);
    assert!(seen.refused_by_the_fee_check >= CASES / 50);
    assert!(seen.refused_with_the_fee_output_refused >= CASES / 200);
    assert!(seen.fallback >= CASES / 20);
    assert!(seen.fallback_on_a_settled_shortfall >= CASES / 500);
    assert!(seen.fallback_taking_a_direct_slot_from_a_miner >= CASES / 200);
    assert!(seen.fallback_cutting_the_chunks_anew >= CASES / 200);
    assert!(seen.fallback_with_a_fanout_left >= CASES / 50);
}
