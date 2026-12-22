//! Independent wire contract: never derive expectations from descriptors, the
//! generated inventory, or the renderer under test.
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, PartialEq)]
pub struct Census {
    pub families: BTreeMap<String, String>,
    pub series: BTreeSet<String>,
}

pub fn samples(body: &str) -> Result<BTreeMap<String, f64>, String> {
    let mut samples = BTreeMap::new();
    for line in body.lines().filter(|line| !line.starts_with('#')) {
        let (key, value) = line.rsplit_once(' ').ok_or_else(|| line.to_owned())?;
        let value: f64 = value.parse().map_err(|_| line.to_owned())?;
        if !value.is_finite() || samples.insert(key.into(), value).is_some() {
            return Err(format!("invalid or duplicate sample: {line}"));
        }
    }
    Ok(samples)
}

pub fn census(body: &str) -> Result<Census, String> {
    let mut families = BTreeMap::new();
    let mut helps = BTreeSet::new();
    for line in body.lines().filter(|line| line.starts_with('#')) {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').ok_or_else(|| line.to_owned())?;
            if families.insert(name.into(), kind.into()).is_some() {
                return Err(format!("duplicate TYPE: {line}"));
            }
        } else if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').ok_or_else(|| line.to_owned())?;
            if help.is_empty() || !helps.insert(name.to_owned()) {
                return Err(format!("empty or duplicate HELP: {line}"));
            }
        } else {
            return Err(format!("unexpected metadata: {line}"));
        }
    }
    if helps != families.keys().cloned().collect() {
        return Err("HELP/TYPE families differ".into());
    }
    Ok(Census {
        families,
        series: samples(body)?.into_keys().collect(),
    })
}

const SECONDS: &[&str] = &[
    "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "+Inf",
];
const ACK_SECONDS: &[&str] = &[
    "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "15", "20", "30", "+Inf",
];
/// #602: ORDER_LOCK holds start at one millisecond.
const HOLD_SECONDS: &[&str] = &[
    "0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5",
    "10", "+Inf",
];

impl Census {
    fn family(&mut self, name: &str, kind: &str, labels: &[String], buckets: &[&str]) {
        let name = format!("qbit_prism_{name}");
        assert!(self.families.insert(name.clone(), kind.into()).is_none());
        let key = |name: &str, labels: &str| {
            if labels.is_empty() {
                name.to_owned()
            } else {
                format!("{name}{{{labels}}}")
            }
        };
        for labels in labels {
            if kind == "histogram" {
                for bound in buckets {
                    let separator = if labels.is_empty() { "" } else { "," };
                    self.series.insert(key(
                        &format!("{name}_bucket"),
                        &format!("{labels}{separator}le=\"{bound}\""),
                    ));
                }
                for suffix in ["sum", "count"] {
                    self.series.insert(key(&format!("{name}_{suffix}"), labels));
                }
            } else {
                self.series.insert(key(&name, labels));
            }
        }
    }
}

fn labels(key: &str, values: &str) -> Vec<String> {
    values
        .split(',')
        .map(|value| format!("{key}=\"{value}\""))
        .collect()
}

pub fn expected(populated: bool) -> Census {
    let mut result = Census {
        families: BTreeMap::new(),
        series: BTreeSet::new(),
    };
    let unlabelled = [String::new()];
    let carry_owner_states = labels(
        "state",
        "paying,not_owner,node_unidentified,no_journal_row,config_mismatch,setting_pending,own_journal_behind_peer,own_journal_rolled_back,claim_not_vetted,peer_claims_ownership,peer_journal_behind,peer_not_seeded,peer_unconfirmed,layout_mismatch",
    );
    let peer_checks = labels("result", "answered,failed");
    for name in [
        "ctv_fanout_broadcaster_tip_refresh_yields_total",
        "accepted_shares_total",
        "rejected_shares_total",
        "blocks_total",
        "job_delivery_successes_total",
        "job_delivery_failures_total",
        "job_delivery_cancellations_total",
        "stale_shares_total",
        "duplicate_shares_total",
        "low_difficulty_shares_total",
        "grace_credited_shares_total",
        "late_confirmed_shares_total",
        "block_candidates_orphaned_total",
        "revision_work_build_timeouts_total",
        "divergent_landings_total",
        "divergent_landing_overpay_sats_total",
        "landing_malloc_trim_released_bytes_total",
        "payout_revision_announcements_heard_total",
    ] {
        result.family(name, "counter", &unlabelled, &[]);
    }
    for name in [
        "health_state",
        "runtime_workers",
        "connections",
        "authorized_clients",
        "pending_job_builds",
        "authorized_with_current_work",
        "authorized_missing_current_work",
        "stratum_pending_initial_jobs",
        "stratum_oldest_pending_initial_job_seconds",
        "stratum_rebuild_lane_waiters",
        "stratum_current_tip_coverage_gap_seconds",
        "stratum_semantic_current_work_ratio",
        "block_candidates_pending",
        "block_candidate_oldest_pending_seconds",
        "block_candidate_oldest_unacknowledged_seconds",
        "block_candidate_oldest_landing_failed_seconds",
        "block_submission_enabled",
        "share_ledger_partition_lead_rows",
        "process_resident_memory_bytes",
        "process_open_fds",
        "process_max_fds",
        "runtime_lag_seconds",
        "metrics_snapshot_available",
        "metrics_snapshot_stale",
        "metrics_snapshot_age_seconds",
        "stratum_connection_limit",
        "accepted_block_revision_work_pending_seconds",
        "accepted_block_revision_work_tracking_unknown",
        "accepted_block_unlanded_seconds",
        "carry_forward_debt_sats",
        "node_peers",
        "node_initial_block_download",
        "node_observation_age_seconds",
        "work_refresh_stalled_seconds",
        "landing_malloc_trim_resident_bytes",
        "tip_poll_age_seconds",
        "payout_revision_listener_up",
    ] {
        result.family(name, "gauge", &unlabelled, &[]);
    }
    result.family("rejections_total", "counter", &labels("reason_id", "stale-job,duplicate-share,low-difficulty,malformed-submit,unauthorized-worker,unknown-job,invalid-extranonce,invalid-ntime-or-nonce,backend-rpc-unavailable,backend-database-unavailable,internal-error,pool-closed,ledger-confirmation-failed,ledger-outcome-unknown,unrecognised"), &[]);
    result.family(
        "accepted_block_to_revision_work_seconds",
        "histogram",
        &labels("result", "published,degraded,superseded"),
        &[
            "0.25", "0.5", "1", "2.5", "5", "10", "30", "60", "120", "300", "307", "600", "+Inf",
        ],
    );
    result.family(
        "stratum_connection_refusals_total",
        "counter",
        &labels(
            "reason",
            "global_limit,username_limit,ip_limit,malformed_frame_budget,unknown_job_budget,authorize_budget,payout_validation_busy",
        ),
        &[],
    );
    // #933: failures ridden out by the accept loops, and authorizations
    // whose payout address validation did not complete.
    result.family(
        "stratum_accept_failures_total",
        "counter",
        &labels("kind", "descriptors,kernel_memory,aborted,other"),
        &[],
    );
    result.family(
        "stratum_authorize_failures_total",
        "counter",
        &labels(
            "reason",
            "node_unavailable,node_answer_invalid,session_deadline",
        ),
        &[],
    );
    // #856: every hint the listener's difficulty-hint writer was offered.
    result.family(
        "stratum_difficulty_hints_total",
        "counter",
        &labels(
            "outcome",
            "written,failed,timed_out,aged_out,dropped,superseded,abandoned,writer_panicked",
        ),
        &[],
    );
    result.family(
        "capture_offer_decisions_total",
        "counter",
        &labels("decision", "offered,abandoned_ceiling,abandoned_disabled"),
        &[],
    );
    result.family(
        "block_proof_ack_capped_total",
        "counter",
        &labels("path", "share,block_only"),
        &[],
    );
    result.family(
        "found_blocks_not_recorded_total",
        "counter",
        &labels(
            "stopped",
            "not-transient,shutdown,own-log,parent-changed,attempts,window,rebuild-failed,refused,aborted,submit-check",
        ),
        &[],
    );
    result.family(
        "block_offer_standby_wait_total",
        "counter",
        &labels("outcome", "confirmed,absent,lagging,failed"),
        &[],
    );
    let revision_races: Vec<_> = ["landing", "settlement"]
        .into_iter()
        .flat_map(|phase| {
            ["retried", "spent"].map(|outcome| format!("phase=\"{phase}\",outcome=\"{outcome}\""))
        })
        .collect();
    result.family(
        "post_offer_revision_races_total",
        "counter",
        &revision_races,
        &[],
    );
    result.family(
        "job_preparation_deferrals_total",
        "counter",
        &labels(
            "reason",
            "tip_polling_stale,tip_polling_unavailable,new_tip_pending,work_retired,fee_floor,other",
        ),
        &[],
    );
    result.family(
        "stale_job_rejections_total",
        "counter",
        &labels(
            "cause",
            "resume_expired,fee_floor,parent_grace,payout_revision,window_not_held,published_lease",
        ),
        &[],
    );
    result.family(
        "refresh_window_acquisitions_total",
        "counter",
        &labels(
            "outcome",
            "advanced,no_prior,empty_prior,tail_mismatch,anchor_regressed,cutoff_regressed,delta_too_large,no_evidence,leaf_changed,margin_too_large,partial,witness_changed,count_mismatch,invariant",
        ),
        &[],
    );
    for name in [
        "collector_available",
        "collector_success",
        "collector_age_seconds",
    ] {
        result.family(name, "gauge", &labels("collector", "database,process"), &[]);
    }
    for name in [
        "runtime_poll_lag_seconds",
        "runtime_progress_age_seconds",
        "runtime_task_stalled",
    ] {
        result.family(name, "gauge", &labels("task", "refresh,submit,block_wait,broadcast,rollup,health_publisher,stratum_listener,stratum_session,collector,share_partitions"), &[]);
    }
    result.family(
        "ctv_fanout_broadcaster_chunk_rows",
        "histogram",
        &unlabelled,
        &["1", "+Inf"],
    );
    result.family(
        "ctv_fanout_broadcaster_chunk_seconds",
        "histogram",
        &unlabelled,
        SECONDS,
    );
    // #621: a request that waited for its session's own job delivery.
    result.family(
        "stratum_request_delivery_wait_seconds",
        "histogram",
        &unlabelled,
        SECONDS,
    );
    result.family(
        "share_ack_seconds",
        "histogram",
        &labels("result", "accepted,rejected"),
        ACK_SECONDS,
    );
    // #602: the landing-window subset of the ACK family, on its ladder, and
    // the per-bound count of consecutive slow landing windows.
    result.family(
        "share_ack_landing_window_seconds",
        "histogram",
        &labels("result", "accepted,rejected"),
        ACK_SECONDS,
    );
    result.family(
        "share_ack_slow_landing_windows",
        "gauge",
        &labels("p99_above_seconds", "2,10"),
        &[],
    );
    result.family(
        "database_pool_acquire_seconds",
        "histogram",
        &labels("result", "success,failure"),
        SECONDS,
    );
    let locks: Vec<_> = ["migration", "order", "settlement"]
        .into_iter()
        .flat_map(|lock| {
            ["success", "failure"].map(|outcome| format!("lock=\"{lock}\",result=\"{outcome}\""))
        })
        .collect();
    // These families declare metadata at startup, but observations remain absent
    // until their owner actually records an event.
    result.family(
        "block_submit_seconds",
        "histogram",
        if populated { &unlabelled } else { &[] },
        SECONDS,
    );
    result.family(
        "landing_malloc_trim_seconds",
        "histogram",
        if populated { &unlabelled } else { &[] },
        SECONDS,
    );
    result.family(
        "database_advisory_lock_wait_seconds",
        "histogram",
        if populated { &locks } else { &[] },
        SECONDS,
    );
    let holders = labels(
        "holder",
        "append,candidate_insert,first_confirmation,settlement,reconcile,orphan,prepared,cleanup,fatal_state,operator,peer_sync",
    );
    result.family(
        "database_order_lock_hold_seconds",
        "histogram",
        if populated { &holders } else { &[] },
        HOLD_SECONDS,
    );
    // #829: each stage records only its own outcomes.
    let stages: Vec<_> = [
        ("submit_checks", "passed"),
        ("admission", "admitted"),
        ("admission", "cancelled"),
        ("admission", "closed"),
        ("locked_call", "replied"),
        ("commit", "committed"),
        ("commit", "failed"),
    ]
    .into_iter()
    .map(|(stage, outcome)| format!("stage=\"{stage}\",outcome=\"{outcome}\""))
    .collect();
    result.family(
        "share_append_stage_seconds",
        "histogram",
        if populated { &stages } else { &[] },
        HOLD_SECONDS,
    );
    let refreshes: Vec<_> = [
        "initial",
        "tip",
        "revision",
        "balances",
        "reanchor",
        "shares",
        "template",
        "fee",
        "writer_timeline",
    ]
    .into_iter()
    .flat_map(|trigger| {
        ["delta", "full", "cached"]
            .map(|acquisition| format!("trigger=\"{trigger}\",acquisition=\"{acquisition}\""))
    })
    .collect();
    result.family(
        "refresh_seconds",
        "histogram",
        if populated { &refreshes } else { &[] },
        SECONDS,
    );
    // 3.1 dual writer (D1): only a dual-writer frontend's peer sync publishes
    // these, so a single writer declares them without samples; likewise its
    // window snapshots' origin-index check (D2).
    for (name, kind) in [
        ("peer_sync_peer_reachable", "gauge"),
        ("peer_sync_own_log_caught_up", "gauge"),
        ("peer_sync_rollback_evidence", "gauge"),
        ("peer_sync_refused", "gauge"),
        ("peer_sync_path", "gauge"),
        ("peer_sync_lag_rows", "gauge"),
        ("peer_sync_lag_seconds", "gauge"),
        ("peer_sync_rows_total", "counter"),
        ("peer_sync_conflicts_total", "counter"),
        ("peer_sync_failures_total", "counter"),
        ("peer_sync_offer_waits_total", "counter"),
        ("dual_writer_origin_index_missing", "gauge"),
    ] {
        result.family(name, kind, &[], &[]);
    }
    // A disabled rollup publishes no lag at all, so the family is declared and
    // unsampled exactly as it is before the loop starts.
    result.family(
        "hashrate_rollup_watermark_lag_seconds",
        "gauge",
        if populated { &unlabelled } else { &[] },
        &[],
    );
    // PRISM 3.1: only a dual-writer frontend's carry owner guard samples these.
    result.family(
        "carry_owner_state",
        "gauge",
        if populated { &carry_owner_states } else { &[] },
        &[],
    );
    result.family(
        "carry_owner_alert",
        "gauge",
        if populated { &unlabelled } else { &[] },
        &[],
    );
    result.family(
        "carry_owner_peer_checks_total",
        "counter",
        if populated { &peer_checks } else { &[] },
        &[],
    );
    // 3.1 admission and dual-writer readiness: declared, and sampled only
    // once dual-writer mode or the readiness endpoint exposes admission.
    for (name, kind) in [
        ("admission_admitting", "gauge"),
        ("admission_state", "gauge"),
        ("admission_withdrawals_total", "counter"),
        ("stratum_listener_accepting", "gauge"),
        ("dual_writer_writer_path", "gauge"),
        ("dual_writer_node_index", "gauge"),
        ("dual_writer_carry_owner", "gauge"),
        ("readiness_requests_total", "counter"),
    ] {
        result.family(name, kind, &[], &[]);
    }
    result
}

pub fn validate(body: &str, populated: bool) -> Result<(), String> {
    let actual = census(body)?;
    let expected = expected(populated);
    if actual.families != expected.families {
        return Err(format!(
            "family/type contract changed: {:?}",
            actual.families
        ));
    }
    if actual.series != expected.series {
        return Err(format!(
            "unexpected series: {:?}; missing series: {:?}",
            actual
                .series
                .difference(&expected.series)
                .collect::<Vec<_>>(),
            expected
                .series
                .difference(&actual.series)
                .collect::<Vec<_>>()
        ));
    }
    Ok(())
}

pub fn private_identifiers(
    body: &str,
    identities: &[String],
    heights: &[u64],
) -> Result<(), String> {
    for identity in identities {
        if body.contains(identity) {
            return Err(format!("identifier in exposition: {identity}"));
        }
    }
    // Heights may coincidentally equal a count or elapsed value. Test metadata,
    // names and labels here; paired observations below test numeric attribution.
    for line in body.lines() {
        let identifiers = if line.starts_with('#') {
            line
        } else {
            line.rsplit_once(' ').ok_or_else(|| line.to_owned())?.0
        };
        if heights
            .iter()
            .any(|height| identifiers.contains(&height.to_string()))
        {
            return Err(format!("height in exposition identifiers: {line}"));
        }
    }
    Ok(())
}

pub fn height_independent(
    before: &str,
    before_height: u64,
    after: &str,
    after_height: u64,
) -> Result<(), String> {
    assert_ne!(before_height, after_height);
    let after = samples(after)?;
    for (key, value) in samples(before)? {
        if value == before_height as f64 && after.get(&key) == Some(&(after_height as f64)) {
            return Err(format!("sample tracks input height: {key}"));
        }
    }
    Ok(())
}
