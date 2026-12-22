use super::{
    contract,
    registry::{running_scrape, sample, state},
};
use qbit_prism_server::{
    api::router,
    metrics::{
        AckResult, AppendStage, BlockAckPath, CaptureDecision, CarryOwnerState, Collector,
        ConnectionRefusalReason, DatabaseMetrics, DeliveryMetrics, FoundBlockStop, JobDeferral,
        LockKind, Metrics, NodeObservation, OrderLockHolder, Outcome, PeerCheckResult,
        ProcessMetrics, RefreshAcquisition, RefreshTrigger, RejectReason, RevisionRaceOutcome,
        RevisionRacePhase, StaleJobCause, StandbyWaitOutcome, TaskKind, WindowAcquisition,
    },
    stratum::StratumStats,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[tokio::test]
async fn every_http_family_and_closed_label_tuple_stays_bounded_under_varied_inputs() {
    let metrics = Arc::new(Metrics::default());
    let state = state(metrics.clone());
    let startup = running_scrape(router(state.clone()), &[]).await;
    contract::validate(&startup, false).unwrap();
    let startup_census = contract::census(&startup).unwrap();
    // Declared without a sample, exactly as when the rollup is disabled.
    assert!(startup.contains("# TYPE qbit_prism_hashrate_rollup_watermark_lag_seconds gauge\n"));
    assert!(!startup_census
        .series
        .contains("qbit_prism_hashrate_rollup_watermark_lag_seconds"));
    // 109 with #932's found_blocks_not_recorded_total, 112 with #933's accept
    // and authorize failure counters and descriptor limit gauge.
    assert_eq!(startup_census.families.len(), 112);
    // 318 with #630's post-offer revision races (2 phases x 2 outcomes), 320
    // with #816's payout-revision listener gauge and counter, 328 with #856's
    // eight difficulty-hint outcomes, 329 with #933's payout_validation_busy
    // connection refusal reason, 339 with #932's ten found-block endings, 347
    // with #933's four accept failure kinds, three authorize failure reasons
    // and descriptor limit, 348 with #979's published_lease stale-job cause.
    assert_eq!(startup_census.series.len(), 348);
    assert_eq!(sample(&startup, "qbit_prism_process_max_fds"), -1.);
    assert_eq!(sample(&startup, "qbit_prism_tip_poll_age_seconds"), -1.);
    assert_eq!(sample(&startup, "qbit_prism_node_peers"), -1.);
    assert_eq!(
        sample(&startup, "qbit_prism_node_observation_age_seconds"),
        -1.
    );
    assert_eq!(sample(&startup, "qbit_prism_runtime_lag_seconds"), -1.);
    assert_eq!(sample(&startup, "qbit_prism_block_candidates_pending"), -1.);
    // #291: unknown, never "on", until `run` publishes the setting.
    assert_eq!(sample(&startup, "qbit_prism_block_submission_enabled"), -1.);
    // #816: down, never up, until the listener's first LISTEN holds.
    assert_eq!(
        sample(&startup, "qbit_prism_payout_revision_listener_up"),
        0.
    );
    assert_eq!(
        sample(
            &startup,
            "qbit_prism_collector_success{collector=\"database\"}"
        ),
        -1.
    );
    // A running rollup loop publishes its lag as unknown; until it starts, the
    // family is declared without a sample.
    metrics.start_hashrate_rollup();
    // Drive ALL from the public enum to expose any newly added variant, but
    // compare its actual HTTP output with the independently pinned contract.
    for iteration in 0..24 {
        let elapsed = Duration::from_millis(iteration * 1703);
        for outcome in AckResult::ALL {
            metrics.observe_share_ack(*outcome, elapsed);
        }
        for reason in RejectReason::ALL {
            metrics.record_rejection(*reason);
        }
        for value in [
            None,
            Some(""),
            Some("unknown"),
            Some(&format!("job-{iteration}-\"\\\n")),
        ] {
            metrics.record_rejection(RejectReason::from_reason_id(value));
        }
        for reason in ConnectionRefusalReason::ALL {
            metrics.record_connection_refusal(*reason);
        }
        for kind in qbit_prism_server::metrics::AcceptFailureKind::ALL {
            metrics.record_stratum_accept_failure(*kind);
        }
        for reason in qbit_prism_server::metrics::AuthorizeFailureReason::ALL {
            metrics.record_stratum_authorize_failure(*reason);
        }
        for cause in StaleJobCause::ALL {
            metrics.record_stale_job_rejection(*cause);
        }
        for reason in JobDeferral::ALL {
            metrics.record_job_preparation_deferral(*reason);
        }
        for decision in CaptureDecision::ALL {
            metrics.record_capture_decision(*decision);
        }
        for path in BlockAckPath::ALL {
            metrics.record_block_ack_capped(*path);
        }
        for stopped in FoundBlockStop::ALL {
            metrics.record_found_block_not_recorded(*stopped);
        }
        for outcome in StandbyWaitOutcome::ALL {
            metrics.record_offer_standby_wait(*outcome);
        }
        for phase in RevisionRacePhase::ALL {
            for outcome in RevisionRaceOutcome::ALL {
                metrics.record_post_offer_revision_race(*phase, *outcome);
            }
        }
        for state in CarryOwnerState::ALL {
            metrics.record_carry_owner_state(*state, iteration % 2 == 0);
        }
        for result in PeerCheckResult::ALL {
            metrics.record_carry_owner_peer_check(*result);
        }
        metrics.record_divergent_landing(iteration * 1_000);
        metrics.record_carry_forward_debt(iteration);
        for outcome in Outcome::ALL {
            metrics.observe_pool_acquire(*outcome, elapsed);
            for lock in LockKind::ALL {
                metrics.observe_advisory_lock(*lock, *outcome, elapsed);
            }
        }
        for holder in OrderLockHolder::ALL {
            metrics.observe_order_lock_hold(*holder, elapsed);
        }
        for stage in AppendStage::ALL {
            for outcome in stage.outcomes() {
                metrics.observe_append_stage(*stage, *outcome, elapsed);
            }
        }
        metrics.observe_first_offer(elapsed);
        for outcome in WindowAcquisition::ALL {
            metrics.record_window_acquisition(*outcome);
        }
        for trigger in RefreshTrigger::ALL {
            for acquisition in RefreshAcquisition::ALL {
                metrics.observe_refresh(*trigger, *acquisition, elapsed);
            }
        }
        metrics.record_grace_credit();
        metrics.record_late_confirmation();
        metrics.record_candidate_orphaned();
        metrics.set_stratum_connection_limit(iteration as usize);
        metrics.record_hashrate_rollup_pass(iteration % 2 == 0);
        let mut snapshot = StratumStats::default().snapshot(iteration);
        snapshot.authorized = iteration as usize;
        snapshot.authorized_with_current_work = iteration as usize / 2;
        metrics.publish_stratum(&snapshot, iteration % 2 == 0, 2, iteration);
        let known = iteration % 3 == 0;
        metrics.publish_tip_poll_age(known.then_some(elapsed));
        metrics.publish_delivery(DeliveryMetrics {
            pending_initial_jobs: known.then_some(iteration),
            oldest_initial_job: known.then_some(elapsed),
        });
        metrics.publish_database(known.then_some(DatabaseMetrics {
            candidates: iteration,
            candidate_oldest: elapsed,
            candidate_oldest_unacknowledged: elapsed / 2,
            candidate_oldest_landing_failed: elapsed / 3,
            partition_lead_rows: Some(iteration as i64),
        }));
        metrics.publish_process(known.then_some(ProcessMetrics {
            resident_bytes: iteration,
            open_fds: Some(iteration),
            max_fds: (iteration % 2 == 0).then_some(1024),
        }));
        // A trim whose resident set procfs could not read is still timed.
        metrics.observe_landing_trim(&qbit_prism_server::memory::Trim {
            elapsed,
            resident_before: known.then_some(iteration * 2),
            resident_after: known.then_some(iteration),
        });
        // Vary every unknown combination a node attempt can report, including
        // the fresh zero peer count that must not read as unknown.
        metrics.record_node_observation(NodeObservation {
            started: Instant::now(),
            peers: known.then_some(iteration.saturating_sub(1)),
            chain: (iteration % 4 != 3).then_some((iteration % 2 == 0, Instant::now())),
        });
        if iteration % 3 == 2 {
            for collector in Collector::ALL {
                drop(metrics.begin_collection(*collector));
            }
        }
        for task in TaskKind::ALL {
            metrics.runtime().track(*task, async {}).await;
            let operation = metrics
                .runtime()
                .start_operation(*task, Duration::from_secs(1));
            operation.progress();
        }
        state.publish_metrics(metrics.render()).unwrap();
        let body = running_scrape(router(state.clone()), &[]).await;
        contract::validate(&body, true).unwrap();
        let populated = contract::census(&body).unwrap();
        assert_eq!(populated.families.len(), 112);
        // 981 since the 3.1 dual writer's peer_sync ORDER_LOCK holder: one
        // more holder's hold histogram, 16 series; 998 with the carry owner
        // guard's state (14), alert (1) and peer check (2) series; 1002 with
        // #630's post-offer revision races (4); 1004 with #816's
        // payout-revision listener gauge and counter; 1116 with #829's seven
        // share append stage histograms (16 each); 1124 with #856's eight
        // difficulty-hint outcomes; 1125 with #933's payout_validation_busy
        // connection refusal reason; 1135 with #932's ten found-block
        // endings; 1143 with #933's four accept failure kinds, three
        // authorize failure reasons and descriptor limit; 1144 with #979's
        // published_lease stale-job cause.
        assert_eq!(populated.series.len(), 1144);
        assert_eq!(
            sample(&body, "qbit_prism_tip_poll_age_seconds"),
            if known { elapsed.as_secs_f64() } else { -1. }
        );
        assert_eq!(
            sample(&body, "qbit_prism_node_peers"),
            if known {
                iteration.saturating_sub(1) as f64
            } else {
                -1.
            }
        );
        assert_eq!(
            sample(&body, "qbit_prism_node_initial_block_download"),
            if iteration % 4 == 3 {
                -1.
            } else {
                f64::from(iteration % 2 == 0)
            }
        );
        assert_eq!(
            sample(&body, "qbit_prism_block_candidates_pending"),
            if known { iteration as f64 } else { -1. }
        );
        assert_eq!(
            sample(
                &body,
                "qbit_prism_collector_success{collector=\"database\"}"
            ),
            f64::from(known)
        );
    }
}

#[tokio::test]
async fn census_rejects_new_families_labels_types_missing_variants_and_histogram_series() {
    let metrics = Arc::new(Metrics::default());
    let body = running_scrape(router(state(metrics)), &[]).await;
    contract::validate(&body, false).unwrap();
    for changed in [
        format!("{body}# HELP qbit_prism_extra Unexpected.\n# TYPE qbit_prism_extra gauge\nqbit_prism_extra 1\n"),
        body.replace("reason_id=\"unrecognised\"", "reason_id=\"free-form\""),
        body.replace("task=\"refresh\"", "task=\"refresh\",worker=\"miner-secret\""),
        body.replace("qbit_prism_connections gauge", "qbit_prism_connections counter"),
        body.lines().filter(|line| !line.contains("reason_id=\"pool-closed\"")).map(|line| format!("{line}\n")).collect(),
        body.lines().filter(|line| !line.contains("le=\"+Inf\"")).map(|line| format!("{line}\n")).collect(),
        format!("{body}qbit_prism_connections 0\n"),
    ] {
        assert!(contract::validate(&changed, false).is_err());
    }
}

#[test]
fn privacy_controls_distinguish_identifiers_and_height_attribution_from_numeric_coincidence() {
    let identity = "synthetic-miner-identity".to_owned();
    let clean = "qbit_prism_connections 1739\n";
    contract::private_identifiers(clean, std::slice::from_ref(&identity), &[1739]).unwrap();
    contract::height_independent(clean, 1739, "qbit_prism_connections 1739\n", 9281).unwrap();
    for leaked in [
        format!("qbit_prism_connections{{miner=\"{identity}\"}} 1\n"),
        format!("# HELP qbit_prism_connections {identity}\n{clean}"),
        "qbit_prism_connections{height=\"1739\"} 1\n".into(),
        "# HELP qbit_prism_connections tip height 1739\n".into(),
    ] {
        assert!(
            contract::private_identifiers(&leaked, std::slice::from_ref(&identity), &[1739])
                .is_err()
        );
    }
    assert!(
        contract::height_independent(clean, 1739, "qbit_prism_connections 9281\n", 9281).is_err()
    );
}
