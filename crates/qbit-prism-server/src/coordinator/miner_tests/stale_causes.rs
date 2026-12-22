//! Each stale-job decision records one closed internal cause at its own branch.
//! Responses, credit and the coarse `stale-job` reason are unchanged.
use super::*;
use crate::metrics::{Metrics, StaleJobCause};
use futures_util::poll;
use tokio::time::timeout;

/// `[resume_expired, fee_floor, parent_grace, payout_revision]`. The other two
/// causes are decided elsewhere and pinned to zero here, so every caller
/// still compares the four: `window_not_held` (#619), at the enqueue, and
/// `published_lease` (#979), at lease admission. A test that expects a lease
/// refusal reads [`rendered_stale_causes`] instead.
pub(crate) fn stale_causes(metrics: &Metrics) -> [f64; 4] {
    let body = metrics.render();
    let counts = StaleJobCause::ALL
        .iter()
        .map(|cause| {
            let key = format!(
                "qbit_prism_stale_job_rejections_total{{cause=\"{}\"}} ",
                cause.as_str()
            );
            let values: Vec<f64> = body
                .lines()
                .filter_map(|line| line.strip_prefix(&key))
                .map(|value| value.parse().unwrap())
                .collect();
            assert_eq!(values.len(), 1, "expected one sample: {key}");
            values[0]
        })
        .collect::<Vec<_>>();
    let (submit, elsewhere) = counts.split_at(4);
    assert_eq!(
        elsewhere,
        [0.0, 0.0],
        "a window_not_held or published_lease refusal was counted"
    );
    submit.try_into().unwrap()
}

/// Every sample of the series as the scrape renders it, in cause order.
pub(crate) fn rendered_stale_causes(metrics: &Metrics) -> Vec<String> {
    let body = metrics.render();
    StaleJobCause::ALL
        .iter()
        .map(|cause| {
            let key = format!(
                "qbit_prism_stale_job_rejections_total{{cause=\"{}\"}} ",
                cause.as_str()
            );
            let lines: Vec<&str> = body.lines().filter(|line| line.starts_with(&key)).collect();
            assert_eq!(lines.len(), 1, "expected one sample: {key}");
            lines[0].to_owned()
        })
        .collect()
}

/// The complete existing wire response, not only its reason.
pub(crate) fn assert_stale_wire(error: StratumError, message: &str) {
    assert_eq!(
        error.response(json!(41)),
        json!({"id":41,"result":null,"error":[21,message,{"reason_id":"stale-job"}]})
    );
}

async fn ctv_fixture() -> (Fixture, MiningJob<JobContext>) {
    let fixture = Fixture::build(
        Duration::from_secs(10),
        |config| {
            config.ctv_enabled = true;
            config.ctv_fee = Some(FanoutFeeRatePolicy::new(1000, 12000));
        },
        None,
    )
    .await;
    fixture.coordinator.refresh_once().await.unwrap();
    let worker = fixture.job(1, 0, "original.worker").context.worker.clone();
    let issued = fixture
        .coordinator
        .build_job(&worker, "00000000", 1e-12, 0.0)
        .await
        .unwrap();
    (fixture, issued)
}

#[tokio::test]
async fn fee_floor_cause_precedes_payout_revision_drift_and_reads_no_revision() {
    let (fixture, issued) = ctv_fixture().await;
    let metrics = fixture.coordinator.metrics.clone();
    let original = fixture.coordinator.readiness.read().await.ctv_fee_floor;
    fixture.coordinator.readiness.write().await.ctv_fee_floor = Some(2000);
    // A later predicate is never evaluated to choose a cause: a revision read
    // that would fail is not reached.
    fixture.store.fail_revision.store(true, Ordering::SeqCst);
    assert_stale_wire(
        fixture.submit(&issued, false).await.unwrap_err(),
        "job CTV fee is below the current relay floor",
    );
    assert_eq!(stale_causes(&metrics), [0., 1., 0., 0.]);
    fixture.store.fail_revision.store(false, Ordering::SeqCst);
    fixture.store.revision.store(1, Ordering::SeqCst);
    assert_stale_wire(
        fixture.submit(&issued, false).await.unwrap_err(),
        "job CTV fee is below the current relay floor",
    );
    assert_eq!(stale_causes(&metrics), [0., 2., 0., 0.]);
    // Only removing the floor exposes the revision decision it preceded.
    fixture.coordinator.readiness.write().await.ctv_fee_floor = original;
    assert_stale_wire(
        fixture.submit(&issued, false).await.unwrap_err(),
        "stale job",
    );
    assert_eq!(stale_causes(&metrics), [0., 2., 0., 1.]);
    assert!(fixture.store.records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn parent_without_grace_precedes_payout_revision_drift() {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    let metrics = fixture.coordinator.metrics.clone();
    let old = fixture.job(1, 0, "original.worker");
    fixture.observe(1, true).await;
    fixture.observe(2, true).await;
    fixture.store.revision.store(1, Ordering::SeqCst);
    assert_stale_wire(fixture.submit(&old, false).await.unwrap_err(), "stale job");
    assert_eq!(stale_causes(&metrics), [0., 0., 1., 0.]);
    assert!(fixture.store.records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn failed_grace_parent_check_is_parent_grace_even_with_revision_drift() {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    let metrics = fixture.coordinator.metrics.clone();
    fixture.observe(1, true).await;
    fixture.observe(3, true).await;
    fixture.store.revision.store(1, Ordering::SeqCst);
    let old = fixture.job(1, 0, "original.worker");
    assert_stale_wire(fixture.submit(&old, true).await.unwrap_err(), "stale job");
    assert_eq!(stale_causes(&metrics), [0., 0., 1., 0.]);
    assert!(fixture.store.records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn payout_revision_mismatch_on_the_current_parent_counts_each_refusal_once() {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    let metrics = fixture.coordinator.metrics.clone();
    fixture.observe(1, true).await;
    fixture.store.revision.store(1, Ordering::SeqCst);
    let old = fixture.job(1, 0, "original.worker");
    // A plain SHARE (not a block — #478 Option B captures a block on the current
    // parent) refused for a superseded revision counts the payout_revision cause
    // once per submit.
    let mut proof = fixture.proof(&old, 0);
    proof.block_pass = false;
    for (grace, expected) in [(false, 1.), (true, 2.)] {
        assert_stale_wire(
            fixture
                .coordinator
                .submit(&old.context.worker, &old, proof.clone(), grace.into())
                .await
                .unwrap_err(),
            "stale job",
        );
        assert_eq!(stale_causes(&metrics), [0., 0., 0., expected]);
    }
    assert!(fixture.store.records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn immediate_parent_grace_with_revision_drift_credits_without_a_stale_cause() {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    let metrics = fixture.coordinator.metrics.clone();
    let job = fixture.job(1, 0, "original.worker");
    fixture.observe(1, true).await;
    fixture.observe(2, true).await;
    fixture.store.revision.store(7, Ordering::SeqCst);
    fixture.submit(&job, true).await.unwrap();
    let records = fixture.store.records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0.credit_policy.as_deref(), Some("stale-grace"));
    assert_eq!(records[0].2, 7, "credit uses the current durable revision");
    assert_eq!(stale_causes(&metrics), [0., 0., 0., 0.]);
    assert!(metrics
        .render()
        .contains("\nqbit_prism_grace_credited_shares_total 1\n"));
}

/// Two publications on one tip through the real refresh path, and a job
/// issued from each. The second is a reanchor that kept the first's parent,
/// payout revision, prior balances and fee: the class #598 names, work a
/// session still holds live from the earlier publication.
async fn two_publications_on_one_tip() -> (Fixture, MiningJob<JobContext>, MiningJob<JobContext>) {
    let fixture = Fixture::build(
        Duration::from_secs(10),
        |config| config.snapshot_interval = Duration::ZERO,
        None,
    )
    .await;
    fixture.coordinator.refresh_once().await.unwrap();
    let worker = fixture.job(1, 0, "original.worker").context.worker.clone();
    let earlier = fixture
        .coordinator
        .build_job(&worker, "00000000", 1e-12, 0.0)
        .await
        .unwrap();
    fixture.coordinator.refresh_once().await.unwrap();
    let current = fixture
        .coordinator
        .build_job(&worker, "00000001", 1e-12, 0.0)
        .await
        .unwrap();
    let (first, second) = (&earlier.context.prepared, &current.context.prepared);
    assert!(
        !tip_observation::PreparedIdentity::of(first).matches(second),
        "the second refresh did not republish"
    );
    assert_eq!(first.template["previousblockhash"], hash(1));
    assert_eq!(second.template["previousblockhash"], hash(1));
    assert_eq!(
        first.snapshot.payout_revision,
        second.snapshot.payout_revision
    );
    assert_eq!(
        first.window.prior_balances_digest,
        second.window.prior_balances_digest
    );
    assert_eq!(first.fee, second.fee);
    (fixture, earlier, current)
}

/// `count` share proofs on `job` that no two submits would record as one.
fn distinct_share_proofs(
    fixture: &Fixture,
    job: &MiningJob<JobContext>,
    count: usize,
) -> Vec<codec::Submission> {
    let mut proofs: Vec<codec::Submission> = Vec::new();
    for nonce in 0.. {
        if proofs.len() == count {
            break;
        }
        let mut proof = fixture.proof(job, nonce);
        if proofs
            .iter()
            .all(|seen| seen.block_hash_hex != proof.block_hash_hex)
        {
            // A plain share: no block capture, candidate or found-block path.
            proof.block_pass = false;
            proofs.push(proof);
        }
    }
    proofs
}

/// #979, the rule: while a new tip is being built, a share is admitted on the
/// published lease only for work of the exact publication the lease was
/// taken for. A job from an earlier publication of the same tip that kept the
/// parent, payout revision, prior balances and fee is refused `stale-job`
/// there, although the ordinary path just before the window and stale grace
/// just after it, which compare parent and payout revision alone, credit it.
/// The refusal is deliberate and counted once under `published_lease`.
/// Relaxing `revision_for` to the #598 class credits the share and fails
/// this test.
#[tokio::test]
async fn a_published_lease_admits_only_its_exact_publication_and_counts_earlier_work_once() {
    let (fixture, earlier, current) = two_publications_on_one_tip().await;
    let metrics = fixture.coordinator.metrics.clone();
    let worker = &earlier.context.worker;
    let mut proofs = distinct_share_proofs(&fixture, &earlier, 3).into_iter();
    let mut submit_earlier = |grace: bool| {
        fixture
            .coordinator
            .submit(worker, &earlier, proofs.next().unwrap(), grace.into())
    };
    let credited = || fixture.store.records.lock().unwrap().len();
    let no_cause: Vec<String> = [
        "resume_expired",
        "fee_floor",
        "parent_grace",
        "payout_revision",
        "window_not_held",
        "published_lease",
    ]
    .iter()
    .map(|cause| format!("qbit_prism_stale_job_rejections_total{{cause=\"{cause}\"}} 0"))
    .collect();

    // Just before the window, the session's job from the earlier publication
    // is ordinary credit: the published tip is the observed tip.
    submit_earlier(false).await.unwrap();
    assert_eq!(credited(), 1);
    assert_eq!(rendered_stale_causes(&metrics), no_cause);

    // A new tip is observed and not yet published: shares are admitted on
    // the published lease, and the current publication's job is credited.
    fixture.detect(2).await;
    let selected = fixture.coordinator.submit_tip_view().await.unwrap();
    assert_eq!(selected.hash, hash(1));
    assert!(selected.share_lease);
    let mut proof = fixture.proof(&current, 0);
    proof.block_pass = false;
    fixture
        .coordinator
        .submit(worker, &current, proof, false.into())
        .await
        .unwrap();
    assert_eq!(credited(), 2);
    assert_eq!(rendered_stale_causes(&metrics), no_cause);

    // The same job as before the window is refused on the lease, with the
    // unchanged wire answer, and that one decision is counted once.
    assert_stale_wire(submit_earlier(false).await.unwrap_err(), "stale job");
    assert_eq!(credited(), 2);
    assert_eq!(
        rendered_stale_causes(&metrics),
        [
            "qbit_prism_stale_job_rejections_total{cause=\"resume_expired\"} 0",
            "qbit_prism_stale_job_rejections_total{cause=\"fee_floor\"} 0",
            "qbit_prism_stale_job_rejections_total{cause=\"parent_grace\"} 0",
            "qbit_prism_stale_job_rejections_total{cause=\"payout_revision\"} 0",
            "qbit_prism_stale_job_rejections_total{cause=\"window_not_held\"} 0",
            "qbit_prism_stale_job_rejections_total{cause=\"published_lease\"} 1",
        ]
    );

    // Just after the window, the new tip's work is published and the job is
    // credited again, by stale grace, and no cause moves.
    fixture.coordinator.refresh_once().await.unwrap();
    assert!(
        !fixture
            .coordinator
            .submit_tip_view()
            .await
            .unwrap()
            .share_lease
    );
    submit_earlier(true).await.unwrap();
    let records = fixture.store.records.lock().unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(records[2].0.credit_policy.as_deref(), Some("stale-grace"));
    assert_eq!(
        rendered_stale_causes(&metrics)[5],
        "qbit_prism_stale_job_rejections_total{cause=\"published_lease\"} 1"
    );
}

/// Lease revalidation is another decision and keeps the coarse reason: a
/// publication that completes after the lease admitted the share, and before
/// its append, refuses it `stale-job` under no cause. `published_lease`
/// counts the lease-admission refusal alone.
#[tokio::test]
async fn a_publication_after_lease_admission_refuses_at_revalidation_under_no_cause() {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    let metrics = fixture.coordinator.metrics.clone();
    let coordinator = &fixture.coordinator;
    fixture.observe(1, true).await;
    fixture.detect(2).await;
    let job = fixture.job(1, 0, "original.worker");
    let replacement = fixture
        .job(2, 0, "original.worker")
        .context
        .prepared
        .clone();
    let state = Arc::new(Gate::default());
    *fixture.store.compact.state_gate.lock().unwrap() = Some(state.clone());
    let append = Arc::new(Gate::default());
    *fixture.store.append_gate.lock().unwrap() = Some(append);
    let mut proof = fixture.proof(&job, 0);
    proof.block_pass = false;
    let submitted = coordinator.submit(&job.context.worker, &job, proof, false.into());
    tokio::pin!(submitted);

    // The submit stops in the lease proof's payout-state read, holding no
    // lock. With the tip held, its lease selection then stops holding its
    // prepared and readiness reads.
    assert!(poll!(&mut submitted).is_pending());
    assert!(fixture.store.compact.state_gate.lock().unwrap().is_none());
    let tip = coordinator.observed_tip.write().await;
    state.release.notify_one();
    assert!(poll!(&mut submitted).is_pending());
    // A readiness writer queued now gets the lock when the selection drops
    // its view, ahead of the submit's own later readiness read. So the
    // submit runs through the selection and `revision_for`, which both
    // admit it, and stops at that read: after lease admission, before
    // revalidation.
    let readiness = coordinator.readiness.write();
    tokio::pin!(readiness);
    assert!(poll!(&mut readiness).is_pending());
    drop(tip);
    assert!(poll!(&mut submitted).is_pending());
    let readiness = timeout(Duration::from_secs(5), readiness).await.unwrap();

    // The new tip's work is published, as a refresh publishes it.
    {
        let mut prepared = coordinator.prepared.write().await;
        let mut observed = coordinator.observed_tip.write().await;
        observed.publish(&hash(2)).unwrap();
        *prepared = Some(replacement);
    }
    drop(readiness);
    assert_stale_wire(
        timeout(Duration::from_secs(5), submitted)
            .await
            .unwrap()
            .unwrap_err(),
        "stale job",
    );
    assert!(
        fixture.store.append_gate.lock().unwrap().is_some(),
        "the refusal came from the append, not from lease revalidation"
    );
    assert!(fixture.store.records.lock().unwrap().is_empty());
    assert!(
        rendered_stale_causes(&metrics)
            .iter()
            .all(|line| line.ends_with(" 0")),
        "lease revalidation counted a cause: {:?}",
        rendered_stale_causes(&metrics)
    );
}

/// The six rendered samples with `published_lease` at `count` and every
/// other cause at zero.
fn only_published_lease(count: u32) -> Vec<String> {
    StaleJobCause::ALL
        .iter()
        .map(|cause| {
            let value = if *cause == StaleJobCause::PublishedLease {
                count
            } else {
                0
            };
            format!(
                "qbit_prism_stale_job_rejections_total{{cause=\"{}\"}} {value}",
                cause.as_str()
            )
        })
        .collect()
}

/// A published lease on tip 2, with tip 3 observed, and a job on tip 1: an
/// older parent, and the published tip's immediate parent.
async fn older_parent_job_on_a_published_lease() -> (Fixture, MiningJob<JobContext>) {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    let job = fixture.job(1, 0, "original.worker");
    fixture.observe(1, true).await;
    fixture.observe(2, true).await;
    fixture.detect(3).await;
    (fixture, job)
}

/// A published lease on work at payout revision 1, and a job the same parent
/// issued at revision 0, both through the real refresh path.
async fn older_revision_job_on_a_published_lease() -> (Fixture, MiningJob<JobContext>) {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    fixture.coordinator.refresh_once().await.unwrap();
    let worker = fixture.job(1, 0, "original.worker").context.worker.clone();
    let job = fixture
        .coordinator
        .build_job(&worker, "00000000", 1e-12, 0.0)
        .await
        .unwrap();
    fixture.store.revision.store(1, Ordering::SeqCst);
    fixture.coordinator.refresh_once().await.unwrap();
    let published = fixture.coordinator.prepared.read().await.clone().unwrap();
    assert_eq!(published.snapshot.payout_revision, 1);
    assert_eq!(job.context.prepared.snapshot.payout_revision, 0);
    assert_eq!(
        published.template["previousblockhash"],
        job.wire.previousblockhash
    );
    fixture.detect(2).await;
    (fixture, job)
}

/// The lease decision runs before the block-only fence and the parent and
/// payout-revision decisions, so on a published lease a job on an older
/// parent, or on an older payout revision of the published parent, is counted
/// `published_lease` and under neither of theirs, block-only work included.
/// Every case but the stale-grace one would be counted by one of those
/// decisions if the lease decision came after it; each case names which.
#[tokio::test]
async fn published_lease_precedes_parent_grace_and_payout_revision_drift() {
    let mut counted = Vec::new();
    for (case, block_only, grace) in [
        // The parent decision would count `parent_grace`.
        ("older parent, no stale grace", false, false),
        // The grace check passes on the tip's immediate parent, so no other
        // decision refuses it: stale grace does not credit on a lease.
        ("older parent, stale grace", false, true),
        // The block-only fence would count `parent_grace`, before any grace.
        ("older parent, block-only", true, true),
    ] {
        let (fixture, mut job) = older_parent_job_on_a_published_lease().await;
        if block_only {
            job.wire.kind = codec::JobKind::BlockOnly;
        }
        assert_stale_wire(fixture.submit(&job, grace).await.unwrap_err(), "stale job");
        assert!(fixture.store.records.lock().unwrap().is_empty());
        counted.push((case, rendered_stale_causes(&fixture.coordinator.metrics)));
    }
    for (case, block_only) in [
        // The revision decision would count `payout_revision`.
        ("older payout revision, plain share", false),
        // The same work as a session holds it once that payout replacement
        // retired it (#478): the block-only fence would count
        // `payout_revision`.
        ("older payout revision, block-only", true),
    ] {
        let (fixture, mut job) = older_revision_job_on_a_published_lease().await;
        let mut proof = fixture.proof(&job, 0);
        if block_only {
            job.wire.kind = codec::JobKind::BlockOnly;
        } else {
            proof.block_pass = false;
        }
        assert_stale_wire(
            fixture
                .coordinator
                .submit(&job.context.worker, &job, proof, false.into())
                .await
                .unwrap_err(),
            "stale job",
        );
        assert!(fixture.store.records.lock().unwrap().is_empty());
        counted.push((case, rendered_stale_causes(&fixture.coordinator.metrics)));
    }
    let expected: Vec<_> = counted
        .iter()
        .map(|(case, _)| (*case, only_published_lease(1)))
        .collect();
    assert_eq!(counted, expected);
}

/// The fee floor is decided before the lease is taken, so a share on a
/// published lease that fails both decisions is counted `fee_floor`.
#[tokio::test]
async fn fee_floor_precedes_the_published_lease_decision() {
    let (fixture, issued) = ctv_fixture().await;
    let metrics = fixture.coordinator.metrics.clone();
    // A same-parent payout replacement, then a new tip observed and not yet
    // published: the job is no longer the lease's publication.
    fixture.store.revision.store(1, Ordering::SeqCst);
    fixture.coordinator.refresh_once().await.unwrap();
    fixture.detect(2).await;
    assert!(
        fixture
            .coordinator
            .submit_tip_view()
            .await
            .unwrap()
            .share_lease
    );
    let mut proof = fixture.proof(&issued, 0);
    proof.block_pass = false;
    let submit = || {
        fixture
            .coordinator
            .submit(&issued.context.worker, &issued, proof.clone(), false.into())
    };
    let original = fixture.coordinator.readiness.read().await.ctv_fee_floor;
    fixture.coordinator.readiness.write().await.ctv_fee_floor = Some(2000);
    assert_stale_wire(
        submit().await.unwrap_err(),
        "job CTV fee is below the current relay floor",
    );
    assert_eq!(stale_causes(&metrics), [0., 1., 0., 0.]);
    // Only removing the floor exposes the lease decision it preceded.
    fixture.coordinator.readiness.write().await.ctv_fee_floor = original;
    assert_stale_wire(submit().await.unwrap_err(), "stale job");
    let mut expected = only_published_lease(1);
    expected[1] = "qbit_prism_stale_job_rejections_total{cause=\"fee_floor\"} 1".into();
    assert_eq!(rendered_stale_causes(&metrics), expected);
    assert!(fixture.store.records.lock().unwrap().is_empty());
}

/// A share the lease admitted is still subject to the append's
/// payout-revision fence (#675): a revision that moves after lease admission
/// and before the append reads it refuses the share there, counted
/// `payout_revision` and not `published_lease`.
#[tokio::test]
async fn a_lease_admitted_share_the_appends_revision_fence_refuses_counts_payout_revision() {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    let metrics = fixture.coordinator.metrics.clone();
    fixture.observe(1, true).await;
    fixture.detect(2).await;
    fixture.store.revision.store(7, Ordering::SeqCst);
    let gate = Arc::new(Gate::default());
    *fixture.store.append_gate.lock().unwrap() = Some(gate.clone());
    let coordinator = fixture.coordinator.clone();
    let job = fixture.job(1, 0, "original.worker");
    let mut proof = fixture.proof(&job, 0);
    proof.block_pass = false;
    let submitted = tokio::spawn(async move {
        coordinator
            .submit(&job.context.worker, &job, proof, false.into())
            .await
    });
    // The lease admitted the share at revision 7 and its append is running.
    timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    fixture.store.revision.store(8, Ordering::SeqCst);
    gate.release.notify_one();
    assert_stale_wire(
        timeout(Duration::from_secs(5), submitted)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err(),
        "stale job",
    );
    assert_eq!(stale_causes(&metrics), [0., 0., 0., 1.]);
    assert!(fixture.store.records.lock().unwrap().is_empty());
}

/// A lease that cannot be proved is another decision and keeps the coarse
/// reason: when the prior balances changed after the publication, no share is
/// admitted on its lease, the exact publication's included, under no cause.
#[tokio::test]
async fn a_lease_whose_prior_balances_changed_refuses_under_no_cause() {
    let fixture = Fixture::new(Duration::from_secs(10)).await;
    fixture.observe(1, true).await;
    fixture.detect(2).await;
    fixture
        .store
        .snapshot
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .prior_balances
        .push(qbit_prism::CarryForwardBalance {
            recipient_id: "changed-recipient".into(),
            order_key: "changed-recipient".into(),
            p2mr_program_hex: hash(0xac),
            balance_sats: 1,
        });
    assert_stale_wire(
        fixture
            .submit(&fixture.job(1, 0, "original.worker"), false)
            .await
            .unwrap_err(),
        "stale job",
    );
    assert_eq!(stale_causes(&fixture.coordinator.metrics), [0., 0., 0., 0.]);
    assert!(fixture.store.records.lock().unwrap().is_empty());
}
