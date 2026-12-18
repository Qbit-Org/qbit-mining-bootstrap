//! #823: authorization costs one node validation per payout address, however
//! many worker suffixes or concurrent sessions name it, and never more than
//! the frontend's validation slots at once; a session waits for them within
//! one bound. #933: a session refused by that bound is counted and logged,
//! and so is one whose validation the node could not complete.
use super::*;
use crate::metrics::{
    AuthorizeFailureReason, ConnectionRefusalReason, AUTHORIZE_FAILURE_LINE,
    AUTHORIZE_FAILURE_REPORT_INTERVAL,
};
use payout_identity::{
    BusyFlush, BusyLine, BusyReport, BUSY_LINE, BUSY_REPORT_INTERVAL, MAX_CONCURRENT_VALIDATIONS,
};
use tracing::instrument::WithSubscriber;

fn validations(f: &Fixture) -> usize {
    f.node
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter(|method| method.as_str() == "validateaddress")
        .count()
}

/// `qbit_prism_stratum_connection_refusals_total`, every reason, as rendered.
fn refusals(f: &Fixture) -> Vec<(&'static str, f64)> {
    let body = f.coordinator.metrics.render();
    ConnectionRefusalReason::ALL
        .iter()
        .map(|reason| {
            let key = format!(
                "qbit_prism_stratum_connection_refusals_total{{reason=\"{}\"}} ",
                reason.as_str()
            );
            let value = body
                .lines()
                .find_map(|line| line.strip_prefix(&key))
                .unwrap_or_else(|| panic!("no {key}sample"));
            (reason.as_str(), value.trim().parse().unwrap())
        })
        .collect()
}

/// The refusals after `busy` authorizations were refused as busy and nothing
/// else was refused.
fn only_busy(busy: f64) -> Vec<(&'static str, f64)> {
    ConnectionRefusalReason::ALL
        .iter()
        .map(|reason| {
            let count = if *reason == ConnectionRefusalReason::PayoutValidationBusy {
                busy
            } else {
                0.
            };
            (reason.as_str(), count)
        })
        .collect()
}

/// `count` of the frontend's validation slots, held as another
/// authorization's would be.
async fn hold_slots(f: &Fixture, count: usize) -> Vec<tokio::sync::SemaphorePermit<'_>> {
    let mut slots = Vec::new();
    for _ in 0..count {
        slots.push(
            f.coordinator
                .identities
                .validation_slot(tokio::time::Instant::now() + payout_identity::VALIDATION_WAIT)
                .await
                .unwrap(),
        );
    }
    slots
}

#[tokio::test]
async fn worker_suffixes_on_one_address_share_one_validation() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    for index in 0..100 {
        let username = format!("qbaddress.rig{index}");
        let worker = f.coordinator.authorize(&username).await.unwrap();
        assert_eq!(worker.username, username);
        assert_eq!(worker.worker_name, Some(format!("rig{index}")));
        assert_eq!(worker.payout_address, "qbaddress");
        assert_eq!(worker.p2mr_program_hex, hash(0xcd));
    }
    let bare = f.coordinator.authorize("qbaddress").await.unwrap();
    assert_eq!(
        (bare.username.as_str(), bare.worker_name),
        ("qbaddress", None)
    );
    assert_eq!(validations(&f), 1);
    f.coordinator.authorize("qbother.rig0").await.unwrap();
    assert_eq!(validations(&f), 2);
    // Served authorizations count no refusal of any kind.
    assert_eq!(refusals(&f), only_busy(0.));
}

#[tokio::test]
async fn concurrent_sessions_naming_a_new_address_share_its_validation() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    let gate = Arc::new(Gate::default());
    f.node.lock().unwrap().gate = Some(("validateaddress".into(), gate.clone()));
    let sessions = (0..16)
        .map(|index| {
            let coordinator = f.coordinator.clone();
            tokio::spawn(async move { coordinator.authorize(&format!("qbburst.rig{index}")).await })
        })
        .collect::<Vec<_>>();
    gate.entered.notified().await;
    // Every other session is now queued behind the one validation.
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.release.notify_one();
    for session in sessions {
        assert_eq!(session.await.unwrap().unwrap().p2mr_program_hex, hash(0xcd));
    }
    assert_eq!(validations(&f), 1);
}

#[tokio::test]
async fn validations_wait_for_a_slot_and_a_full_wait_is_a_retryable_refusal() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    let mut slots = Vec::new();
    for _ in 0..payout_identity::MAX_CONCURRENT_VALIDATIONS {
        slots.push(
            f.coordinator
                .identities
                .validation_slot(tokio::time::Instant::now() + payout_identity::VALIDATION_WAIT)
                .await
                .unwrap(),
        );
    }
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let refused = f.coordinator.authorize("qbwaiting.rig").await.unwrap_err();
    let waited = started.elapsed();
    assert!(
        waited >= payout_identity::VALIDATION_WAIT
            && waited < payout_identity::VALIDATION_WAIT + Duration::from_secs(1),
        "waited {waited:?}"
    );
    tokio::time::resume();
    assert_eq!(
        refused.reason_id.as_deref(),
        Some("backend-rpc-unavailable")
    );
    assert_eq!(
        validations(&f),
        0,
        "a refused authorization called the node"
    );
    assert_eq!(refusals(&f), only_busy(1.));

    // A slot freed while a session waits admits it, uncounted.
    let waiting = {
        let coordinator = f.coordinator.clone();
        tokio::spawn(async move { coordinator.authorize("qbwaiting.rig").await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished());
    slots.pop();
    assert_eq!(waiting.await.unwrap().unwrap().p2mr_program_hex, hash(0xcd));
    assert_eq!(validations(&f), 1);
    assert_eq!(refusals(&f), only_busy(1.));
}

#[tokio::test]
async fn a_session_behind_another_validation_waits_within_the_same_bound() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    // Another session's validation of the address holds its flight and
    // does not finish.
    let flight = f.coordinator.identities.flight("qbstalled");
    let held = flight.clone().lock_owned().await;
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let refused = tokio::time::timeout(
        Duration::from_secs(60),
        f.coordinator.authorize("qbstalled.rig"),
    )
    .await
    .expect("the wait behind another validation is bounded")
    .unwrap_err();
    let waited = started.elapsed();
    assert!(
        waited >= payout_identity::VALIDATION_WAIT
            && waited < payout_identity::VALIDATION_WAIT + Duration::from_secs(1),
        "waited {waited:?}"
    );
    assert_eq!(
        refused.reason_id.as_deref(),
        Some("backend-rpc-unavailable")
    );

    // The wait behind it and the wait for a slot are one bound, not two:
    // the flight frees after three seconds, every slot stays held.
    let mut slots = Vec::new();
    for _ in 0..payout_identity::MAX_CONCURRENT_VALIDATIONS {
        slots.push(
            f.coordinator
                .identities
                .validation_slot(tokio::time::Instant::now() + payout_identity::VALIDATION_WAIT)
                .await
                .unwrap(),
        );
    }
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        drop(held);
    });
    let started = tokio::time::Instant::now();
    f.coordinator.authorize("qbstalled.rig").await.unwrap_err();
    let waited = started.elapsed();
    assert!(
        waited >= payout_identity::VALIDATION_WAIT
            && waited < payout_identity::VALIDATION_WAIT + Duration::from_secs(1),
        "waited {waited:?}"
    );
    release.await.unwrap();
    tokio::time::resume();
    assert_eq!(
        validations(&f),
        0,
        "a refused authorization called the node"
    );
    // Each wait that ran out, on either step, is one refusal.
    assert_eq!(refusals(&f), only_busy(2.));
    drop(slots);
    f.coordinator.authorize("qbstalled.rig").await.unwrap();
    assert_eq!(validations(&f), 1);
    assert_eq!(refusals(&f), only_busy(2.));
}

#[tokio::test]
async fn a_refused_address_resolves_to_the_fallback_in_the_same_slot() {
    let f = Fixture::build(
        Duration::from_secs(10),
        |config| config.username_fallback = Some("qbfallback".into()),
        None,
    )
    .await;
    f.node.lock().unwrap().refused = vec!["qbrefused".into()];
    let mut slots = Vec::new();
    for _ in 0..payout_identity::MAX_CONCURRENT_VALIDATIONS {
        slots.push(
            f.coordinator
                .identities
                .validation_slot(tokio::time::Instant::now() + payout_identity::VALIDATION_WAIT)
                .await
                .unwrap(),
        );
    }
    // The session queues for a slot, and another validation queues behind
    // it, so a slot the session frees between its two node calls is taken
    // and its fallback call would wait out the spent bound as busy.
    let session = {
        let coordinator = f.coordinator.clone();
        tokio::spawn(async move { coordinator.authorize("qbrefused.rig").await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (acquired, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let queued = {
        let coordinator = f.coordinator.clone();
        let (acquired, release) = (acquired.clone(), release.clone());
        tokio::spawn(async move {
            let _slot = coordinator
                .identities
                .validation_slot(tokio::time::Instant::now() + Duration::from_secs(60))
                .await
                .unwrap();
            acquired.notify_one();
            release.notified().await;
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    slots.pop();
    let worker = session.await.unwrap().unwrap();
    assert_eq!(
        (worker.payout_address.as_str(), worker.p2mr_program_hex),
        ("qbfallback", hash(0xcd))
    );
    assert_eq!(validations(&f), 2);
    // The session's slot went to the validation queued behind it.
    tokio::time::timeout(Duration::from_secs(5), acquired.notified())
        .await
        .expect("the session released its slot");
    release.notify_one();
    queued.await.unwrap();

    // The node's refusal was cached, so the address costs no further call.
    drop(slots);
    let worker = f.coordinator.authorize("qbrefused.rig2").await.unwrap();
    assert_eq!(worker.payout_address, "qbfallback");
    assert_eq!(validations(&f), 2);
    // The session waited for a slot but got one: not a busy refusal.
    assert_eq!(refusals(&f), only_busy(0.));
}

#[test]
fn a_full_cache_drops_fallback_entries_before_addresses() {
    let identities = payout_identity::PayoutIdentities::new();
    let identity = |payout_address: &str| payout_identity::PayoutIdentity {
        payout_address: payout_address.into(),
        p2mr_program_hex: hash(0xcd),
    };
    identities.remember("qbkeep", identity("qbkeep"));
    for index in 1..payout_identity::CACHE_CAPACITY {
        identities.remember(&format!("junk{index}"), identity("qbfallback"));
    }
    identities.remember("qbnext", identity("qbnext"));
    assert_eq!(identities.cached("qbkeep"), Some(identity("qbkeep")));
    assert_eq!(identities.cached("qbnext"), Some(identity("qbnext")));
    assert_eq!(identities.cached("junk1"), None);
}

#[test]
fn a_full_cache_drops_expired_entries_before_fallback_entries() {
    let identities = payout_identity::PayoutIdentities::new();
    let identity = |payout_address: &str| payout_identity::PayoutIdentity {
        payout_address: payout_address.into(),
        p2mr_program_hex: hash(0xcd),
    };
    let start = Instant::now();
    for index in 2..payout_identity::CACHE_CAPACITY {
        let address = format!("qbold{index}");
        identities.remember_at(&address, identity(&address), start);
    }
    // Past the TTL every address entry has expired, and two refused
    // addresses then fill the cache with fallback entries.
    let later = start + payout_identity::IDENTITY_TTL + Duration::from_secs(1);
    identities.remember_at("junk0", identity("qbfallback"), later);
    identities.remember_at("junk1", identity("qbfallback"), later);
    identities.remember_at("qbnext", identity("qbnext"), later);
    assert_eq!(identities.cached("junk0"), Some(identity("qbfallback")));
    assert_eq!(identities.cached("junk1"), Some(identity("qbfallback")));
    assert_eq!(identities.cached("qbnext"), Some(identity("qbnext")));
    assert_eq!(identities.cached("qbold2"), None);
}

/// #933: an authorization refused by the bound, waiting for a slot or behind
/// another session's validation of its address, counts once under
/// `payout_validation_busy` and is answered exactly as before #933.
#[tokio::test]
async fn a_busy_refusal_is_counted_once_and_answered_as_before() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    assert_eq!(refusals(&f), only_busy(0.));
    // The session writes `StratumError::response` for it unchanged.
    let answer = json!({"id":7,"result":null,"error":[
        20,
        "payout address validation is busy; retry",
        {"reason_id":"backend-rpc-unavailable"}
    ]});
    let slots = hold_slots(&f, MAX_CONCURRENT_VALIDATIONS).await;
    tokio::time::pause();
    let refused = f.coordinator.authorize("qbslots.rig").await.unwrap_err();
    assert_eq!(refused.response(json!(7)), answer);
    assert_eq!(refusals(&f), only_busy(1.));
    drop(slots);

    let flight = f.coordinator.identities.flight("qbflight");
    let held = flight.clone().lock_owned().await;
    let refused = f.coordinator.authorize("qbflight.rig").await.unwrap_err();
    assert_eq!(refused.response(json!(7)), answer);
    assert_eq!(refusals(&f), only_busy(2.));
    drop(held);
    tokio::time::resume();
    assert_eq!(validations(&f), 0);

    // Served once the bound frees, and not counted.
    f.coordinator.authorize("qbflight.rig").await.unwrap();
    assert_eq!(validations(&f), 1);
    assert_eq!(refusals(&f), only_busy(2.));
}

/// #933: a validation keeps its slot until the node has answered
/// `validateaddress`, so the slots bound the node calls in flight. With the
/// other slots held, a second new address waits, without calling the node,
/// until the first one's answer frees the slot.
#[tokio::test]
async fn a_validation_holds_its_slot_until_the_node_answers() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    let slots = hold_slots(&f, MAX_CONCURRENT_VALIDATIONS - 1).await;
    let gate = Arc::new(Gate::default());
    f.node.lock().unwrap().gate = Some(("validateaddress".into(), gate.clone()));
    let first = {
        let coordinator = f.coordinator.clone();
        tokio::spawn(async move { coordinator.authorize("qbfirst.rig").await })
    };
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("the first validation reached the node");
    // Its node call is unanswered and it holds the last slot.
    assert_eq!(f.coordinator.identities.free_slots(), 0);
    assert!(f
        .coordinator
        .identities
        .validation_slot(tokio::time::Instant::now() + Duration::from_millis(100))
        .await
        .is_none());
    let second = {
        let coordinator = f.coordinator.clone();
        tokio::spawn(async move { coordinator.authorize("qbsecond.rig").await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!second.is_finished());
    assert_eq!(
        validations(&f),
        1,
        "a second validation called the node while the first one's call was unanswered"
    );
    gate.release.notify_one();
    assert_eq!(first.await.unwrap().unwrap().payout_address, "qbfirst");
    assert_eq!(second.await.unwrap().unwrap().payout_address, "qbsecond");
    assert_eq!(validations(&f), 2);
    // Both returned their slot.
    assert_eq!(f.coordinator.identities.free_slots(), 1);
    drop(slots);
    assert_eq!(
        f.coordinator.identities.free_slots(),
        MAX_CONCURRENT_VALIDATIONS
    );
    assert_eq!(refusals(&f), only_busy(0.));
}

/// #933: an address the node refuses, with no fallback configured, is
/// answered `unauthorized-worker` as before and is not a busy refusal.
#[tokio::test]
async fn a_refused_address_is_not_counted_as_busy() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    f.node.lock().unwrap().refused = vec!["qbrefused".into()];
    let error = f.coordinator.authorize("qbrefused.rig").await.unwrap_err();
    assert_error(error, "unauthorized-worker", "invalid P2MR payout address");
    assert_eq!(validations(&f), 1);
    assert_eq!(refusals(&f), only_busy(0.));
}

/// The refusal counts the busy-refusal lines reported, one per line, in order.
fn busy_lines(log: &SharedLog) -> Vec<u64> {
    log.text()
        .lines()
        .filter(|line| line.contains(BUSY_LINE))
        .map(|line| {
            assert!(line.contains(" WARN "), "{line}");
            line.split_whitespace()
                .find_map(|field| field.strip_prefix("refused="))
                .unwrap_or_else(|| panic!("no refused count: {line}"))
                .parse()
                .unwrap()
        })
        .collect()
}

/// #933: a storm of busy refusals logs a line at the first, then at most one
/// per `BUSY_REPORT_INTERVAL`, each counting the refusals since the previous
/// line; the ones no line has reported yet are reported once the interval
/// passes, with no later authorization needed, so the lines add up to the
/// counter.
#[tokio::test]
async fn busy_refusals_in_a_burst_log_a_bounded_number_of_lines_that_add_up() {
    const WAVES: usize = 6;
    const SESSIONS: usize = 50;
    assert_eq!(BUSY_REPORT_INTERVAL, Duration::from_secs(10));
    let f = Fixture::new(Duration::from_secs(10)).await;
    let log = SharedLog::default();
    let dispatch = log.dispatch();
    let slots = hold_slots(&f, MAX_CONCURRENT_VALIDATIONS).await;
    tokio::time::pause();
    // Each wave's sessions are refused together, five seconds after they
    // started: at 5, 10, 15, 20, 25 and 30 s.
    for wave in 0..WAVES {
        let sessions = (0..SESSIONS)
            .map(|index| {
                let coordinator = f.coordinator.clone();
                tokio::spawn(
                    async move {
                        coordinator
                            .authorize(&format!("qbwave{wave}x{index}.rig"))
                            .await
                    }
                    .with_subscriber(dispatch.clone()),
                )
            })
            .collect::<Vec<_>>();
        for session in sessions {
            let refused = session.await.unwrap().unwrap_err();
            assert_eq!(refused.message, "payout address validation is busy; retry");
        }
    }
    let total = (WAVES * SESSIONS) as u64;
    assert_eq!(refusals(&f), only_busy(total as f64));
    let first = busy_lines(&log);
    assert_eq!(first[0], 1, "the first refusal is logged at once");
    assert!(first.iter().sum::<u64>() < total, "{first:?}");

    // Nothing else happens; the interval passes.
    tokio::time::sleep(BUSY_REPORT_INTERVAL).await;
    let lines = busy_lines(&log);
    // 300 refusals from 5 to 30 s: one line at 5, 15, 25 and 35 s, whichever
    // of a refusal and the flush reaches a due instant first writing it.
    assert_eq!(lines.len(), 4, "{lines:?}");
    assert_eq!(lines.iter().sum::<u64>(), total, "{lines:?}");
    assert!(
        !log.text().contains("qbwave"),
        "a busy-refusal line named a payout address"
    );
    tokio::time::resume();
    drop(slots);
}

#[test]
fn the_busy_report_logs_at_most_once_per_interval_and_drops_no_refusal() {
    let start = tokio::time::Instant::from_std(std::time::Instant::now());
    let at = |ms: u64| start + Duration::from_millis(ms);
    let mut report = BusyReport::default();
    assert_eq!(report.flush(at(0)), BusyFlush::Done, "nothing to report");
    assert_eq!(report.refused(at(0)), BusyLine::Now(1), "the first logs");
    // The next one starts the flush; the others wait for it.
    assert_eq!(report.refused(at(1)), BusyLine::Flush);
    for ms in 2..1_000 {
        assert_eq!(report.refused(at(ms)), BusyLine::Pending);
    }
    assert_eq!(report.flush(at(1)), BusyFlush::Until(at(10_000)));
    assert_eq!(report.flush(at(10_000)), BusyFlush::Line(999));
    assert_eq!(report.flush(at(10_001)), BusyFlush::Done);
    // A refusal due on its own writes the line for what came before it; the
    // flush still waiting then finds nothing left.
    assert_eq!(report.refused(at(10_500)), BusyLine::Flush);
    assert_eq!(report.refused(at(15_000)), BusyLine::Pending);
    assert_eq!(report.refused(at(20_000)), BusyLine::Now(3));
    assert_eq!(report.flush(at(20_000)), BusyFlush::Done);
    // Refusals after that line are the next flush's, an interval later.
    assert_eq!(report.refused(at(21_000)), BusyLine::Flush);
    assert_eq!(report.flush(at(21_000)), BusyFlush::Until(at(30_000)));
    // A refusal at the flush's wake writes the line first; the flush then
    // waits for the refusals after it, if any.
    assert_eq!(report.refused(at(30_000)), BusyLine::Now(2));
    assert_eq!(report.refused(at(30_001)), BusyLine::Pending);
    assert_eq!(report.flush(at(30_001)), BusyFlush::Until(at(40_000)));
    assert_eq!(report.flush(at(40_000)), BusyFlush::Line(1));
}

/// `qbit_prism_stratum_authorize_failures_total`, every reason in
/// `AuthorizeFailureReason::ALL`'s order, as rendered.
fn authorize_failures(f: &Fixture) -> Vec<f64> {
    let body = f.coordinator.metrics.render();
    AuthorizeFailureReason::ALL
        .iter()
        .map(|reason| {
            let key = format!(
                "qbit_prism_stratum_authorize_failures_total{{reason=\"{}\"}} ",
                reason.as_str()
            );
            body.lines()
                .find_map(|line| line.strip_prefix(&key))
                .unwrap_or_else(|| panic!("no {key}sample"))
                .trim()
                .parse()
                .unwrap()
        })
        .collect()
}

/// The answer a session writes for `error`, as `[code, message, reason_id]`.
fn answered(error: StratumError) -> Value {
    error.response(json!(7))["error"].clone()
}

/// #933: a `validateaddress` call that fails, with an error reply or with no
/// reply before the client's timeout, counts once under `node_unavailable`
/// and is answered exactly as before #933; it is neither a busy refusal nor
/// remembered, so the next attempt asks the node again.
#[tokio::test]
async fn a_node_that_cannot_validate_is_counted_once_and_answered_as_before() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    assert_eq!(authorize_failures(&f), [0., 0., 0.]);
    let unavailable = json!([
        20,
        "payout address validation unavailable",
        {"reason_id":"backend-rpc-unavailable"}
    ]);
    f.node.lock().unwrap().fail = Some("validateaddress".into());
    let error = f.coordinator.authorize("qbdown.rig").await.unwrap_err();
    assert_eq!(answered(error), unavailable);
    assert_eq!(authorize_failures(&f), [1., 0., 0.]);
    assert_eq!(validations(&f), 1);

    // No reply: the gate holds the node's answer past the client's 5 s.
    f.node.lock().unwrap().fail = None;
    let gate = Arc::new(Gate::default());
    f.node.lock().unwrap().gate = Some(("validateaddress".into(), gate.clone()));
    tokio::time::pause();
    let error = f.coordinator.authorize("qbdown.rig").await.unwrap_err();
    tokio::time::resume();
    assert_eq!(answered(error), unavailable);
    assert_eq!(authorize_failures(&f), [2., 0., 0.]);
    assert_eq!(validations(&f), 2);
    assert_eq!(refusals(&f), only_busy(0.));
    // Its slot was returned with the failure.
    assert_eq!(
        f.coordinator.identities.free_slots(),
        MAX_CONCURRENT_VALIDATIONS
    );
}

/// #933: a validation cut short, as by the session's deadline, which drops
/// the authorization mid-call, is never counted by the coordinator: the
/// session counts that one as `session_deadline`, so it counts once.
#[tokio::test]
async fn a_validation_cut_short_is_not_counted_by_the_coordinator() {
    let f = Fixture::new(Duration::from_secs(10)).await;
    let gate = Arc::new(Gate::default());
    f.node.lock().unwrap().gate = Some(("validateaddress".into(), gate.clone()));
    tokio::time::pause();
    let cut =
        tokio::time::timeout(Duration::from_secs(1), f.coordinator.authorize("qbcut.rig")).await;
    tokio::time::resume();
    assert!(cut.is_err(), "the validation finished within the deadline");
    assert_eq!(validations(&f), 1);
    assert_eq!(authorize_failures(&f), [0., 0., 0.]);
    assert_eq!(refusals(&f), only_busy(0.));
    assert_eq!(
        f.coordinator.identities.free_slots(),
        MAX_CONCURRENT_VALIDATIONS
    );
}

/// #933: a node answer the frontend cannot use counts once under
/// `node_answer_invalid`, never `node_unavailable`, and is answered exactly
/// as before #933, the fallback's validation included: a refused address
/// whose fallback's answer is unusable counts once.
#[tokio::test]
async fn an_unusable_node_answer_is_counted_as_node_answer_invalid() {
    let f = Fixture::build(
        Duration::from_secs(10),
        |config| config.username_fallback = Some("qbfallback".into()),
        None,
    )
    .await;
    let answer = |message: &str| json!([20, message, {"reason_id":"backend-rpc-unavailable"}]);
    for (count, validation, message) in [
        (1., json!({}), "invalid address validation response"),
        (
            2.,
            json!({"isvalid":true}),
            "address validation has no payout script",
        ),
        (
            3.,
            json!({"isvalid":true,"scriptPubKey":"zz"}),
            "address validation has an invalid payout script",
        ),
        (
            4.,
            json!({"isvalid":true,"scriptPubKey":"6a"}),
            "address validation has an unrecognized payout script",
        ),
    ] {
        f.node.lock().unwrap().validation = Some(validation);
        let error = f.coordinator.authorize("qbodd.rig").await.unwrap_err();
        assert_eq!(answered(error), answer(message));
        assert_eq!(authorize_failures(&f), [0., count, 0.]);
    }
    f.node.lock().unwrap().refused = vec!["qbrefused".into()];
    let error = f.coordinator.authorize("qbrefused.rig").await.unwrap_err();
    assert_eq!(
        answered(error),
        answer("address validation has an unrecognized payout script")
    );
    assert_eq!(authorize_failures(&f), [0., 5., 0.]);
    assert_eq!(validations(&f), 6, "the refused address, then its fallback");
    assert_eq!(refusals(&f), only_busy(0.));
}

/// The failed-authorization lines reported, in order: each line's `failed`,
/// `node_unavailable`, `node_answer_invalid` and `session_deadline` fields.
fn failure_lines(log: &SharedLog) -> Vec<[u64; 4]> {
    log.text()
        .lines()
        .filter(|line| line.contains(AUTHORIZE_FAILURE_LINE))
        .map(|line| {
            assert!(line.contains(" WARN "), "{line}");
            [
                "failed",
                "node_unavailable",
                "node_answer_invalid",
                "session_deadline",
            ]
            .map(|name| {
                line.split_whitespace()
                    .find_map(|field| field.strip_prefix(&format!("{name}=")))
                    .unwrap_or_else(|| panic!("no {name}: {line}"))
                    .parse()
                    .unwrap()
            })
        })
        .collect()
}

/// #933: with the node down every authorization fails, so the WARN reports
/// them at most once per interval: a line at the first, then the rest, by
/// reason, once the interval has passed with no later failure needed. The
/// lines add up to the counter and name no username or address.
#[tokio::test]
async fn failed_authorizations_in_a_burst_log_a_bounded_number_of_lines_that_add_up() {
    assert_eq!(AUTHORIZE_FAILURE_REPORT_INTERVAL, Duration::from_secs(10));
    let f = Fixture::new(Duration::from_secs(10)).await;
    let log = SharedLog::default();
    let dispatch = log.dispatch();
    let fail = |index: usize| {
        let coordinator = f.coordinator.clone();
        tokio::spawn(
            async move { coordinator.authorize(&format!("qbburst{index}.rig")).await }
                .with_subscriber(dispatch.clone()),
        )
    };
    f.node.lock().unwrap().fail = Some("validateaddress".into());
    for index in 0..20 {
        fail(index).await.unwrap().unwrap_err();
    }
    f.node.lock().unwrap().fail = None;
    f.node.lock().unwrap().validation = Some(json!({"isvalid":true}));
    for index in 20..25 {
        fail(index).await.unwrap().unwrap_err();
    }
    assert_eq!(authorize_failures(&f), [20., 5., 0.]);
    assert_eq!(
        failure_lines(&log),
        [[1, 1, 0, 0]],
        "the first is logged at once"
    );

    // Nothing else happens; the interval passes.
    tokio::time::pause();
    tokio::time::sleep(AUTHORIZE_FAILURE_REPORT_INTERVAL).await;
    tokio::time::resume();
    assert_eq!(failure_lines(&log), [[1, 1, 0, 0], [24, 19, 5, 0]]);
    assert!(
        !log.text().contains("qbburst"),
        "a failed-authorization line named a payout address"
    );
}
