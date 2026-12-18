//! Payout identities for `mining.authorize` (#823).
//!
//! A username is `address[.worker]` and only the address decides the payout,
//! so a resolved identity is cached by address: a new worker suffix on a
//! known address costs no node RPC. A miss validates the address through the
//! node, one validation per address at a time, so sessions naming the same
//! new address read the first one's result, and at most
//! [`MAX_CONCURRENT_VALIDATIONS`] across the frontend, so authorization cannot
//! fill the node's RPC work queue ahead of templates and block submission.
//! Nothing but authorization waits on these: `getblocktemplate`,
//! `submitblock` and other sessions' share submission never do.
//!
//! An authorization that waits out the bound is refused as busy (#933): each
//! one counts in `qbit_prism_stratum_connection_refusals_total{reason=
//! "payout_validation_busy"}`, and a WARN reports them at most once per
//! [`BUSY_REPORT_INTERVAL`], as the Stratum listener reports failed accepts.
use super::*;
use crate::metrics::{AuthorizeFailureReason, ConnectionRefusalReason};
use std::sync::{Mutex as StdMutex, MutexGuard, Weak};
use tracing::instrument::WithSubscriber;

/// Address validations one frontend runs at once for authorization. The
/// node answers one in about a millisecond, so this still validates
/// thousands of new addresses a second.
pub(super) const MAX_CONCURRENT_VALIDATIONS: usize = 4;
/// How long an authorization waits, for another session's validation of its
/// address and then for a validation slot, before it is refused with a
/// retryable backend error, well inside the session's own deadline
/// (`PRISM_STRATUM_INITIAL_JOB_TIMEOUT_SECONDS`, 30 s by default).
pub(super) const VALIDATION_WAIT: Duration = Duration::from_secs(5);
pub(super) const IDENTITY_TTL: Duration = Duration::from_secs(3600);
pub(super) const CACHE_CAPACITY: usize = 4096;
/// At most one log line about busy refusals per interval, the Stratum
/// listener's interval for failed accepts (`listen::Acceptor`).
pub(super) const BUSY_REPORT_INTERVAL: Duration = Duration::from_secs(10);
/// The busy-refusal log line, one text for every line so they can be found
/// and summed together.
pub(super) const BUSY_LINE: &str = "mining.authorize refused as busy: payout address validation could not start within the wait; refused counts the refusals since the previous line";

/// What an address resolved to: the payout address recorded for its shares
/// (the configured fallback's, for an address the node definitively refused)
/// and the P2MR program paid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PayoutIdentity {
    pub payout_address: String,
    pub p2mr_program_hex: String,
}

pub(super) struct PayoutIdentities {
    cache: StdMutex<HashMap<String, (PayoutIdentity, Instant)>>,
    flights: StdMutex<HashMap<String, Weak<Mutex<()>>>>,
    validations: Semaphore,
    busy: Arc<StdMutex<BusyReport>>,
}

/// The log's account of busy refusals: at most one line per
/// [`BUSY_REPORT_INTERVAL`], each counting the refusals since the previous
/// line, its own included, so the lines add up to every refusal. A refusal
/// writes the line when one is due; otherwise a flush writes it once the
/// interval has passed. The listener's failed accepts wait for its next
/// accept instead, but no later authorization is certain to come, and a
/// slot taken meanwhile does not mean the storm is over.
#[derive(Debug, Default)]
pub(super) struct BusyReport {
    /// When the last line was logged.
    reported_at: Option<tokio::time::Instant>,
    /// Refusals no line has reported yet.
    unreported: u64,
    /// Whether a flush is waiting to report them.
    flushing: bool,
}

/// What a refusal asks of the log.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum BusyLine {
    /// Write a line now for this many refusals, this one included.
    Now(u64),
    /// Not due: start the flush that reports this refusal.
    Flush,
    /// Not due, and a flush already waits to report it.
    Pending,
}

/// What a flush does next.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum BusyFlush {
    /// Write a line for this many refusals; the flush ends.
    Line(u64),
    /// Nothing left to report; the flush ends.
    Done,
    /// Wait until a line is due.
    Until(tokio::time::Instant),
}

impl BusyReport {
    /// One refusal at `now`.
    pub fn refused(&mut self, now: tokio::time::Instant) -> BusyLine {
        self.unreported += 1;
        if self.due(now) {
            BusyLine::Now(self.reported(now))
        } else if std::mem::replace(&mut self.flushing, true) {
            BusyLine::Pending
        } else {
            BusyLine::Flush
        }
    }

    /// The flush's next step at `now`. It ends only when nothing is left
    /// unreported, so every refusal is reported at most one interval after
    /// the line before it.
    pub fn flush(&mut self, now: tokio::time::Instant) -> BusyFlush {
        if self.unreported == 0 {
            self.flushing = false;
            return BusyFlush::Done;
        }
        match self.reported_at.map(|at| at + BUSY_REPORT_INTERVAL) {
            Some(due) if now < due => BusyFlush::Until(due),
            _ => {
                self.flushing = false;
                BusyFlush::Line(self.reported(now))
            }
        }
    }

    fn due(&self, now: tokio::time::Instant) -> bool {
        self.reported_at
            .is_none_or(|at| now.saturating_duration_since(at) >= BUSY_REPORT_INTERVAL)
    }

    fn reported(&mut self, now: tokio::time::Instant) -> u64 {
        self.reported_at = Some(now);
        std::mem::take(&mut self.unreported)
    }
}

fn busy_report(report: &StdMutex<BusyReport>) -> MutexGuard<'_, BusyReport> {
    report.lock().unwrap_or_else(|e| e.into_inner())
}

fn log_busy(refused: u64) {
    tracing::warn!(
        refused,
        validation_slots = MAX_CONCURRENT_VALIDATIONS,
        wait_seconds = VALIDATION_WAIT.as_secs(),
        "{BUSY_LINE}"
    );
}

impl PayoutIdentities {
    pub fn new() -> Self {
        Self {
            cache: StdMutex::new(HashMap::new()),
            flights: StdMutex::new(HashMap::new()),
            validations: Semaphore::new(MAX_CONCURRENT_VALIDATIONS),
            busy: Arc::new(StdMutex::new(BusyReport::default())),
        }
    }

    pub fn cached(&self, address: &str) -> Option<PayoutIdentity> {
        let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache
            .get(address)
            .filter(|(_, at)| at.elapsed() < IDENTITY_TTL)
            .map(|(identity, _)| identity.clone())
    }

    /// Caches a definitive resolution only; a failed validation is never
    /// remembered, so it can neither redirect nor block a later attempt.
    pub fn remember(&self, address: &str, identity: PayoutIdentity) {
        self.remember_at(address, identity, Instant::now());
    }

    /// [`Self::remember`] as of `now`, which tests move forward.
    pub(super) fn remember_at(&self, address: &str, identity: PayoutIdentity, now: Instant) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let age = |at: &Instant| now.saturating_duration_since(*at);
        if cache.len() >= CACHE_CAPACITY {
            // Expired entries go first: `cached` already reads them as misses.
            cache.retain(|_, (_, at)| age(at) < IDENTITY_TTL);
        }
        if cache.len() >= CACHE_CAPACITY {
            // Then the entries that resolved to the configured fallback: any
            // text the node refuses lands there, so a run of it cannot push
            // out the addresses that pay as typed.
            cache.retain(|address, (identity, _)| identity.payout_address == *address);
        }
        if cache.len() >= CACHE_CAPACITY {
            cache.retain(|_, (_, at)| age(at) < Duration::from_secs(300));
            if cache.len() >= CACHE_CAPACITY {
                cache.clear();
            }
        }
        cache.insert(address.to_owned(), (identity, now));
    }

    /// The lock every validation of `address` holds. The registry keeps weak
    /// references and drops dead keys on insertion, so it stays bounded by
    /// the validations in flight.
    pub fn flight(&self, address: &str) -> Arc<Mutex<()>> {
        let mut flights = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(flight) = flights.get(address).and_then(Weak::upgrade) {
            return flight;
        }
        flights.retain(|_, flight| flight.strong_count() > 0);
        let flight = Arc::new(Mutex::new(()));
        flights.insert(address.to_owned(), Arc::downgrade(&flight));
        flight
    }

    /// One of the frontend's validation slots, held for one authorization's
    /// node calls, if one frees before `deadline`.
    pub async fn validation_slot(
        &self,
        deadline: tokio::time::Instant,
    ) -> Option<tokio::sync::SemaphorePermit<'_>> {
        // The semaphore is never closed; a wait that runs out is retryable.
        tokio::time::timeout_at(deadline, self.validations.acquire())
            .await
            .ok()?
            .ok()
    }

    /// The validation slots free now.
    #[cfg(test)]
    pub fn free_slots(&self) -> usize {
        self.validations.available_permits()
    }

    /// Refuse an authorization that waited out [`VALIDATION_WAIT`], behind
    /// another session's validation of its address or for a slot: count it
    /// and log it, rate-limited. Every busy answer is made here, so the
    /// count and the answer are one event; the session answers it unchanged.
    pub fn refuse(&self, metrics: &Metrics) -> StratumError {
        metrics.record_connection_refusal(ConnectionRefusalReason::PayoutValidationBusy);
        let line = busy_report(&self.busy).refused(tokio::time::Instant::now());
        match line {
            BusyLine::Now(refused) => log_busy(refused),
            BusyLine::Flush => {
                let report = self.busy.clone();
                tokio::spawn(
                    async move {
                        loop {
                            let step = busy_report(&report).flush(tokio::time::Instant::now());
                            match step {
                                BusyFlush::Line(refused) => return log_busy(refused),
                                BusyFlush::Done => return,
                                BusyFlush::Until(due) => tokio::time::sleep_until(due).await,
                            }
                        }
                    }
                    .with_current_subscriber(),
                );
            }
            BusyLine::Pending => {}
        }
        busy()
    }
}

/// The answer to an authorization that waited [`VALIDATION_WAIT`]; only
/// [`PayoutIdentities::refuse`] gives it.
fn busy() -> StratumError {
    StratumError::backend("payout address validation is busy; retry")
}

/// The answer to an authorization whose payout address validation did not
/// complete: the node call failed (`NodeUnavailable`) or its answer was
/// unusable (`NodeAnswerInvalid`). It is counted here, so the count and the
/// answer are one event, and answered `message` as before #933's count; the
/// session's own deadline is counted where it passes.
pub(super) fn payout_validation_incomplete(
    metrics: &Metrics,
    reason: AuthorizeFailureReason,
    message: &'static str,
) -> StratumError {
    metrics.record_stratum_authorize_failure(reason);
    StratumError::backend(message)
}
