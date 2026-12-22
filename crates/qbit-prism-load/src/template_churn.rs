//! The side report's template-churn block (`--template-changes-per-minute`).
//!
//! A node with a busy mempool changes its block template between polls
//! without a new tip. The server fingerprints the template, so each change a
//! frontend sees makes it advance its generation and send every session new
//! work. This block says what that cost in one phase: how often the node
//! changed its template, how often each frontend republished for it, how
//! many jobs the frontends delivered, how the job table grew, and which tips
//! the phase's tip-to-notify figures belong to.
//!
//! It measures and does not judge: no gate reads it.
//!
//! EP-OBSERVABILITY: every number names its unit, its clock and its counter.
//! A frontend whose scrape failed, or whose server lacks a series, reads
//! unknown with the reason, and so does a total that would need it; a run
//! without churn reads a real zero.

use crate::measure::{self, AckSplit, CounterDelta, JobTableRead, MetricsScrape};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// The flag the block answers for.
pub const FLAG: &str = "--template-changes-per-minute";

/// Where a side report states the rate its node ran with, which is what
/// makes two runs the same workload (`compare::expected_settings`). The
/// block is per phase and the rate is the node's, so every phase states the
/// same one; the first phase is the one every run has.
pub const CONFIGURED_RATE_POINTER: &str =
    "/phases/0/template_churn/node/configured_changes_per_minute";

/// The template changes a node made in a phase's window.
#[derive(Clone, Debug, PartialEq)]
pub enum NodeChanges {
    /// The fake node: the rate it was opened with and the changes its own
    /// schedule placed in the window.
    Fake {
        configured_changes_per_minute: f64,
        changes: u64,
    },
    /// A real node: the harness changes nothing (the flag is refused above
    /// 0), its template is its mempool's, and those changes are not counted.
    Real,
}

/// One frontend's counters over a phase's window.
#[derive(Clone, Debug, PartialEq)]
pub struct FrontendCounters {
    pub instance_id: String,
    /// The increase of `qbit_prism_refresh_seconds_count{trigger="template"}`,
    /// summed over `acquisition`.
    pub template_republications: CounterDelta,
    /// The increase of `qbit_prism_job_delivery_successes_total`.
    pub job_deliveries: CounterDelta,
    /// The same family's increase under every trigger a scrape carried, or
    /// why it is unknown.
    pub refreshes_by_trigger: Result<BTreeMap<String, f64>, String>,
}

/// One frontend's [`FrontendCounters`] from the scrapes that bracket the
/// phase, and each restart inside it.
pub fn frontend_counters(
    before: &MetricsScrape,
    splits: &[&AckSplit],
    after: &MetricsScrape,
    restarts: usize,
) -> FrontendCounters {
    let refreshes = |trigger: &str| {
        measure::counter_delta_across_restarts(
            &format!("{}_count{{trigger=\"{trigger}\"}}", measure::REFRESH_FAMILY),
            |scrape| scrape.churn.refreshes(trigger),
            before,
            splits,
            after,
            restarts,
        )
    };
    let mut scrapes = vec![before, after];
    for split in splits {
        scrapes.push(&split.end_of_previous);
        scrapes.push(&split.start_of_next);
    }
    let triggers: BTreeSet<&str> = scrapes
        .iter()
        .flat_map(|scrape| scrape.churn.refreshes_by_trigger.keys())
        .map(String::as_str)
        .chain([measure::TEMPLATE_TRIGGER])
        .collect();
    let mut by_trigger = Ok(BTreeMap::new());
    for trigger in triggers {
        let delta = refreshes(trigger);
        match (delta.count, &mut by_trigger) {
            (Some(count), Ok(known)) => {
                known.insert(trigger.to_owned(), count);
            }
            (None, Ok(_)) => {
                by_trigger = Err(delta
                    .unavailable_reason
                    .unwrap_or_else(|| "unknown".to_owned()));
            }
            (_, Err(_)) => {}
        }
    }
    FrontendCounters {
        instance_id: after.instance_id.clone(),
        template_republications: refreshes(measure::TEMPLATE_TRIGGER),
        job_deliveries: measure::counter_delta_across_restarts(
            measure::JOB_DELIVERIES_FAMILY,
            |scrape| scrape.churn.deliveries(),
            before,
            splits,
            after,
            restarts,
        ),
        refreshes_by_trigger: by_trigger,
    }
}

/// The frontends' sum, known only when every frontend's is: a total that
/// left a frontend out would read as the pool's and be less than it.
pub fn total<'a>(deltas: impl IntoIterator<Item = (&'a str, &'a CounterDelta)>) -> CounterDelta {
    let mut sum = 0.0;
    let mut unknown = Vec::new();
    let mut frontends = 0;
    for (instance_id, delta) in deltas {
        frontends += 1;
        match delta.count {
            Some(count) => sum += count,
            None => unknown.push(format!(
                "{instance_id}: {}",
                delta.unavailable_reason.as_deref().unwrap_or("unknown")
            )),
        }
    }
    if frontends == 0 {
        return CounterDelta::unknown("no frontend was scraped".to_owned());
    }
    if unknown.is_empty() {
        CounterDelta {
            count: Some(sum),
            unavailable_reason: None,
        }
    } else {
        CounterDelta::unknown(format!(
            "unknown on {} of {frontends} frontend(s), so no total covers them all: {}",
            unknown.len(),
            unknown.join("; ")
        ))
    }
}

/// `count` a minute over `window_seconds`; unknown when the count is, or
/// when the window has no length.
pub fn per_minute(count: Option<f64>, window_seconds: f64) -> Option<f64> {
    count
        .filter(|_| window_seconds > 0.0)
        .map(|count| count * 60.0 / window_seconds)
}

/// One tip minted in a phase, with the delivery figure the run already
/// reports for it, unchanged.
#[derive(Clone, Debug, PartialEq)]
pub struct TipFigure {
    pub tip: String,
    pub height: u64,
    pub delivery: TipDelivery,
}

/// Where the run reports a tip's delivery, and the figure it reports there.
/// The two kinds of tip are measured over different sessions, so each keeps
/// its own figure under its own name.
#[derive(Clone, Debug, PartialEq)]
pub enum TipDelivery {
    /// A tip of `time_to_usable_work.tips` (the warm-up tips), over the
    /// run's own sessions: the slowest session's time to usable work, or why
    /// no figure covers every session.
    AllSessions {
        milliseconds: Option<f64>,
        unavailable_reason: Option<String>,
    },
    /// A churn phase's own tip, of that phase's `tip_delivery.tips`, over
    /// the sessions connected at the tip: the slowest served session, `None`
    /// while any stayed unserved, and the counts it is over.
    ConnectedAtTip {
        last_served_milliseconds: Option<f64>,
        connected_at_tip: u64,
        served: u64,
        left_before_served: u64,
        unserved: u64,
    },
}

/// Where a side report holds the two kinds of figure.
pub const ALL_SESSIONS_REPORTED_IN: &str = "time_to_usable_work.tips";
pub const CONNECTED_AT_TIP_REPORTED_IN: &str = "churn.tip_delivery.tips";

/// The warm-up tips minted in a phase, as `(hash, height)`, each with the
/// figure `time_to_usable_work` (the value of that report key) has for it.
pub fn all_sessions_tip_figures(minted: &[(String, u64)], usable_work: &Value) -> Vec<TipFigure> {
    minted
        .iter()
        .map(|(tip, height)| {
            let reported = usable_work["tips"]
                .as_array()
                .and_then(|tips| tips.iter().find(|entry| entry["tip"] == tip.as_str()));
            TipFigure {
                tip: tip.clone(),
                height: *height,
                delivery: TipDelivery::AllSessions {
                    milliseconds: reported
                        .and_then(|entry| entry["all_sessions_milliseconds"].as_f64()),
                    unavailable_reason: match reported {
                        Some(entry) => entry["all_sessions_unavailable_reason"]
                            .as_str()
                            .map(str::to_owned),
                        None => Some("time_to_usable_work does not list this tip".to_owned()),
                    },
                },
            }
        })
        .collect()
}

/// A churn phase's own tips, each with the figure that phase's tip delivery
/// (the value `churn::tip_delivery_over` returns for it, which is what the
/// report's churn section carries) has for it.
pub fn connected_at_tip_figures(tip_delivery: &Value) -> Vec<TipFigure> {
    tip_delivery["tips"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|entry| {
            let count = |key: &str| entry[key].as_u64().unwrap_or(0);
            TipFigure {
                tip: entry["tip"].as_str().unwrap_or_default().to_owned(),
                height: count("height"),
                delivery: TipDelivery::ConnectedAtTip {
                    last_served_milliseconds: entry["last_served_milliseconds"].as_f64(),
                    connected_at_tip: count("connected_at_tip"),
                    served: count("served"),
                    left_before_served: count("left_before_served"),
                    unserved: count("unserved"),
                },
            }
        })
        .collect()
}

/// What one phase's window measured.
///
/// Two intervals, both on the harness's monotonic clock, because the
/// figures cannot all cover one: the frontends' counters rise between their
/// two scrapes, and the job table is read outside those, before the first
/// and after the last. A scan of a large job table takes time, and the node
/// goes on changing its template through it, so a count or a rate taken
/// over the wider interval would set changes against republications that
/// were never scraped.
#[derive(Clone, Debug, PartialEq)]
pub struct PhaseChurn {
    /// The scrapes' interval: from just before the frontends were scraped
    /// ahead of the phase to just after they were scraped at its end. The
    /// node's changes and the frontends' counters are counted over it, and
    /// every rate is divided by it.
    pub window_seconds: f64,
    /// The job-table reads' interval: from just before the start read was
    /// begun to just after the end read returned. It holds the window and
    /// both scans; only the table's growth is over it.
    pub job_table_reads_seconds: f64,
    pub node: NodeChanges,
    pub frontends: Vec<FrontendCounters>,
    /// The read before the phase's database counters were first read.
    pub job_table_start: JobTableRead,
    /// The read after they were last read.
    pub job_table_end: JobTableRead,
}

/// Every phase's `template_churn` block, in the order the run drove them:
/// each phase with its own tips and the figure the run already reports for
/// each.
///
/// This is the only way to a block, and it takes the whole run, because a
/// phase's block depends on the phase before it: the read just before a
/// phase's start read is the previous phase's end read, and if that one
/// could not publish its statistics, the WAL its scan wrote can be counted
/// in this phase. The run hands over its phases and decides nothing itself.
pub fn reports(phases: &[(&PhaseChurn, &[TipFigure])]) -> Vec<Value> {
    let mut previous: Option<&PhaseChurn> = None;
    phases
        .iter()
        .map(|(phase, tips)| {
            let earlier_read_leak = previous.and_then(|previous| {
                previous
                    .job_table_end
                    .leak_reason("the previous phase's end")
            });
            previous = Some(phase);
            phase.report(earlier_read_leak, tips)
        })
        .collect()
}

/// Which of a phase's `database_counters` the job-table reads are kept out
/// of, and which they are not.
const COUNTERS_KEPT_CLEAN: &str =
    "database_counters.wal.records, .bytes and .full_page_images: the WAL each scan wrote is \
     counted by the scan's own backend, which publishes it before the phase's first counter \
     read (the start read) or after its last (the end read)";
const COUNTERS_NOT_KEPT_CLEAN: &str =
    "database_counters.wal.writes, .syncs and their times, because the WAL writer or a \
     committing backend can write and sync a scan's WAL after the phase began; and \
     database_counters.checkpoints' write and sync times, because a checkpoint during the phase \
     writes the pages a scan dirtied. Between phases a scan also prunes expired job rows that \
     the server or autovacuum would otherwise have pruned inside the next phase, so a phase can \
     show fewer WAL records and full-page images than the same phase run by a harness without \
     these reads";

/// What the harness logs when a read of the job table at a phase boundary
/// failed or could not publish its statistics; empty for a clean read.
/// `which` is `start` or `end`.
pub fn read_warnings(phase: &str, which: &str, read: &JobTableRead) -> Vec<String> {
    let mut warnings = Vec::new();
    if let Err(reason) = &read.reading {
        warnings.push(format!(
            "qbit-prism-load: {phase}: the {which} read of the job table failed, so the phase's \
             template_churn.job_table has no {which} figure and no growth: {reason}"
        ));
    }
    if let Some(reason) = read.leak_reason(&format!("the {which}")) {
        warnings.push(format!(
            "qbit-prism-load: {phase}: {reason}; the affected phase's WAL records, bytes and \
             full-page images cannot be shown free of it and its template_churn block says so"
        ));
    }
    warnings
}

const WINDOW_CLOCK: &str =
    "the harness's monotonic clock, from just before the frontends' /metrics were scraped ahead \
     of the phase to just after they were scraped at its end. The window holds the phase and is \
     a little longer than its duration_seconds. The node's template changes, the frontends' \
     republications and job deliveries, and every per_minute in this block are over it. The job \
     table is read outside it, before and after: see job_table.between_reads";
const JOB_TABLE_READS_CLOCK: &str =
    "the harness's monotonic clock, from just before the start read of the job table was begun \
     to just after the end read returned. It holds window and both scans, so it is longer than \
     window by what the two reads and the database counter reads between them took; the two \
     readings were taken inside it, each at its read_at on the database's clock. Only the \
     table's growth is over this interval: no count and no rate of the node or the frontends is";

fn counter_json(delta: &CounterDelta, window_seconds: f64) -> Value {
    json!({
        "count": delta.count,
        "per_minute": per_minute(delta.count, window_seconds),
        "unavailable_reason": delta.unavailable_reason,
    })
}

impl PhaseChurn {
    /// The frontends' template republications, summed; see [`total`].
    pub fn template_republications(&self) -> CounterDelta {
        total(self.frontends.iter().map(|frontend| {
            (
                frontend.instance_id.as_str(),
                &frontend.template_republications,
            )
        }))
    }

    /// Why this phase's WAL records, bytes and full-page images cannot be
    /// shown free of the job-table reads, or `None` when they can: the read
    /// before the phase (its own start read), or the one before that (the
    /// previous phase's end read, whose reason is `earlier_read_leak`), did
    /// not publish its own statistics, so the WAL its scan wrote may be
    /// counted in this phase. This phase's own end read is the next phase's
    /// concern; [`reports`] carries it there.
    fn counters_leak_reason(&self, earlier_read_leak: Option<String>) -> Option<String> {
        let reasons: Vec<String> = earlier_read_leak
            .into_iter()
            .chain(self.job_table_start.leak_reason("this phase's start"))
            .collect();
        (!reasons.is_empty()).then(|| reasons.join("; "))
    }

    /// The frontends' job deliveries, summed; see [`total`].
    pub fn job_deliveries(&self) -> CounterDelta {
        total(
            self.frontends
                .iter()
                .map(|frontend| (frontend.instance_id.as_str(), &frontend.job_deliveries)),
        )
    }

    /// The phase's `template_churn` block; see [`reports`], its one caller.
    fn report(&self, earlier_read_leak: Option<String>, tips: &[TipFigure]) -> Value {
        let seconds = self.window_seconds;
        let node = match &self.node {
            NodeChanges::Fake {
                configured_changes_per_minute,
                changes,
            } => json!({
                "configured_changes_per_minute": configured_changes_per_minute,
                "configured_source": format!(
                    "{FLAG}, as the fake node was opened with it; 0 is no churn"
                ),
                "changed_field": "coinbasevalue",
                "sats_per_change": crate::node::TEMPLATE_CHANGE_FEE_SATS,
                "template_changes": changes,
                "template_changes_per_minute": per_minute(Some(*changes as f64), seconds),
                "unit": "template changes on an unchanged tip",
                "source": "the fake node's own schedule on its monotonic clock: one change \
                           every 60 / configured_changes_per_minute seconds from the instant \
                           each tip was set, counted where it falls inside the window, whether \
                           or not a frontend polled in time to see it",
                "unavailable_reason": null,
            }),
            NodeChanges::Real => json!({
                // `--node qbitd` refuses the flag above 0, so the harness
                // asked for none; what the node's mempool did is not known.
                "configured_changes_per_minute": 0.0,
                "configured_source": format!(
                    "{FLAG}, which a real node refuses above 0: the harness changed nothing"
                ),
                "template_changes": null,
                "template_changes_per_minute": null,
                "unit": "template changes on an unchanged tip",
                "unavailable_reason": "a real node's template changes are its mempool's, and \
                                       the harness does not count them",
            }),
        };
        let frontends = |pick: fn(&FrontendCounters) -> &CounterDelta, by_trigger: bool| {
            self.frontends
                .iter()
                .map(|frontend| {
                    let mut entry = counter_json(pick(frontend), seconds);
                    entry["instance_id"] = json!(frontend.instance_id);
                    if by_trigger {
                        entry["refreshes_by_trigger"] =
                            json!(frontend.refreshes_by_trigger.as_ref().ok());
                        entry["refreshes_by_trigger_unavailable_reason"] =
                            json!(frontend.refreshes_by_trigger.as_ref().err());
                    }
                    entry
                })
                .collect::<Vec<_>>()
        };
        let growth = match (&self.job_table_start.reading, &self.job_table_end.reading) {
            (Ok(start), Ok(end)) => json!({
                "rows": end.rows - start.rows,
                "total_relation_bytes": end.total_relation_bytes - start.total_relation_bytes,
            }),
            _ => Value::Null,
        };
        let table_reason = [&self.job_table_start, &self.job_table_end]
            .into_iter()
            .find_map(|read| read.reading.as_ref().err());
        let read_json = |read: &JobTableRead| {
            json!({
                "read": read.reading.is_ok(),
                "unavailable_reason": read.reading.as_ref().err(),
                "statistics_published": read.statistics_published.is_ok(),
                "statistics_unpublished_reason": read.statistics_published.as_ref().err(),
            })
        };
        let leak = self.counters_leak_reason(earlier_read_leak);
        json!({
            "definition": "what a template that changes on an unchanged tip cost in this phase; \
                           it measures and does not judge, and no gate reads it",
            "window": {
                "seconds": seconds,
                "unit": "seconds",
                "clock": WINDOW_CLOCK,
            },
            "node": node,
            "server_republications": {
                "counter": format!(
                    "the increase of {}_count{{trigger=\"{}\"}}, summed over acquisition, \
                     between the two /metrics scrapes that bracket the phase on each frontend, \
                     and across each restart inside it",
                    measure::REFRESH_FAMILY,
                    measure::TEMPLATE_TRIGGER
                ),
                "unit": "refreshes that published rebuilt work, each of which sends every \
                         session of that frontend new work",
                "clock": "the server observes a refresh when it publishes; the scrapes are the \
                          window's ends",
                "note": "a frontend sees at most one changed template per poll \
                         (--blockpoll-seconds), so this is at most the polls in the window \
                         however fast the node changes. It is the count the server labels \
                         template, which is not exactly the republications the node's \
                         changes caused, in either direction. It can miss some: the server \
                         names a writer timeline change, a new tip, a payout revision, \
                         changed balances, a reanchor, new shares and a fee change ahead of \
                         template when several inputs changed on one poll, so a changed template that coincided with one \
                         of them is counted under that trigger (refreshes_by_trigger has \
                         them all). It can hold others: the server gives the same label to \
                         a refresh for a template that aged past its maximum age and to one \
                         whose cached window no longer matched the published reference, \
                         which happen without any change by the node. The same run at \
                         --template-changes-per-minute 0 is the control: subtract its count",
                "total": counter_json(&self.template_republications(), seconds),
                "frontends": frontends(|frontend| &frontend.template_republications, true),
            },
            "job_deliveries": {
                "counter": format!(
                    "the increase of {} between the same scrapes",
                    measure::JOB_DELIVERIES_FAMILY
                ),
                "unit": "jobs delivered to sessions for any reason (a first job, a new tip, a \
                         difficulty change, a republication); deliveries, not rows written: \
                         the server exports no count of job rows inserted",
                "total": counter_json(&self.job_deliveries(), seconds),
                "frontends": frontends(|frontend| &frontend.job_deliveries, false),
            },
            "job_table": {
                "source": "count(*) of qbit_prism_jobs and \
                           pg_total_relation_size('qbit_prism_jobs') in one statement before \
                           the window opens and one after it closes; read_at is the database's \
                           clock_timestamp()",
                "between_reads": {
                    "seconds": self.job_table_reads_seconds,
                    "unit": "seconds",
                    "clock": JOB_TABLE_READS_CLOCK,
                },
                "unit": "rows, and bytes of heap, indexes and TOAST",
                "note": "the table at two instants. Growth is rows inserted less rows expired \
                         between them, and deleting rows need not shrink the relation, so \
                         neither is rows written",
                "start": self.job_table_start.reading.as_ref().ok(),
                "end": self.job_table_end.reading.as_ref().ok(),
                "growth": growth,
                "unavailable_reason": table_reason,
                "reads": {
                    "note": "each read is a scan of the table, which can prune expired rows \
                             and write WAL, also when it fails half way. It runs before the \
                             phase's database_counters are first read and after they are last \
                             read, ends its own transaction and publishes its backend's \
                             statistics before it returns (pg_stat_force_next_flush(), \
                             PostgreSQL 15 and later)",
                    "start": read_json(&self.job_table_start),
                    "end": read_json(&self.job_table_end),
                },
                "phase_database_counters": {
                    "kept_clean_of_the_reads": COUNTERS_KEPT_CLEAN,
                    "not_kept_clean_of_the_reads": COUNTERS_NOT_KEPT_CLEAN,
                    "clean_of_job_table_reads": leak.is_none(),
                    "unavailable_reason": leak,
                },
            },
            "tip_to_notify": {
                "source": "every tip minted in this phase, each with the figure the run \
                           already reports for it, unchanged. reported_in says where: a \
                           warm-up tip is in time_to_usable_work.tips, over the run's own \
                           sessions, with all_sessions_milliseconds; a churn phase's own tip \
                           is in that phase's churn section (churn.tip_delivery.tips; in a \
                           soak, soak.churn_phases[].report.tip_delivery.tips), over the \
                           sessions connected at the tip, with last_served_milliseconds and \
                           the counts it is over. The two figures are over different \
                           sessions and are not one series",
                "unit": "milliseconds, client monotonic clock against the node's tip stamp",
                "tips": tips.iter().map(|tip| match &tip.delivery {
                    TipDelivery::AllSessions { milliseconds, unavailable_reason } => json!({
                        "tip": tip.tip,
                        "height": tip.height,
                        "reported_in": ALL_SESSIONS_REPORTED_IN,
                        "all_sessions_milliseconds": milliseconds,
                        "all_sessions_unavailable_reason": unavailable_reason,
                    }),
                    TipDelivery::ConnectedAtTip {
                        last_served_milliseconds,
                        connected_at_tip,
                        served,
                        left_before_served,
                        unserved,
                    } => json!({
                        "tip": tip.tip,
                        "height": tip.height,
                        "reported_in": CONNECTED_AT_TIP_REPORTED_IN,
                        "last_served_milliseconds": last_served_milliseconds,
                        "connected_at_tip": connected_at_tip,
                        "served": served,
                        "left_before_served": left_before_served,
                        "unserved": unserved,
                    }),
                }).collect::<Vec<_>>(),
            },
        })
    }
}
