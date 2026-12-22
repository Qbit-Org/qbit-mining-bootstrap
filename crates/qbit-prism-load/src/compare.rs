//! The A/B release comparison (#511): two builds' interleaved repeats of
//! one preset on one host, summarized against #473's D1 rule.
//!
//! `scripts/prism_load_ab.py` drives the runs and writes a manifest; this
//! module reads the manifest and each run's side report and prints one
//! table per D1 phase (`steady_state`, `burst`) with a row per build, and a
//! verdict: the candidate passes when it meets the rule in every phase the
//! preset gates.
//!
//! A build meets the rule in a phase when every one of its repeats exited 0
//! and, in every repeat, `shortfall == 0`, no valid share was refused, no
//! submit went unanswered, and the client's ACK p99 stayed within the
//! validator limit the run used. #473 defined "met" from the harness's own
//! accounting rather than `achieved >= target`, because a perfect 300 s phase
//! places 149,999 tokens and reads 499.997.
//!
//! EP-OBSERVABILITY: a figure a report does not carry is "n/a" and fails the
//! rule; it is never read as zero. A run whose report names another build's
//! revision is refused outright, never pooled.

use crate::gate::{evaluate, number, passed as gate_passed, phase_figures, Budgets};
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;

pub const MANIFEST_SCHEMA: &str = "qbit.prism.load-ab.v1";

/// The phases #473's D1 rows cover.
pub const D1_PHASES: &[&str] = &["steady_state", "burst"];

/// The reference host's flush cost: `pg_test_fsync`'s one-8 kB-write
/// fdatasync on the filesystem the harness builds its clusters on, as #479
/// STEP 1 recorded it (docs/prism-release-benchmark.md).
pub const REFERENCE_FDATASYNC_USECS: f64 = 288.0;

/// How far a host's flush cost may sit from the reference's, as a factor,
/// and still be read as the same flush class.
pub const REFERENCE_FLUSH_FACTOR: f64 = 2.0;

#[derive(Clone, Debug, Deserialize)]
pub struct Manifest {
    pub schema: String,
    pub preset: ManifestPreset,
    #[serde(default)]
    pub host: Value,
    #[serde(default)]
    pub pg_test_fsync: Value,
    /// The driver's settings; `repeats` is how many runs each build owes.
    #[serde(default)]
    pub settings: Value,
    pub builds: Vec<Build>,
    pub runs: Vec<Run>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ManifestPreset {
    pub name: String,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Build {
    /// `base` or `candidate`.
    pub label: String,
    #[serde(rename = "ref")]
    pub reference: String,
    pub commit: String,
    #[serde(default)]
    pub dropped_legacy_flags: Vec<String>,
    /// The side-report fields this build's harness is too old to write, as
    /// the driver found from its history (`legacy-flags.json`'s
    /// `report_fields`); a report from any other build must carry them.
    #[serde(default)]
    pub predates_report_fields: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Run {
    pub id: String,
    pub build: String,
    pub repeat: u32,
    /// The harness's `--out`, relative to the manifest.
    pub dir: String,
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub ceiling_hit: bool,
    pub load_before: Option<f64>,
    pub load_max: Option<f64>,
    pub mem_available_min_mib: Option<u64>,
}

/// One run with its side report, or the reason it is outside the medians.
#[derive(Clone, Debug)]
pub struct LoadedRun {
    pub run: Run,
    pub report: Option<Value>,
    pub excluded: Option<String>,
}

impl LoadedRun {
    /// The report's phase `name`, when the run has a report that drove it.
    pub fn phase(&self, name: &str) -> Option<&Value> {
        self.report
            .as_ref()?
            .get("phases")?
            .as_array()?
            .iter()
            .find(|phase| phase["name"] == name)
    }
}

pub fn read_manifest(path: &Path) -> Result<Manifest> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let manifest: Manifest =
        serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    ensure!(
        manifest.schema == MANIFEST_SCHEMA,
        "{} has schema {:?}, not {MANIFEST_SCHEMA}",
        path.display(),
        manifest.schema
    );
    for label in ["base", "candidate"] {
        ensure!(
            manifest.builds.iter().filter(|b| b.label == label).count() == 1,
            "the manifest must name exactly one {label} build"
        );
    }
    // A series cut short, or resumed with fewer repeats, is not summarized:
    // a verdict over fewer runs than the series promised could pass a build
    // the missing repeats would fail.
    let counts: Vec<usize> = ["base", "candidate"]
        .iter()
        .map(|label| manifest.runs.iter().filter(|r| r.build == *label).count())
        .collect();
    let owed = manifest.settings["repeats"].as_u64();
    ensure!(
        counts[0] == counts[1] && counts[0] > 0,
        "the series is incomplete: {} base and {} candidate runs",
        counts[0],
        counts[1]
    );
    if let Some(owed) = owed {
        ensure!(
            counts[0] as u64 == owed,
            "the series is incomplete: {} of {owed} repeats per build",
            counts[0]
        );
    }
    for run in &manifest.runs {
        ensure!(
            manifest.builds.iter().any(|b| b.label == run.build),
            "run {} names build {:?}, which the manifest does not list",
            run.id,
            run.build
        );
    }
    Ok(manifest)
}

/// Every run's report, refusing one that names another build's revision.
pub fn load_runs(manifest: &Manifest, base_dir: &Path) -> Result<Vec<LoadedRun>> {
    let mut loaded = Vec::new();
    for run in &manifest.runs {
        let build = manifest
            .builds
            .iter()
            .find(|b| b.label == run.build)
            .context("run of an unlisted build")?;
        // A run that did not exit 0 fails its build whatever its report
        // says, and none of its figures are pooled; the harness's reduced
        // failure report carries no `versions` block, and a run killed at
        // the ceiling may leave a truncated one, so neither is required.
        let failed = if run.ceiling_hit {
            Some("killed at the run ceiling".to_owned())
        } else if run.exit_code != Some(0) {
            Some(format!(
                "exit {}",
                run.exit_code
                    .map_or("not captured".into(), |c| c.to_string())
            ))
        } else {
            None
        };
        let path = base_dir.join(&run.dir).join("load-harness-report.json");
        let report: Option<Value> = match std::fs::read_to_string(&path) {
            Ok(text) => match serde_json::from_str(&text) {
                Ok(report) => Some(report),
                Err(_) if failed.is_some() => None,
                Err(error) => bail!("parsing {}: {error}", path.display()),
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => bail!("reading {}: {error}", path.display()),
        };
        if let Some(report) = &report {
            // Revision evidence is required of every report whose figures
            // count, and a report that names another build is refused
            // either way.
            let revision = report["versions"]["coordinator_revision"].as_str();
            ensure!(
                revision == Some(build.commit.as_str()) || (failed.is_some() && revision.is_none()),
                "run {}: its report names revision {revision:?}, not the {} build's {}; \
                 runs of another build are never pooled",
                run.id,
                build.label,
                build.commit
            );
        }
        let excluded = if failed.is_some() {
            failed
        } else if report.is_none() {
            Some("no side report".to_owned())
        } else if report.as_ref().is_some_and(|r| r["dirty"] == true) {
            Some("built from a dirty tree".to_owned())
        } else {
            None
        };
        loaded.push(LoadedRun {
            run: run.clone(),
            report,
            excluded,
        });
    }
    Ok(loaded)
}

/// The median; for an even count the mean of the middle two, as #473 read
/// a two-run cell.
pub fn median(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let middle = sorted.len() / 2;
    Some(if sorted.len().is_multiple_of(2) {
        (sorted[middle - 1] + sorted[middle]) / 2.0
    } else {
        sorted[middle]
    })
}

fn spread(values: &[f64], target: Option<f64>) -> String {
    match median(values) {
        None => "n/a".into(),
        Some(mid) => {
            let min = values.iter().copied().fold(f64::INFINITY, f64::min);
            let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            format!(
                "{} ({}–{})",
                number(mid, target),
                number(min, target),
                number(max, target)
            )
        }
    }
}

fn per_run(values: &[Option<u64>]) -> String {
    if values.is_empty() {
        return "n/a".into();
    }
    values
        .iter()
        .map(|v| v.map_or("n/a".into(), |n| number(n as f64, None)))
        .collect::<Vec<_>>()
        .join(" / ")
}

/// One build's row for one phase.
#[derive(Clone, Debug)]
pub struct Row {
    pub build: String,
    pub met: bool,
    pub verdict: String,
    pub cells: Vec<String>,
    pub achieved_median: Option<f64>,
    pub ack_p99_median: Option<f64>,
}

pub const COLUMNS: &[&str] = &[
    "build",
    "commit",
    "n (in medians / run)",
    "target /s",
    "achieved /s, median (min–max)",
    "shortfall tokens, per run",
    "valid shares refused, per run",
    "submits unanswered, per run",
    "ACK p50 ms, median",
    "ACK p99 ms, median (min–max)",
    "ACK p99 limit ms",
    "ORDER_LOCK max / mean waiters, median",
    "verdict",
    "runs outside the medians",
];

/// One build's row for `phase`: the D1 rule over every repeat.
pub fn row(build: &Build, runs: &[&LoadedRun], phase: &str) -> Row {
    let total = runs.len();
    let included: Vec<&&LoadedRun> = runs.iter().filter(|r| r.excluded.is_none()).collect();
    let outside: Vec<String> = runs
        .iter()
        .filter_map(|r| {
            r.excluded
                .as_ref()
                .map(|why| format!("{} ({why})", r.run.id))
        })
        .collect();
    let phases: Vec<(&LoadedRun, Option<&Value>)> =
        included.iter().map(|r| (**r, r.phase(phase))).collect();
    let target = phases
        .iter()
        .find_map(|(_, p)| p.and_then(|p| p["target_rate_shares_per_second"].as_f64()));
    let floats = |key: &dyn Fn(&Value) -> Option<f64>| -> Vec<f64> {
        phases.iter().filter_map(|(_, p)| p.and_then(key)).collect()
    };
    let achieved = floats(&|p| p["achieved_rate_shares_per_second"].as_f64());
    let p50 = floats(&|p| p["client_ack_latency"]["p50"].as_f64());
    let p99 = floats(&|p| p["client_ack_latency"]["p99"].as_f64());
    let lock_max = floats(&|p| p["order_lock"]["max_waiters"].as_f64());
    let lock_mean = floats(&|p| p["order_lock"]["mean_waiters"].as_f64());
    let mut shortfall = Vec::new();
    let mut rejected = Vec::new();
    let mut unanswered = Vec::new();
    let mut limits = Vec::new();
    let mut reasons = Vec::new();
    for (run, phase_value) in &phases {
        let report = run.report.as_ref().expect("an included run has a report");
        let Some(phase_value) = phase_value else {
            reasons.push(format!("{}: phase absent", run.run.id));
            shortfall.push(None);
            rejected.push(None);
            unanswered.push(None);
            continue;
        };
        let figures = phase_figures(report, phase_value);
        shortfall.push(figures.shortfall);
        rejected.push(figures.rejected_valid_shares);
        unanswered.push(figures.unanswered);
        let limit = report["validator"]["ack_p99_limit_used_milliseconds"].as_f64();
        limits.extend(limit);
        let run_p99 = phase_value["client_ack_latency"]["p99"].as_f64();
        let id = &run.run.id;
        match figures.shortfall {
            Some(0) => {}
            Some(n) => reasons.push(format!("{id}: shortfall {}", number(n as f64, None))),
            None => reasons.push(format!("{id}: shortfall unreported")),
        }
        match figures.rejected_valid_shares {
            Some(0) => {}
            Some(n) => reasons.push(format!("{id}: {n} valid refused")),
            None => reasons.push(format!("{id}: valid refused unreported")),
        }
        match figures.unanswered {
            Some(0) => {}
            Some(n) => reasons.push(format!("{id}: {n} unanswered")),
            None => reasons.push(format!("{id}: unanswered unreported")),
        }
        match (run_p99, limit) {
            (Some(p), Some(l)) if p <= l => {}
            (Some(p), Some(l)) => reasons.push(format!(
                "{id}: ACK p99 {} ms over {} ms",
                number(p, None),
                number(l, None)
            )),
            _ => reasons.push(format!("{id}: ACK p99 or its limit unreported")),
        }
    }
    if total == 0 {
        reasons.push("no run".into());
    }
    for why in &outside {
        reasons.push(format!("{why} is outside the medians"));
    }
    let met = reasons.is_empty();
    let verdict = if met {
        format!("**met** ({total} of {total})")
    } else {
        format!("**not met**: {}", reasons.join("; "))
    };
    let limit_cell = match (
        limits.iter().copied().reduce(f64::min),
        limits.iter().copied().reduce(f64::max),
    ) {
        (Some(lo), Some(hi)) if lo == hi => number(lo, None),
        (Some(lo), Some(hi)) => format!("{}–{}", number(lo, None), number(hi, None)),
        _ => "n/a".into(),
    };
    let cells = vec![
        format!("{} (`{}`)", build.label, build.reference),
        format!("`{}`", &build.commit[..build.commit.len().min(8)]),
        format!("{} / {total}", included.len()),
        target.map_or("n/a".into(), |t| number(t, None)),
        spread(&achieved, target),
        per_run(&shortfall),
        per_run(&rejected),
        per_run(&unanswered),
        median(&p50).map_or("n/a".into(), |m| number(m, None)),
        spread(&p99, None),
        limit_cell,
        match (median(&lock_max), median(&lock_mean)) {
            (Some(max), Some(mean)) => format!("{} / {mean:.2}", number(max, None)),
            _ => "n/a".into(),
        },
        verdict.clone(),
        if outside.is_empty() {
            "–".into()
        } else {
            outside.join(", ")
        },
    ];
    Row {
        build: build.label.clone(),
        met,
        verdict,
        cells,
        achieved_median: median(&achieved),
        ack_p99_median: median(&p99),
    }
}

/// The comparison: the Markdown and whether the candidate passes.
pub struct Comparison {
    pub markdown: String,
    pub passed: bool,
}

fn host_line(manifest: &Manifest) -> String {
    let host = &manifest.host;
    let text = |key: &str| host[key].as_str().map(str::to_owned);
    let num = |key: &str| host[key].as_f64().map(|n| number(n, None));
    format!(
        "{} · {} vCPU · {} MiB · Linux {}",
        text("hostname").unwrap_or_else(|| "host n/a".into()),
        num("nproc").unwrap_or_else(|| "n/a".into()),
        num("mem_total_mib").unwrap_or_else(|| "n/a".into()),
        text("kernel").unwrap_or_else(|| "n/a".into()),
    )
}

/// The host's `pg_test_fsync` readings and its flush class. `external` is a
/// preset that pins `--database-url`: its durable commits land on the
/// database host's storage, which a probe of this host's disk does not
/// measure, so no flush class applies.
fn flush_lines(manifest: &Manifest, external: bool) -> String {
    let mut out = String::new();
    let mut costs = Vec::new();
    for when in ["before", "after"] {
        let usecs = manifest.pg_test_fsync[when]["fdatasync_usecs_per_op"].as_f64();
        costs.extend(usecs);
        out.push_str(&format!(
            "- `pg_test_fsync` fdatasync, one 8 kB write, {when} the series: {}\n",
            usecs.map_or("not recorded".into(), |u| format!("{} µs", number(u, None)))
        ));
    }
    let reference = REFERENCE_FDATASYNC_USECS;
    let class = if external {
        "not applicable: the preset's external database commits on its own host's storage, \
         which this host's `pg_test_fsync` does not measure, so the series cannot be placed \
         against the reference host"
            .to_owned()
    } else if costs.len() < 2 {
        "a flush reading is missing, so this host cannot be placed against the reference \
         host"
            .to_owned()
    } else if costs.iter().all(|&u| {
        u >= reference / REFERENCE_FLUSH_FACTOR && u <= reference * REFERENCE_FLUSH_FACTOR
    }) {
        format!(
            "within {REFERENCE_FLUSH_FACTOR}× of the reference host's {} µs: the reference \
             flush class",
            number(reference, None)
        )
    } else {
        format!(
            "**outside {REFERENCE_FLUSH_FACTOR}× of the reference host's {} µs**: rates here \
             are not comparable with the reference host's (docs/prism-release-benchmark.md)",
            number(reference, None)
        )
    };
    out.push_str(&format!("- Flush class: {class}\n"));
    out
}

/// Every run held to the preset's own gates, as `qbit-prism-load-gate` holds
/// a nightly run: the D1 table covers only the D1 rule, and a preset may
/// gate more (tip delivery, other phases). One line per build, and whether
/// every one of its runs passed.
fn preset_gate_rows(
    builds: [&Build; 2],
    runs: &[LoadedRun],
    budgets: &Budgets,
    pinned_tips: Option<u64>,
) -> (String, [bool; 2]) {
    let mut out = String::from(
        "\n### The preset's own gates\n\n| build | runs passing | failed checks |\n|---|---|---|\n",
    );
    let mut passed = [true, true];
    for (index, build) in builds.iter().enumerate() {
        let mine: Vec<&LoadedRun> = runs.iter().filter(|r| r.run.build == build.label).collect();
        let mut failures = Vec::new();
        let mut passing = 0;
        for run in &mine {
            let exit_code = if run.run.ceiling_hit {
                None
            } else {
                run.run.exit_code
            };
            let report =
                with_pinned_tip_plan(run.report.clone().unwrap_or(Value::Null), pinned_tips);
            let checks = evaluate(&report, exit_code, budgets);
            if gate_passed(&checks) {
                passing += 1;
            } else {
                failures.extend(
                    checks
                        .iter()
                        .filter(|check| check.pass == Some(false))
                        .map(|check| {
                            format!("{}: {} ({})", run.run.id, check.name, check.observed)
                        }),
                );
            }
        }
        passed[index] = !mine.is_empty() && passing == mine.len();
        out.push_str(&format!(
            "| {} | {passing} / {} | {} |\n",
            build.label,
            mine.len(),
            if failures.is_empty() {
                "–".to_owned()
            } else {
                failures.join("; ").replace('|', "\\|")
            }
        ));
    }
    (out, passed)
}

/// A report from a harness older than `external_tips_planned` (#854), as a
/// base build's is: no phase records the tips it planned, so a tip median
/// would be unmeasured and the base would fail every median-gated preset,
/// hiding a candidate's regression. Its plan is the pinned
/// `--external-tips`, all in `warm_up`, which this comparison already holds
/// every counted run's tip list to (`PINNED_REPORT_COUNTS`). A report with
/// the key on any phase is left as it is: a newer harness that dropped it
/// from one is not an older one.
pub fn with_pinned_tip_plan(mut report: Value, pinned_tips: Option<u64>) -> Value {
    let key = crate::run::EXTERNAL_TIPS_PLANNED;
    let Some(pinned) = pinned_tips else {
        return report;
    };
    let Some(phases) = report.get_mut("phases").and_then(Value::as_array_mut) else {
        return report;
    };
    if phases.iter().any(|phase| phase.get(key).is_some()) {
        return report;
    }
    for phase in phases.iter_mut().filter(|phase| phase.is_object()) {
        let planned = if phase["name"] == "warm_up" {
            pinned
        } else {
            0
        };
        phase[key] = Value::from(planned);
    }
    report
}

/// What a phase was planned to do, as every harness since #271 reports it:
/// every counted run of either build must report the same for each phase,
/// so no build skips the scheduled blocks, the database delay or the
/// restart a phase carries.
pub const PHASE_PLAN_FIELDS: &[&str] = &[
    "in_artifact",
    "database_delay_milliseconds_configured",
    "scheduled_blocks",
    "frontend_restarts",
];

/// How far a phase's measured length may spread across the counted runs of
/// both builds, as a fraction of the shortest: the harness times each phase
/// on the clock, so equal plans differ by milliseconds, while a build that
/// read a pinned duration differently would differ by far more.
pub const DURATION_TOLERANCE: f64 = 0.05;

/// Whether every counted run of either build drove `phase` as one workload:
/// `None` when they did (or none ran it), otherwise why not. A run that
/// left the phase out while another ran it, reported it as not completed,
/// reported no target rate or no length, a second distinct target, or
/// lengths spread past [`DURATION_TOLERANCE`] each fail. A phase reported
/// only for information still has to be the same workload on both sides.
/// `frontends` is the pinned count, which decides the planned restarts.
fn phase_workload(
    runs: &[LoadedRun],
    phase: &str,
    expected: Option<&crate::cli::PhasePlan>,
    frontends: usize,
) -> Option<String> {
    let planned = expected.is_some();
    let counted: Vec<&LoadedRun> = runs.iter().filter(|r| r.excluded.is_none()).collect();
    if !planned && !counted.iter().any(|run| run.phase(phase).is_some()) {
        return None;
    }
    let mut targets: Vec<f64> = Vec::new();
    let mut durations: Vec<f64> = Vec::new();
    let mut plan: Option<(&str, Vec<Value>)> = None;
    for run in counted {
        let id = &run.run.id;
        let Some(value) = run.phase(phase) else {
            return Some(format!(
                "{id} does not report the phase {}",
                if planned {
                    "the preset plans"
                } else {
                    "other runs ran"
                }
            ));
        };
        // A phase an abort cut short says so (`completed: false`, in every
        // harness since #271), and its figures cover only the part that ran.
        // Cut in its last 5% it would still be within the length tolerance,
        // and a run whose exit code missed the abort would still count.
        if value["completed"].as_bool() != Some(true) {
            return Some(format!(
                "**the runs did not drive the pinned workload**: {id} reports `{phase}` as \
                 completed {}, so it ran only part of the phase",
                value["completed"]
            ));
        }
        if let Some(expected) = expected {
            if let Some(why) = off_plan(id, value, expected, frontends) {
                return Some(format!(
                    "**the runs did not drive the pinned workload**: {why}"
                ));
            }
        }
        let Some(target) = value["target_rate_shares_per_second"].as_f64() else {
            return Some(format!("{id} reports no target rate"));
        };
        let Some(duration) = value["duration_seconds"].as_f64() else {
            return Some(format!("{id} reports no phase length"));
        };
        if !targets.contains(&target) {
            targets.push(target);
        }
        durations.push(duration);
        let fields: Vec<Value> = PHASE_PLAN_FIELDS
            .iter()
            .map(|key| value[*key].clone())
            .collect();
        match &plan {
            None => plan = Some((id, fields)),
            Some((first, expected)) => {
                if let Some((key, (a, b))) = PHASE_PLAN_FIELDS
                    .iter()
                    .zip(expected.iter().zip(&fields))
                    .find(|(_, (a, b))| !same_json(a, b))
                {
                    return Some(format!(
                        "**the runs did not drive one workload**: `{key}` is {a} in {first} and \
                         {b} in {id}"
                    ));
                }
            }
        }
    }
    if targets.len() > 1 {
        return Some(format!(
            "**the runs did not drive one workload**: target rates {}",
            targets
                .iter()
                .map(|t| number(*t, None))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    let shortest = durations.iter().copied().fold(f64::INFINITY, f64::min);
    let longest = durations.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if !(shortest > 0.0 && longest <= shortest * (1.0 + DURATION_TOLERANCE)) {
        return Some(format!(
            "**the runs did not drive one workload**: phase lengths {}–{} s",
            number(shortest, None),
            number(longest, None)
        ));
    }
    None
}

/// Preset flags whose effect the side report states, and where: a counted
/// run must report the pinned value (every harness since #271 writes these).
pub const PINNED_REPORT_FIELDS: &[(&str, &str)] = &[
    ("--frontends", "/topology/frontends"),
    ("--sessions", "/topology/sessions"),
    (
        "--max-outstanding-per-session",
        "/topology/max_outstanding_per_session",
    ),
    ("--plan", "/topology/plan"),
    ("--window-shares", "/window/requested_window_shares"),
    ("--window-shares", "/window/computed_window_shares"),
    ("--replication", "/database/replication/declared"),
    ("--seed-share-bytes", "/window/seed/target_share_bytes"),
    (
        "--ack-p99-limit-ms",
        "/validator/ack_p99_limit_used_milliseconds",
    ),
    (
        "--forecast-peak-shares-per-second",
        "/validator/forecast_used",
    ),
];

/// The PostgreSQL settings a durable commit needs, as `database.durability`
/// reports them: every one must read `on`.
const DURABILITY_SETTINGS: [&str; 3] = ["fsync", "full_page_writes", "synchronous_commit"];

/// How far a counted run's seeded shares may sit, on average, from the
/// pinned `--seed-share-bytes`, as a fraction of it: the seed plan pads its
/// first share to the target exactly, and later shares' ids run a few digits
/// longer, while a plan that stopped padding would sit far below it.
pub const SEED_SHARE_BYTES_TOLERANCE: f64 = 0.05;

/// Measured facts of the workload every counted run of both builds must
/// report alike, where the preset fixes them only through the harness: the
/// payout window's length as the database held it at the start (in every
/// harness since #271). A build that seeded a smaller ledger shows here even
/// when it echoes the pinned `--window-shares`.
pub const AGREED_REPORT_FIELDS: &[(&str, &str)] =
    &[("--window-shares", "/window/ledger_window_shares_at_start")];

/// Preset flags that set how many entries a report list holds, the list, and
/// the key that names each entry: a counted run must report exactly the
/// pinned count, each entry naming a distinct one (every harness since #271
/// lists its external tips by hash).
pub const PINNED_REPORT_COUNTS: &[(&str, &str, &str)] =
    &[("--external-tips", "/time_to_usable_work/tips", "tip")];

/// How many distinct values of `key` the entries name, or `None` when an
/// entry names none. A list padded with one entry repeated holds the planned
/// number of entries but drove fewer, so an entry counts once, by its name.
pub fn distinct_named<'a>(
    entries: impl IntoIterator<Item = &'a Value>,
    key: &str,
) -> Option<usize> {
    let mut names = std::collections::BTreeSet::new();
    for entry in entries {
        names.insert(entry[key].as_str()?);
    }
    Some(names.len())
}

/// Why a counted run's list at `pointer` does not hold `flag`'s pinned
/// number of entries, each naming a distinct `key`, or `None` when every one
/// does.
fn pinned_count_mismatch(
    runs: &[LoadedRun],
    flag: &str,
    pointer: &str,
    key: &str,
    pinned: Option<&Value>,
) -> Option<String> {
    let wanted = pinned.and_then(Value::as_u64)?;
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        let list = run
            .report
            .as_ref()
            .and_then(|r| r.pointer(pointer))
            .and_then(Value::as_array);
        match list.map(|list| (list.len(), distinct_named(list, key))) {
            Some((count, Some(distinct))) if count as u64 == wanted && distinct == count => {}
            Some((count, distinct)) => {
                return Some(format!(
                    "**the runs did not drive the pinned workload**: {} reports {count} entries \
                     at `{pointer}`{}, not the pinned `{flag}` {wanted}",
                    run.run.id,
                    match distinct {
                        Some(distinct) if distinct == count => String::new(),
                        Some(distinct) => format!(" naming {distinct} distinct `{key}`"),
                        None => format!(", one naming no `{key}`"),
                    }
                ))
            }
            None => {
                return Some(format!(
                    "{} does not report `{pointer}`, so its `{flag}` cannot be checked",
                    run.run.id
                ))
            }
        }
    }
    None
}

/// Preset flags the harness passes to every frontend as a server setting,
/// and the variable: each frontend of each counted run must have been
/// launched with the pinned value (every harness since #271 records its
/// frontends' environment).
pub const PINNED_FRONTEND_ENV: &[(&str, &str)] = &[
    ("--runtime-workers", "PRISM_RUNTIME_WORKERS"),
    ("--db-max-connections", "PRISM_DATABASE_MAX_CONNECTIONS"),
    (
        "--share-commit-timeout-seconds",
        "PRISM_SHARE_COMMIT_TIMEOUT_SECONDS",
    ),
    ("--blockpoll-seconds", "PRISM_BLOCKPOLL_SECONDS"),
    (
        "--stratum-max-pending-initial-jobs",
        "PRISM_STRATUM_MAX_PENDING_INITIAL_JOBS",
    ),
];

/// The churn flags: the `churn.parameters` block echoes them all.
const CHURN_FLAGS: &[&str] = &[
    "--churn-seconds",
    "--churn-tips",
    "--rental-bursts",
    "--rental-burst-window-seconds",
    "--rental-burst-interval-seconds",
    "--rental-lifetime",
    "--rental-hashrate",
    "--reconnect-storms",
    "--storm-interval-seconds",
    "--storm-reconnect-seconds",
    "--seed",
];

/// One report field a pinned realism or churn setting decides: the flags
/// behind it, where the report states it, and what it must read.
pub struct ExpectedSetting {
    pub flags: Vec<&'static str>,
    pub pointer: &'static str,
    pub value: Value,
}

/// The preset's flags as this harness parses them.
fn preset_args(pinned: &BTreeMap<String, Value>) -> Result<crate::cli::Args> {
    use clap::Parser;
    let words = crate::preset::argv_of("preset", pinned)?;
    let args = crate::cli::Args::try_parse_from(
        std::iter::once("qbit-prism-load".to_owned()).chain(words),
    )
    .context("parsing the preset's flags")?;
    // The harness's own entry checks (topology, rates, intervals,
    // replication, cadence), so a preset it would refuse is refused here.
    args.validate()
        .context("the harness would refuse the preset's flags")?;
    Ok(args)
}

/// The phases the preset plans, by this harness's own planner: every
/// counted run must report each of them, whatever the other runs did.
pub fn expected_phases(pinned: &BTreeMap<String, Value>) -> Result<Vec<crate::cli::PhasePlan>> {
    crate::cli::phases(&preset_args(pinned)?)
}

/// Why a counted run's report of `phase` does not match the preset's plan
/// for it, or `None` when it does: the target rate and whether the phase is
/// in the artifact exactly, the configured database delay (seen to be paid)
/// and the frontend restarts exactly (with `frontends` running), and the
/// length within [`DURATION_TOLERANCE`] of the planned seconds.
/// [`phase_workload`] has already held every reported phase to completion.
fn off_plan(
    id: &str,
    reported: &Value,
    plan: &crate::cli::PhasePlan,
    frontends: usize,
) -> Option<String> {
    let name = &plan.name;
    let Some(target) = reported["target_rate_shares_per_second"].as_f64() else {
        return Some(format!("{id} reports no target rate for `{name}`"));
    };
    if target != plan.rate {
        return Some(format!(
            "{id} ran `{name}` at {} shares/s, not the planned {}",
            number(target, None),
            number(plan.rate, None)
        ));
    }
    let seconds = plan.seconds as f64;
    let Some(duration) = reported["duration_seconds"].as_f64() else {
        return Some(format!("{id} reports no length for `{name}`"));
    };
    if (duration - seconds).abs() > seconds * DURATION_TOLERANCE {
        return Some(format!(
            "{id} ran `{name}` for {} s, not the planned {} s",
            number(duration, None),
            number(seconds, None)
        ));
    }
    if reported["in_artifact"].as_bool() != Some(plan.in_artifact) {
        return Some(format!(
            "{id} reports `{name}` with in_artifact {}, not the planned {}",
            reported["in_artifact"], plan.in_artifact
        ));
    }
    let delay = reported["database_delay_milliseconds_configured"].as_u64();
    if delay != Some(plan.database_delay_ms) {
        return Some(format!(
            "{id} ran `{name}` with a {} ms database delay, not the planned {} ms",
            delay.map_or("unreported".into(), |d| d.to_string()),
            plan.database_delay_ms
        ));
    }
    // A delayed phase's delay was seen to be paid before the phase, as the
    // harness itself requires (`run::check_delay_observed`, in every harness
    // since #271): a report that only states the configured delay proves
    // nothing about the database the phase ran against.
    if plan.database_delay_ms > 0 {
        let observed = reported["database_delay_observed_select1_median_milliseconds"].as_f64();
        match observed
            .map(|median| crate::run::check_delay_observed(plan.database_delay_ms, median))
        {
            Some(Ok(())) => {}
            Some(Err(error)) => {
                return Some(format!(
                    "{id} ran `{name}` without paying its delay: {error:#}"
                ))
            }
            None => {
                return Some(format!(
                    "{id} reports no observed database delay for `{name}`"
                ))
            }
        }
    }
    // A run that skipped the drained restart or the mid-flight kill ran an
    // easier phase, whatever the other runs did.
    let restarts = reported["frontend_restarts"].as_u64();
    let planned = plan.frontend_restarts(frontends);
    if restarts != Some(planned) {
        return Some(format!(
            "{id} restarted a frontend {} times in `{name}`, not the planned {planned}",
            restarts.map_or("an unreported number of".into(), |n| n.to_string())
        ));
    }
    None
}

/// What each realism and churn setting the preset pins must read as in a
/// side report, rendered by this harness's own parsers from the preset, so
/// a build that parsed a pinned value differently shows it.
pub fn expected_settings(pinned: &BTreeMap<String, Value>) -> Result<Vec<ExpectedSetting>> {
    let args = preset_args(pinned)?;
    let population = args.population_spec()?;
    let churn = args.churn_spec()?;
    let one = |flag: &'static str, pointer: &'static str, value: Value| ExpectedSetting {
        flags: vec![flag],
        pointer,
        value,
    };
    let mut expected = vec![
        one(
            "--arrival",
            "/arrival",
            Value::from(args.arrival()?.render()),
        ),
        one(
            "--recipients",
            "/population/recipients_flag",
            serde_json::json!(args.recipients),
        ),
        one(
            "--recipient-weights",
            "/population/recipient_weights",
            Value::from(population.weights.render()),
        ),
        one(
            "--session-hashrate-sigma",
            "/population/session_hashrate_sigma",
            serde_json::json!(population.hashrate_sigma),
        ),
        one(
            "--session-difficulty",
            "/population/session_difficulty",
            Value::from(population.difficulty.render()),
        ),
        one("--seed", "/population/seed", serde_json::json!(args.seed)),
        one(
            "--template-bits",
            "/node/template_bits",
            Value::from(format!("{:08x}", args.template_bits()?)),
        ),
        one(
            "--retarget-bits",
            "/node/retarget_bits",
            Value::from(args.retarget_bits),
        ),
        // The rate the fake node was opened with, as each phase's
        // `template_churn` block states it: a run whose template changed on
        // an unchanged tip republished work the other did not, so the two
        // are never one workload.
        one(
            crate::template_churn::FLAG,
            crate::template_churn::CONFIGURED_RATE_POINTER,
            serde_json::json!(args.template_churn()?.changes_per_minute()),
        ),
        one(
            "--background-shares-per-second",
            "/node/background_shares_per_second",
            serde_json::json!(args.background_shares_per_second),
        ),
        one(
            "--pool-fee-bps",
            "/topology/pool_fee_bps",
            serde_json::json!(args.pool_fee_bps),
        ),
        one(
            "--mid-flight-kill",
            "/mid_flight_kill/ran",
            Value::Bool(args.mid_flight_kill),
        ),
    ];
    expected.push(if args.cadence()?.is_dense() {
        ExpectedSetting {
            flags: vec!["--cadence", "--cadence-gaps"],
            pointer: "/dense_cadence/gap_pattern_seconds",
            value: serde_json::json!(args.cadence_gaps()?),
        }
    } else {
        ExpectedSetting {
            flags: vec!["--cadence"],
            pointer: "/dense_cadence/ran",
            value: Value::Bool(false),
        }
    });
    if churn.is_on() {
        // The seeded plan the churn phase drives: rentals, bursts, storms
        // and tips, as `churn.plan` states it.
        expected.push(ExpectedSetting {
            flags: CHURN_FLAGS.to_vec(),
            pointer: "/churn/plan",
            value: churn.plan().summary(),
        });
    }
    expected.push(if churn.is_on() {
        ExpectedSetting {
            flags: CHURN_FLAGS.to_vec(),
            pointer: "/churn/parameters",
            value: serde_json::json!({
                "seconds": churn.seconds,
                "tips": churn.tips,
                "rental_bursts": churn.bursts.render(),
                "rental_burst_window_seconds": churn.burst_window_seconds,
                "rental_burst_interval_seconds": churn.burst_interval_seconds,
                "rental_lifetime": churn.lifetime.render(),
                "rental_hashrate": churn.rental_hashrate,
                "reconnect_storms": churn.storms,
                "storm_interval_seconds": churn.storm_interval_seconds,
                "storm_reconnect_seconds": churn.storm_reconnect_seconds,
                "seed": churn.seed,
            }),
        }
    } else {
        ExpectedSetting {
            flags: CHURN_FLAGS.to_vec(),
            pointer: "/churn/ran",
            value: Value::Bool(false),
        }
    });
    Ok(expected)
}

/// Whether `run`'s build ran without `flag`: its harness predates the flag,
/// and the driver left it off only because `legacy-flags.json` showed the
/// build ran the pinned value anyway.
fn predates(manifest: &Manifest, run: &LoadedRun, flag: &str) -> bool {
    manifest
        .builds
        .iter()
        .find(|b| b.label == run.run.build)
        .is_some_and(|b| b.dropped_legacy_flags.iter().any(|f| f == flag))
}

/// The flags that decide the generated population: a build whose harness
/// predates any of them drew no population to compare.
const POPULATION_FLAGS: &[&str] = &[
    "--recipients",
    "--recipient-weights",
    "--session-hashrate-sigma",
    "--session-difficulty",
    "--seed",
];

/// How far a figure of the generated population may sit from this
/// harness's, as a fraction of it: the same seed and spec draw the same
/// sessions, so only float summation order could move one.
pub const POPULATION_TOLERANCE: f64 = 1e-9;

/// The generated population's figures a side report states, drawn by this
/// harness's own generator from the preset (`Population::build`; none of
/// these reads the payout address): each session's difficulty multiplier,
/// hashrate and offer weight, as `population_report` summarizes them, the
/// mean offered multiplier, and the sessions' and seeded window's fan-out
/// over the recipients. A build that echoes the pinned distribution but
/// draws another shows it here.
pub fn expected_population(pinned: &BTreeMap<String, Value>) -> Result<Vec<(&'static str, f64)>> {
    let args = preset_args(pinned)?;
    let population = crate::realism::Population::build(&args.population_spec()?, "")?;
    let summary = |values: Vec<f64>| crate::measure::summarize(values, "ratio", "");
    let multipliers = summary(
        population
            .sessions
            .iter()
            .map(|s| s.difficulty_multiplier)
            .collect(),
    );
    let hashrates = summary(population.sessions.iter().map(|s| s.hashrate).collect());
    let offers = summary(population.sessions.iter().map(|s| s.offer_weight).collect());
    let mut expected = vec![(
        "/population/mean_offered_difficulty_multiplier",
        population.mean_offered_multiplier(),
    )];
    for (pointers, figures) in [
        (
            [
                "/population/session_difficulty_multiplier/min",
                "/population/session_difficulty_multiplier/max",
                "/population/session_difficulty_multiplier/mean",
            ],
            multipliers,
        ),
        (
            [
                "/population/session_hashrate/min",
                "/population/session_hashrate/max",
                "/population/session_hashrate/mean",
            ],
            hashrates,
        ),
        (
            [
                "/population/offer_weight/min",
                "/population/offer_weight/max",
                "/population/offer_weight/mean",
            ],
            offers,
        ),
    ] {
        for (pointer, value) in pointers
            .into_iter()
            .zip([figures.min, figures.max, figures.mean])
        {
            expected.push((pointer, value.context("a population has sessions")?));
        }
    }
    // How the sessions and the seeded window's shares fan out over the
    // recipients, as `population_report` concentrates them: the sessions
    // by recipient, and the window as `window_assignments` draws it for
    // the preset's seeded rows (none for a single-address population).
    let recipients = population.addresses.len();
    let mut sessions = vec![0f64; recipients];
    for session in &population.sessions {
        sessions[session.recipient] += 1.0;
    }
    let window = population
        .window_assignments(args.seed_share_count())
        .map(|assignments| {
            let mut counts = vec![0f64; recipients];
            for recipient in assignments {
                counts[recipient as usize] += 1.0;
            }
            counts
        });
    for (pointers, counts) in [
        (
            [
                "/population/sessions_per_recipient_concentration/count",
                "/population/sessions_per_recipient_concentration/nonzero",
                "/population/sessions_per_recipient_concentration/total",
                "/population/sessions_per_recipient_concentration/top1_share",
                "/population/sessions_per_recipient_concentration/top10_share",
                "/population/sessions_per_recipient_concentration/gini",
            ],
            Some(sessions),
        ),
        (
            [
                "/population/window_shares_per_recipient_concentration/count",
                "/population/window_shares_per_recipient_concentration/nonzero",
                "/population/window_shares_per_recipient_concentration/total",
                "/population/window_shares_per_recipient_concentration/top1_share",
                "/population/window_shares_per_recipient_concentration/top10_share",
                "/population/window_shares_per_recipient_concentration/gini",
            ],
            window,
        ),
    ] {
        let Some(counts) = counts else {
            continue;
        };
        let figures = crate::realism::concentration(&counts);
        for pointer in pointers {
            let key = pointer.rsplit('/').next().expect("a pointer has a key");
            expected.push((
                pointer,
                figures[key]
                    .as_f64()
                    .with_context(|| format!("the drawn population has no {key}"))?,
            ));
        }
    }
    Ok(expected)
}

/// How far a phase's reported offered-rate CV may sit from the one its
/// seeded arrival clock mints, beyond [`ExpectedArrival::tolerance`]'s
/// allowance for the tick: a smooth schedule where a bursty one was pinned
/// sits a whole CV away.
pub const ARRIVAL_CV_TOLERANCE: f64 = 0.05;

/// A planned phase's offers as its seeded arrival clock mints them: the
/// count due in each whole second, their CV over 1 s and 60 s windows
/// (`None` where fewer than two windows fit), and whether the scheduler
/// places them by the sessions' share rates.
pub struct ExpectedArrival {
    pub phase: String,
    pub rate: f64,
    pub offers: Vec<u64>,
    pub cv_1s: Option<f64>,
    pub cv_60s: Option<f64>,
    pub weighted: bool,
}

impl ExpectedArrival {
    /// How far a reported CV over `window` seconds may sit from this one:
    /// the scheduler counts tokens on a 1 ms tick, so a window's count can
    /// gain or lose a token at either boundary, which at a low rate is a
    /// visible share of it.
    pub fn tolerance(&self, window: u64) -> f64 {
        ARRIVAL_CV_TOLERANCE + 2.0 / (self.rate * window as f64).max(1.0)
    }

    /// The first second at whose end a reported per-second trace has left
    /// the clock's, or `None`. The scheduler mints every token due by its
    /// tick and counts it in the second it mints it, so the offers counted
    /// by the end of a second are never more than the clock had due by
    /// then; they fall short only by what a late tick had not yet minted,
    /// allowed here up to half that second's offers (a stall of half a
    /// second). A trace reordered within a window sums the same and has the
    /// same CVs, but runs ahead of the clock or lags it by a burst.
    pub fn trace_departure(&self, reported: &[u64]) -> Option<usize> {
        let seconds = self.offers.len().max(reported.len());
        let (mut due, mut offered) = (0u64, 0u64);
        (0..seconds).find(|&second| {
            let expected = self.offers.get(second).copied().unwrap_or(0);
            due += expected;
            offered += reported.get(second).copied().unwrap_or(0);
            offered > due + 1 || offered + 2 + expected / 2 < due
        })
    }
}

/// Each planned phase's offers as the preset's seeded arrival clock mints
/// them (the harness's own `Arrival::clock` and `windowed_cv`): the tokens
/// due by the end of each whole second, as the scheduler counts them, and
/// their placement.
pub fn expected_arrival(pinned: &BTreeMap<String, Value>) -> Result<Vec<ExpectedArrival>> {
    let args = preset_args(pinned)?;
    let arrival = args.arrival()?;
    // The scheduler weights placement when the drawn sessions offer at
    // different rates (`OfferPicker::new`), in every phase of a run.
    let weighted =
        !crate::realism::Population::build(&args.population_spec()?, "")?.uniform_offers();
    crate::cli::phases(&args)?
        .into_iter()
        .map(|plan| {
            let clock = arrival.clock(args.seed, &plan.name, plan.seconds);
            let due = |second: u64| (clock.elapsed(second as f64) * plan.rate).floor() as u64;
            let offers: Vec<u64> = (0..plan.seconds)
                .map(|second| due(second + 1).saturating_sub(due(second)))
                .collect();
            Ok(ExpectedArrival {
                phase: plan.name,
                rate: plan.rate,
                cv_1s: crate::realism::windowed_cv(&offers, 1),
                cv_60s: crate::realism::windowed_cv(&offers, 60),
                offers,
                weighted,
            })
        })
        .collect()
}

/// Why a counted run's churn phase did not carry out the preset's plan, or
/// `None` when every one did: every planned rental spawned and every one
/// planned to leave in the phase departed (a departure is recorded at its
/// planned time whatever a storm did to the rental first), every planned
/// storm dropped its sessions, and every planned churn tip was delivered
/// (`churn.realised` and `churn.tip_delivery`). A plan is only a promise;
/// the latency gates alone would pass on one rental and one tip.
fn churn_unrealised(
    manifest: &Manifest,
    runs: &[LoadedRun],
    pinned: &BTreeMap<String, Value>,
) -> Result<Option<String>> {
    let spec = preset_args(pinned)?.churn_spec()?;
    if !spec.is_on() {
        return Ok(None);
    }
    let plan = spec.plan();
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        if predates(manifest, run, "--churn-seconds") {
            continue;
        }
        let churn = run.report.as_ref().map(|r| &r["churn"]);
        let count = |pointer: &str| {
            churn
                .and_then(|c| c.pointer(pointer))
                .and_then(|v| v.as_u64().or_else(|| v.as_array().map(|a| a.len() as u64)))
        };
        // Each churn tip counts once, by its hash: a list padded with one tip
        // repeated holds the plan's length but delivered fewer.
        let tip_list = churn
            .and_then(|c| c.pointer("/tip_delivery/tips"))
            .and_then(Value::as_array);
        if tip_list.is_some_and(|tips| distinct_named(tips, "tip").is_none()) {
            return Ok(Some(format!(
                "**the runs did not drive the pinned workload**: {} reports a churn tip \
                 delivered without its `tip`, so its tips cannot be told apart",
                run.run.id
            )));
        }
        let tips = tip_list
            .and_then(|tips| distinct_named(tips, "tip"))
            .map(|n| n as u64);
        for (what, realised, planned) in [
            (
                "rentals spawned",
                count("/realised/rentals_spawned"),
                plan.rentals.len(),
            ),
            (
                "rentals departed",
                count("/realised/rentals_departed"),
                plan.rentals
                    .iter()
                    .filter(|r| r.depart_at.is_some())
                    .count(),
            ),
            ("storms", count("/realised/storms"), plan.storms.len()),
            ("distinct churn tips delivered", tips, plan.tips.len()),
        ] {
            if realised != Some(planned as u64) {
                return Ok(Some(format!(
                    "**the runs did not drive the pinned workload**: {} reports {} {what}, \
                     not the {planned} the preset's churn plan holds",
                    run.run.id,
                    realised.map_or("no count of".into(), |n| n.to_string())
                )));
            }
        }
        // The stormed sessions came back. Every churn close of a connected
        // session (`abrupt_closes`) is a storm drop, owed a reconnect, or a
        // rental's departure, owed none; a stormed rental whose departure
        // comes before its reconnect departs while disconnected and closes
        // nothing more. So the reconnects owed are exactly the churn closes
        // less the departures, however the storms and departures overlap
        // (all three counts are in every harness with a churn phase).
        let closes = count("/realised/abrupt_closes");
        let departed = count("/realised/rentals_departed");
        let reconnected = count("/realised/reconnects_completed");
        let owed = closes.zip(departed).map(|(c, d)| c.saturating_sub(d));
        if !reconnected.zip(owed).is_some_and(|(n, owed)| n >= owed) {
            let figure =
                |n: Option<u64>| n.map_or("an unreported number of".into(), |n| n.to_string());
            return Ok(Some(format!(
                "**the runs did not drive the pinned workload**: {} completed {} reconnects, \
                 short of the {} its {} churn closes owe once {} departing rentals are set aside",
                run.run.id,
                figure(reconnected),
                figure(owed),
                figure(closes),
                figure(departed)
            )));
        }
        // Each storm dropped what its fraction of the sessions then connected
        // asks for (`round(fraction * connected)`, as the driver computes
        // it), and dropped someone: a storm record that dropped no session
        // disrupted nothing.
        let storms = churn
            .and_then(|c| c.pointer("/realised/storms"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for (index, (storm, planned)) in storms.iter().zip(&plan.storms).enumerate() {
            let fraction = storm["fraction"].as_f64();
            let connected = storm["connected"].as_u64();
            let dropped = storm["dropped"].as_u64();
            let expected = connected.map(|c| ((planned.fraction * c as f64).round() as u64).min(c));
            if fraction != Some(planned.fraction)
                || dropped.is_none()
                || dropped != expected
                || dropped == Some(0)
            {
                return Ok(Some(format!(
                    "**the runs did not drive the pinned workload**: {} storm {index} dropped \
                     {} of {} connected sessions at fraction {}, not the plan's {} of them",
                    run.run.id,
                    dropped.map_or("an unreported number".into(), |d| d.to_string()),
                    connected.map_or("an unreported number of".into(), |c| c.to_string()),
                    fraction.map_or("unreported".into(), |f| f.to_string()),
                    planned.fraction
                )));
            }
        }
    }
    Ok(None)
}

/// JSON equality with numbers compared as numbers, at any depth.
pub fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        // Integers exactly (a seed above 2^53 has neighbours an f64 cannot
        // tell apart); a mixed or fractional pair as numbers (0 == 0.0).
        (Value::Number(x), Value::Number(y)) => {
            if let (Some(p), Some(q)) = (x.as_u64(), y.as_u64()) {
                p == q
            } else if let (Some(p), Some(q)) = (x.as_i64(), y.as_i64()) {
                p == q
            } else {
                x.as_f64() == y.as_f64()
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| same_json(a, b))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(key, a)| y.get(key).is_some_and(|b| same_json(a, b)))
        }
        _ => a == b,
    }
}

/// Every counted run's report against [`expected_settings`]. A build whose
/// harness predates a setting's flag is exempt from it: the driver left the
/// flag off that build's command line only because `legacy-flags.json`
/// showed the build ran the pinned value anyway.
pub fn setting_mismatches(
    manifest: &Manifest,
    runs: &[LoadedRun],
    expected: &[ExpectedSetting],
) -> Vec<String> {
    let mut found = Vec::new();
    for setting in expected {
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            if setting
                .flags
                .iter()
                .any(|flag| predates(manifest, run, flag))
            {
                continue;
            }
            let reported = run.report.as_ref().and_then(|r| r.pointer(setting.pointer));
            let why = match reported {
                None => format!(
                    "{} does not report `{}`, so its `{}` cannot be checked",
                    run.run.id, setting.pointer, setting.flags[0]
                ),
                Some(value) if same_json(value, &setting.value) => continue,
                Some(value) => format!(
                    "**the runs did not drive the pinned workload**: {} reports `{}` {value}, \
                     not the preset's {}",
                    run.run.id, setting.pointer, setting.value
                ),
            };
            found.push(why);
            break;
        }
    }
    found
}

/// Why a counted run's accepted own blocks did not land when the harness
/// sends them, or `None` when they did: the phase that holds them sends the
/// `i`-th at its `run::scheduled_block_offsets` slot, so it lands at or after
/// that slot (a block search takes a moment) and before the next one, or
/// the phase's end for the last. A block deferred to the end of the phase,
/// or into another, spares the phase the rebuild it was scheduled to cause.
fn block_landings_off(
    run: &LoadedRun,
    planned: &[crate::cli::PhasePlan],
    args: &crate::cli::Args,
    blocks: u64,
) -> Result<Option<String>> {
    let Some(plan) = planned
        .iter()
        .map(|plan| crate::run::holds_scheduled_blocks(args, plan).map(|holds| (plan, holds)))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .find_map(|(plan, holds)| holds.then_some(plan))
    else {
        return Ok(None);
    };
    let at = |value: &Value| {
        value
            .as_str()
            .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
    };
    let phase = run.phase(&plan.name);
    let (Some(started), Some(ended)) = (
        phase.and_then(|p| at(&p["started_at"])),
        phase.and_then(|p| at(&p["ended_at"])),
    ) else {
        return Ok(Some(format!(
            "reports no start or end for `{}`, so its own blocks' landings cannot be placed",
            plan.name
        )));
    };
    let seconds = |when: chrono::DateTime<chrono::FixedOffset>| {
        (when - started).num_microseconds().unwrap_or(i64::MAX) as f64 / 1e6
    };
    // One landing per block, its first acceptance, as the count above counts
    // each block once: a block accepted again cannot stand in for one that
    // landed outside its slot, nor push a real landing out of its own.
    let mut first: BTreeMap<&str, Option<f64>> = BTreeMap::new();
    for submission in run
        .report
        .as_ref()
        .and_then(|r| r.pointer("/node/submissions"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|s| s["accepted"] == true)
    {
        let when = at(&submission["received_at"]).map(seconds);
        first
            .entry(submission["block_hash"].as_str().unwrap_or_default())
            .and_modify(|earliest| {
                *earliest = match (*earliest, when) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                }
            })
            .or_insert(when);
    }
    let mut landed: Vec<Option<f64>> = first.into_values().collect();
    landed.sort_by(|a, b| a.unwrap_or(f64::NAN).total_cmp(&b.unwrap_or(f64::NAN)));
    let slots = crate::run::scheduled_block_offsets(plan.seconds as f64, blocks as usize);
    let end = seconds(ended);
    for (index, (landing, slot)) in landed.iter().zip(&slots).enumerate() {
        let next = slots.get(index + 1).copied().unwrap_or(end);
        // Wall clocks read to the microsecond; a landing a hair before its
        // slot is the same instant.
        if !landing.is_some_and(|t| t >= slot - 0.05 && t < next + 0.05) {
            return Ok(Some(format!(
                "landed own block {index} {} into `{}`, not between its {slot:.1} s slot and \
                 {next:.1} s",
                landing.map_or("at an unreported time".into(), |t| format!("at {t:.1} s")),
                plan.name
            )));
        }
    }
    Ok(None)
}

/// Why some frontend of a counted run was not launched with `flag`'s pinned
/// value as `key`, or `None` when every one was.
fn frontend_env_mismatch(
    runs: &[LoadedRun],
    flag: &str,
    key: &str,
    pinned: Option<&Value>,
) -> Option<String> {
    let pinned = pinned.filter(|v| !v.is_null())?;
    // The number as JSON wrote it: through an f64 an integer above 2^53
    // would already be its neighbour.
    let wanted = match pinned {
        Value::Number(n) => n.to_string(),
        other => other.as_str().unwrap_or_default().to_owned(),
    };
    let same = |value: &str| match (value.parse::<i128>(), wanted.parse::<i128>()) {
        (Ok(a), Ok(b)) => a == b,
        _ => match (value.parse::<f64>(), wanted.parse::<f64>()) {
            (Ok(a), Ok(b)) => a == b,
            _ => value == wanted,
        },
    };
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        let frontends = run
            .report
            .as_ref()
            .and_then(|r| r["frontend_environment"].as_array())
            .filter(|f| !f.is_empty());
        let Some(frontends) = frontends else {
            return Some(format!(
                "{} reports no frontend environment, so its `{flag}` cannot be checked",
                run.run.id
            ));
        };
        for frontend in frontends {
            match frontend["environment"][key].as_str() {
                Some(value) if same(value) => {}
                Some(value) => {
                    return Some(format!(
                        "**the runs did not drive the pinned workload**: {} launched a frontend \
                         with `{key}={value}`, not the pinned `{flag}` {wanted}",
                        run.run.id
                    ))
                }
                None => {
                    return Some(format!(
                        "{} launched a frontend without `{key}`, so its `{flag}` cannot be checked",
                        run.run.id
                    ))
                }
            }
        }
    }
    None
}

/// Why some frontend of a counted run did not run the pinned pool fee, or
/// `None` when every one did (#535): `topology.pool_fee_bps` only echoes the
/// flag, while each frontend's environment is the fee the server applied,
/// read as the server reads it (`PRISM_POOL_FEE_ENABLED` a boolean, off when
/// unset; `PRISM_POOL_FEE_BPS` 0 when unset). A build whose harness predates the
/// flag ran fee-off, which `legacy-flags.json` accepts for a pinned 0, and so
/// does a fee-off frontend at a pinned 0: from #536 to #568 the harness left
/// the fee off at 0 rather than enabling it at 0 bps.
fn pool_fee_mismatch(
    manifest: &Manifest,
    runs: &[LoadedRun],
    pinned: Option<&Value>,
) -> Option<String> {
    let bps = pinned.and_then(Value::as_u64)?;
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        if predates(manifest, run, "--pool-fee-bps") {
            continue;
        }
        let frontends = run
            .report
            .as_ref()
            .and_then(|r| r["frontend_environment"].as_array())
            .filter(|f| !f.is_empty());
        let Some(frontends) = frontends else {
            return Some(format!(
                "{} reports no frontend environment, so its `--pool-fee-bps` cannot be checked",
                run.run.id
            ));
        };
        for frontend in frontends {
            // A blank value is unset, as the server's `config::optional` reads it.
            let value = |key: &str| {
                frontend["environment"][key]
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
            };
            let enabled = value("PRISM_POOL_FEE_ENABLED").is_some_and(|value| {
                matches!(
                    value.to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            });
            let applied = match value("PRISM_POOL_FEE_BPS") {
                None => Some(0),
                Some(value) => value.parse::<u16>().ok(),
            };
            if (enabled && applied.map(u64::from) != Some(bps)) || (!enabled && bps != 0) {
                return Some(format!(
                    "**the runs did not drive the pinned workload**: {} launched a frontend \
                     with the pool fee {}, not the pinned `--pool-fee-bps` {bps}",
                    run.run.id,
                    match (enabled, applied) {
                        (false, _) => "off".to_owned(),
                        (true, Some(applied)) => format!("at {applied} bps"),
                        (true, None) => "at an unreadable rate".to_owned(),
                    }
                ));
            }
        }
    }
    None
}

/// Why the counted runs did not all report `flag`'s pinned value at
/// `pointer`, or `None` when they did. With no pinned value the runs must
/// agree with one another.
fn pinned_mismatch(
    runs: &[LoadedRun],
    flag: &str,
    pointer: &str,
    pinned: Option<&Value>,
) -> Option<String> {
    let mut expected: Option<Value> = pinned.filter(|v| !v.is_null()).cloned();
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        let reported = run.report.as_ref().and_then(|r| r.pointer(pointer));
        let Some(reported) = reported.filter(|v| !v.is_null()) else {
            return Some(format!(
                "{} does not report `{pointer}`, so its `{flag}` cannot be checked",
                run.run.id
            ));
        };
        match &expected {
            Some(value) if !same_json(value, reported) => {
                return Some(format!(
                    "**the runs did not drive the pinned workload**: {} ran `{flag}` {reported}, \
                     not {value}",
                    run.run.id
                ))
            }
            Some(_) => {}
            None => expected = Some(reported.clone()),
        }
    }
    None
}

/// Summarize `manifest`'s runs against the preset's `budgets`: #473's D1
/// rule in the D1 phases the preset gates, and every one of the preset's
/// own gates on every run.
///
/// `pinned` is the preset's `args`: every counted run must report the
/// topology and the ACK p99 limit they pin ([`PINNED_REPORT_FIELDS`]) and
/// have launched its frontends with the pinned server settings
/// ([`PINNED_FRONTEND_ENV`]), so no build passes on a smaller workload, a
/// different server configuration or a looser limit of its own.
pub fn compare(
    manifest: &Manifest,
    runs: &[LoadedRun],
    budgets: &Budgets,
    pinned: &BTreeMap<String, Value>,
) -> Result<Comparison> {
    let gated = budgets.phases.as_deref();
    let build = |label: &str| {
        manifest
            .builds
            .iter()
            .find(|b| b.label == label)
            .expect("read_manifest checked both builds")
    };
    let (base, candidate) = (build("base"), build("candidate"));
    let gated_phases: Vec<&str> = D1_PHASES
        .iter()
        .copied()
        .filter(|phase| match gated {
            Some(names) => names.iter().any(|n| n == phase),
            // `null` gates every phase the runs drove, as the gate reads it.
            None => runs.iter().any(|run| run.phase(phase).is_some()),
        })
        .collect();
    ensure!(
        !gated_phases.is_empty(),
        "preset {} gates none of the D1 phases ({}); the comparison has nothing to hold the \
         candidate to",
        manifest.preset.name,
        D1_PHASES.join(", ")
    );
    let mut out = format!(
        "## A/B `{}`: base `{}` (`{}`) against candidate `{}` (`{}`)\n\n",
        manifest.preset.name,
        base.reference,
        &base.commit[..base.commit.len().min(8)],
        candidate.reference,
        &candidate.commit[..candidate.commit.len().min(8)],
    );
    out.push_str(&format!(
        "- Host: {}\n{}- Preset SHA-256: `{}`\n",
        host_line(manifest),
        flush_lines(
            manifest,
            pinned.get("--database-url").is_some_and(|v| !v.is_null())
        ),
        manifest.preset.sha256
    ));
    for b in [base, candidate] {
        if !b.dropped_legacy_flags.is_empty() {
            out.push_str(&format!(
                "- The {} build's harness predates {}; each was left off as \
                 `crates/qbit-prism-load/legacy-flags.json` allows\n",
                b.label,
                b.dropped_legacy_flags
                    .iter()
                    .map(|f| format!("`{f}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    out.push('\n');
    out.push_str(&run_table(runs));
    let mut passed = true;
    let mut findings = Vec::new();
    for phase in D1_PHASES {
        let rows: Vec<Row> = [base, candidate]
            .iter()
            .map(|b| {
                let mine: Vec<&LoadedRun> =
                    runs.iter().filter(|r| r.run.build == b.label).collect();
                row(b, &mine, phase)
            })
            .collect();
        let present = runs.iter().any(|r| r.phase(phase).is_some());
        let is_gated = gated_phases.contains(phase);
        if !present && !is_gated {
            continue;
        }
        out.push_str(&format!(
            "\n### `{phase}`{}\n\n| {} |\n|{}\n",
            if is_gated {
                " (gated)"
            } else {
                " (reported, not gated)"
            },
            COLUMNS.join(" | "),
            "---|".repeat(COLUMNS.len())
        ));
        for row in &rows {
            let cells: Vec<String> = row.cells.iter().map(|c| c.replace('|', "\\|")).collect();
            out.push_str(&format!("| {} |\n", cells.join(" | ")));
        }
        let (base_row, candidate_row) = (&rows[0], &rows[1]);
        if let (Some(b), Some(c)) = (base_row.achieved_median, candidate_row.achieved_median) {
            out.push_str(&format!(
                "\nCandidate against base: achieved median {:+.1} shares/s",
                c - b
            ));
            if let (Some(bp), Some(cp)) = (base_row.ack_p99_median, candidate_row.ack_p99_median) {
                out.push_str(&format!(", ACK p99 median {:+.1} ms", cp - bp));
            }
            out.push_str(".\n");
        }
        if is_gated {
            if !candidate_row.met {
                passed = false;
                findings.push(if base_row.met {
                    format!("`{phase}`: **regression**, the base meets the D1 rule and the candidate does not")
                } else {
                    format!("`{phase}`: the candidate does not meet the D1 rule (nor does the base)")
                });
            } else if !base_row.met {
                findings.push(format!(
                    "`{phase}`: the candidate meets the D1 rule the base does not"
                ));
            }
        }
    }
    // The same preset must mean the same workload in every phase any run
    // drove, D1 or not: a build that reads a pinned rate differently could
    // pass its own gates on less load.
    // With no base run in the medians there is nothing to compare against:
    // the candidate could only be held to itself.
    if !runs
        .iter()
        .any(|r| r.run.build == "base" && r.excluded.is_none())
    {
        passed = false;
        findings.push(
            "**no base run is in the medians**, so the candidate has no baseline; rerun the series"
                .to_owned(),
        );
    }
    let args = preset_args(pinned)?;
    let planned = crate::cli::phases(&args)?;
    let mut all_phases: Vec<String> = planned.iter().map(|plan| plan.name.clone()).collect();
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        let names = run.report.as_ref().and_then(|r| r["phases"].as_array());
        for name in names
            .into_iter()
            .flatten()
            .filter_map(|p| p["name"].as_str())
        {
            if !all_phases.iter().any(|known| known == name) {
                all_phases.push(name.to_owned());
            }
        }
    }
    for phase in &all_phases {
        let plan = planned.iter().find(|plan| &plan.name == phase);
        if let Some(why) = phase_workload(runs, phase, plan, args.frontends) {
            passed = false;
            findings.push(format!("`{phase}`: {why}"));
        }
    }
    for (flag, pointer) in PINNED_REPORT_FIELDS {
        if let Some(why) = pinned_mismatch(runs, flag, pointer, pinned.get(*flag)) {
            passed = false;
            findings.push(why);
        }
    }
    // The database the run used: durable (the harness refuses to load a
    // cluster without all three settings on, and reports them), managed
    // unless the preset names one, with
    // the observed replication agreeing with the declared one at entry and
    // after the load, each observation reported (the premise's `agreed`
    // skips one that was never made), and one launched frontend per pinned
    // frontend (every harness since #271 reports these).
    let mode = if pinned.get("--database-url").is_some_and(|v| !v.is_null()) {
        "external"
    } else {
        "managed"
    };
    let frontends = pinned.get("--frontends").and_then(Value::as_u64);
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        let report = run.report.as_ref();
        let reported_mode = report
            .and_then(|r| r.pointer("/database/mode"))
            .and_then(Value::as_str);
        let agreed = report
            .and_then(|r| r.pointer("/database/replication/agreed_with_declared"))
            .and_then(Value::as_bool);
        let replication = |key: &str| {
            report
                .and_then(|r| r.pointer("/database/replication"))
                .and_then(|block| block[key].as_str())
        };
        let declared = replication("declared");
        let durability = |key: &str| {
            report
                .and_then(|r| r.pointer("/database/durability"))
                .and_then(|block| block[key].as_str())
        };
        let launched = report
            .and_then(|r| r["frontend_environment"].as_array())
            .map(|f| f.len() as u64);
        // Each frontend by the name the harness gives it, once.
        let mut names: Vec<&str> = report
            .and_then(|r| r["frontend_environment"].as_array())
            .into_iter()
            .flatten()
            .map(|f| f["instance_id"].as_str().unwrap_or("?"))
            .collect();
        names.sort_unstable();
        let mut expected_names: Vec<String> = (0..args.frontends)
            .map(crate::run::frontend_instance_id)
            .collect();
        expected_names.sort_unstable();
        let why = if reported_mode != Some(mode) {
            Some(format!(
                "ran against a {} database, not the {mode} one the preset asks for",
                reported_mode.unwrap_or("unreported")
            ))
        } else if DURABILITY_SETTINGS
            .iter()
            .any(|key| durability(key) != Some("on"))
        {
            Some(format!(
                "ran with PostgreSQL {}, not every durability setting on",
                DURABILITY_SETTINGS
                    .iter()
                    .map(|key| format!("{key}={}", durability(key).unwrap_or("unreported")))
                    .collect::<Vec<_>>()
                    .join(" ")
            ))
        } else if agreed != Some(true) {
            Some("does not report its observed replication agreeing with the declared one".into())
        } else if declared.is_none()
            || replication("observed") != declared
            || replication("observed_after_load") != declared
        {
            Some(format!(
                "observed replication {} at entry and {} after the load, not the declared {}",
                replication("observed").unwrap_or("unreported"),
                replication("observed_after_load").unwrap_or("unreported"),
                declared.unwrap_or("unreported")
            ))
        } else if frontends.is_some() && launched != frontends {
            Some(format!(
                "launched {} frontends, not the pinned `--frontends` {}",
                launched.map_or("an unreported number of".into(), |n| n.to_string()),
                frontends.unwrap_or_default()
            ))
        } else if names != expected_names {
            Some(format!(
                "launched the frontends {}, not the harness's {}",
                names.join(", "),
                expected_names.join(", ")
            ))
        } else {
            None
        };
        if let Some(why) = why {
            passed = false;
            findings.push(format!(
                "**the runs did not drive the pinned workload**: {} {why}",
                run.run.id
            ));
            break;
        }
    }
    // The population the seed draws (`expected_population`).
    let population = expected_population(pinned)?;
    'population: for run in runs.iter().filter(|r| r.excluded.is_none()) {
        if POPULATION_FLAGS
            .iter()
            .any(|flag| predates(manifest, run, flag))
        {
            continue;
        }
        for (pointer, expected) in &population {
            let reported = run
                .report
                .as_ref()
                .and_then(|r| r.pointer(pointer))
                .and_then(Value::as_f64);
            if !reported.is_some_and(|value| {
                (value - expected).abs() <= expected.abs() * POPULATION_TOLERANCE + f64::EPSILON
            }) {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} reports `{pointer}` {}, \
                     not the {expected} the preset's population draws",
                    run.run.id,
                    reported.map_or("unreported".into(), |value| value.to_string())
                ));
                break 'population;
            }
        }
    }
    // Each planned phase offered on its seeded arrival clock, second by
    // second, placed as its population asks (`expected_arrival`): `/arrival`
    // alone only echoes the flag.
    let arrival = expected_arrival(pinned)?;
    'arrival: for run in runs.iter().filter(|r| r.excluded.is_none()) {
        if predates(manifest, run, "--arrival")
            || POPULATION_FLAGS
                .iter()
                .any(|flag| predates(manifest, run, flag))
        {
            continue;
        }
        for planned in &arrival {
            let name = &planned.phase;
            let reported = run.phase(name).map(|phase| &phase["arrival"]);
            let trace: Option<Vec<u64>> = reported
                .and_then(|a| a["offered_per_second"].as_array())
                .and_then(|trace| trace.iter().map(Value::as_u64).collect());
            let placement = reported.and_then(|a| a["offer_placement"].as_str());
            let why = match (trace, placement) {
                (None, _) => Some(format!("reports no offered-per-second trace for `{name}`")),
                (_, None) => Some(format!("reports no offer placement for `{name}`")),
                (Some(trace), Some(placement)) => match planned.trace_departure(&trace) {
                    Some(second) => Some(format!(
                        "offered `{name}` off its pinned `--arrival` clock by second {second}"
                    )),
                    None if placement.starts_with("weighted") != planned.weighted => Some(format!(
                        "placed `{name}`'s offers {placement}, though the population's \
                             sessions offer {}",
                        if planned.weighted {
                            "at different rates"
                        } else {
                            "at one rate"
                        }
                    )),
                    None => None,
                },
            };
            if let Some(why) = why {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} {why}",
                    run.run.id
                ));
                break 'arrival;
            }
            for (window, expected, key) in [
                (1, planned.cv_1s, "offered_per_second_cv_1s"),
                (60, planned.cv_60s, "offered_per_second_cv_60s"),
            ] {
                let value = reported.and_then(|a| a[key].as_f64());
                let close = match (value, expected) {
                    (Some(value), Some(expected)) => {
                        (value - expected).abs() <= planned.tolerance(window)
                    }
                    (None, None) => reported.is_some_and(|a| a[key].is_null()),
                    _ => false,
                };
                if !close {
                    passed = false;
                    findings.push(format!(
                        "**the runs did not drive the pinned workload**: {} offered `{name}` at \
                         a {window} s rate CV of {}, not the {} its pinned `--arrival` clock mints",
                        run.run.id,
                        value.map_or("unreported".into(), |v| format!("{v:.3}")),
                        expected.map_or("none".into(), |e| format!("{e:.3}"))
                    ));
                    break 'arrival;
                }
            }
        }
    }
    // An external database is the one the preset names: the delay proxy
    // fronted its `host:port` (as the harness's `run::host_port` derives
    // it), and every frontend was given the URL itself, user, database and
    // options included, pointed at the proxy and named for the frontend, as
    // the harness builds it (`run::rewrite_host`, then
    // `run::with_application_name`) and the report redacts it. Only the
    // endpoint, the proxy's own, is left out of the comparison.
    // `database.mode` alone only says a URL was given.
    if let Some(url) = pinned.get("--database-url").and_then(Value::as_str) {
        let upstream = crate::run::host_port(url)?;
        let options = |url: &str| crate::run::rewrite_host(url, "endpoint").ok();
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            let report = run.report.as_ref();
            let reported = report
                .and_then(|r| r.pointer("/database/delay_proxy/upstream"))
                .and_then(Value::as_str);
            let frontends = report
                .and_then(|r| r["frontend_environment"].as_array())
                .cloned()
                .unwrap_or_default();
            let other = frontends.iter().find_map(|frontend| {
                let launched = frontend["environment"]["PRISM_DATABASE_URL"]
                    .as_str()
                    .and_then(options);
                let expected = frontend["instance_id"].as_str().and_then(|name| {
                    options(&crate::frontend::redact_url_secrets(
                        &crate::run::with_application_name(url, name),
                    ))
                });
                (launched.is_none() || launched != expected)
                    .then(|| launched.unwrap_or_else(|| "no URL".into()))
            });
            let why = if reported != Some(upstream.as_str()) {
                Some(format!(
                    "fronted the database at {}, not the pinned `--database-url`'s {upstream}",
                    reported.unwrap_or("an unreported address")
                ))
            } else if frontends.is_empty() {
                Some("reports no frontend's database URL".to_owned())
            } else {
                other.map(|launched| {
                    format!(
                        "launched a frontend on {launched}, not the pinned `--database-url` \
                         (endpoint aside)"
                    )
                })
            };
            if let Some(why) = why {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} {why}",
                    run.run.id
                ));
                break;
            }
        }
    }
    // The seeded ledger is the preset's: `--window-shares` rows plus the
    // tenth more of older history a retargeting node needs, as this
    // harness's `Args::seed_share_count` derives them, each padded to the
    // pinned `--seed-share-bytes` on average (`window.seed`, in every harness
    // since #271). `window.seed.target_share_bytes` alone only echoes the
    // flag.
    let seed_rows = args.seed_share_count();
    let seed_bytes = args.seed_share_bytes as f64;
    for run in runs.iter().filter(|r| r.excluded.is_none()) {
        let seed = run.report.as_ref().and_then(|r| r.pointer("/window/seed"));
        let rows = seed.and_then(|s| s["rows"].as_u64());
        let average = seed
            .and_then(|s| s["serialized_bytes"].as_f64())
            .map(|bytes| bytes / seed_rows as f64);
        let why = if rows != Some(seed_rows) {
            Some(format!(
                "seeded {} ledger rows, not the {seed_rows} the pinned `--window-shares` and \
                 `--retarget-bits` call for",
                rows.map_or("an unreported number of".into(), |n| n.to_string())
            ))
        } else if !average
            .is_some_and(|a| (a - seed_bytes).abs() <= seed_bytes * SEED_SHARE_BYTES_TOLERANCE)
        {
            Some(format!(
                "seeded shares of {} bytes on average, not the pinned `--seed-share-bytes` {}",
                average.map_or("an unreported number of".into(), |a| number(a, None)),
                number(seed_bytes, None)
            ))
        } else {
            None
        };
        if let Some(why) = why {
            passed = false;
            findings.push(format!(
                "**the runs did not drive the pinned workload**: {} {why}",
                run.run.id
            ));
            break;
        }
    }
    // Every pinned session held work before the load began: the harness
    // starts no phase until each of `--sessions` holds work at once, and
    // reports the distinct count its gate read
    // (`client.sessions_holding_work_at_start`). `client.connects` counts
    // connection events, which reconnects and rentals add to, so a run of
    // fewer sessions with reconnects could reach it. It stands in only for a
    // harness older than the count (#511), whose reports carry `connects`
    // alone (every harness since #271); `tests/load_smoke.rs` pins the count,
    // so a newer harness cannot drop it unnoticed. `topology.sessions` alone
    // only echoes the flag.
    if let Some(sessions) = pinned.get("--sessions").and_then(Value::as_u64) {
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            let client = run.report.as_ref().map(|r| &r["client"]);
            let held = client.and_then(|c| c["sessions_holding_work_at_start"].as_u64());
            let connects = client.and_then(|c| c["connects"].as_u64());
            let why = match held {
                Some(held) if held >= sessions => None,
                Some(held) => Some(format!(
                    "held work on {held} distinct sessions when its load began"
                )),
                None if connects.is_some_and(|n| n >= sessions) => None,
                None => Some(format!(
                    "made {} connections and reports no count of sessions holding work",
                    connects.map_or("an unreported number of".into(), |n| n.to_string())
                )),
            };
            if let Some(why) = why {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} {why}, fewer than the \
                     pinned `--sessions` {sessions}",
                    run.run.id
                ));
                break;
            }
        }
    }
    // The samplers ran at the pinned intervals, on every frontend: each
    // phase reports the ORDER-lock sampler's interval and one process record
    // per launched frontend (`frontend_environment`), each at the pinned
    // interval and each having sampled, with no reason it could not (every
    // harness since #271 reports all of it in every phase). A sampler that
    // stopped would spare the run its queries and publish no evidence.
    let lock_ms = pinned
        .get("--lock-sample-interval-ms")
        .and_then(Value::as_f64);
    let process_ms = pinned
        .get("--process-sample-interval-ms")
        .and_then(Value::as_f64);
    let close = |a: f64, b: f64| (a - b).abs() < 1e-6;
    let instance_ids = |list: &[Value]| -> Vec<String> {
        let mut ids: Vec<String> = list
            .iter()
            .map(|entry| entry["instance_id"].as_str().unwrap_or("?").to_owned())
            .collect();
        ids.sort_unstable();
        ids
    };
    let named = |ids: &[String]| {
        if ids.is_empty() {
            "none".to_owned()
        } else {
            ids.join(", ")
        }
    };
    'runs: for run in runs.iter().filter(|r| r.excluded.is_none()) {
        let report = run.report.as_ref();
        let launched = report
            .and_then(|r| r["frontend_environment"].as_array())
            .map_or_else(Vec::new, |list| instance_ids(list));
        let phases = report
            .and_then(|r| r["phases"].as_array())
            .cloned()
            .unwrap_or_default();
        for phase in &phases {
            let name = phase["name"].as_str().unwrap_or("?");
            let lock = phase["order_lock"]["sample_interval_milliseconds"].as_f64();
            let processes = phase["processes"]
                .as_array()
                .filter(|list| !list.is_empty());
            let lock_off = match (lock, lock_ms) {
                (Some(reported), Some(pinned)) if !close(reported, pinned) => {
                    Some((reported, pinned))
                }
                _ => None,
            };
            let process_off = process_ms.filter(|&pinned| {
                processes.into_iter().flatten().any(|process| {
                    !process["sample_interval_seconds"]
                        .as_f64()
                        .is_some_and(|seconds| close(seconds * 1000.0, pinned))
                })
            });
            let sampled = processes.map(|list| instance_ids(list));
            let idle = |summary: &Value| {
                summary["samples"].as_u64().is_none_or(|n| n == 0)
                    || !summary["unavailable_reason"].is_null()
            };
            let why = if lock.is_none() || sampled.is_none() {
                Some(format!("reports no sampler intervals for `{name}`"))
            } else if idle(&phase["order_lock"]) || processes.into_iter().flatten().any(idle) {
                Some(format!(
                    "reports a sampler that took no samples in `{name}`, or says why it could not"
                ))
            } else if sampled.as_ref() != Some(&launched) {
                Some(format!(
                    "sampled {} in `{name}`, not its launched frontends {}",
                    named(sampled.as_deref().unwrap_or_default()),
                    named(&launched)
                ))
            } else if let Some((reported, pinned)) = lock_off {
                Some(format!(
                    "sampled the ORDER lock every {reported} ms in `{name}`, not the pinned \
                     `--lock-sample-interval-ms` {pinned}"
                ))
            } else {
                process_off.map(|pinned| {
                    format!(
                        "sampled its frontends at another interval than the pinned \
                         `--process-sample-interval-ms` {pinned} in `{name}`"
                    )
                })
            };
            if let Some(why) = why {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} {why}",
                    run.run.id
                ));
                break 'runs;
            }
        }
    }
    // The degraded-database phase's delay is the pinned one.
    if let Some(pinned_delay) = pinned.get("--slow-db-delay-ms").and_then(Value::as_f64) {
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            let Some(phase) = run.phase("slow_database") else {
                continue;
            };
            let configured = phase["database_delay_milliseconds_configured"].as_f64();
            if configured != Some(pinned_delay) {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} ran `slow_database` \
                     with a {} ms delay, not the pinned `--slow-db-delay-ms` {}",
                    run.run.id,
                    configured.map_or("unreported".into(), |c| number(c, None)),
                    number(pinned_delay, None)
                ));
                break;
            }
        }
    }
    // Every scheduled own block fires in `steady_state`, so the phases'
    // total is the pinned `--scheduled-blocks`, and each must have landed:
    // the node accepted it (`node.submissions`, which only scheduled blocks
    // reach), or the gated phase went without the payout-revision rebuild
    // it carries (in every harness since #271). Under the dense cadence the
    // flag is instead the dense phase's landing budget: the report states
    // it, and the phase schedules one landing on each slot the gap pattern
    // places while the budget lasts. How those landings fare is that side
    // phase's measurement, after the gated phases, so it is not held here.
    if let Some(blocks) = pinned.get("--scheduled-blocks").and_then(Value::as_u64) {
        let gaps = args.cadence_gaps()?;
        let slots = planned
            .iter()
            .find(|plan| plan.dense_cadence)
            .map(|plan| crate::cadence::landing_offsets(&gaps, plan.seconds as f64).len() as u64);
        let expected = slots.map_or(blocks, |slots| blocks.min(slots));
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            let report = run.report.as_ref();
            let scheduled: Option<u64> = report
                .and_then(|r| r["phases"].as_array())
                .and_then(|phases| phases.iter().map(|p| p["scheduled_blocks"].as_u64()).sum());
            let budget = report
                .and_then(|r| r.pointer("/dense_cadence/landing_budget"))
                .and_then(Value::as_u64);
            // Each accepted block counts once, by its hash: a node answers a
            // block it already holds as a duplicate, never accepted again.
            let accepted = report
                .and_then(|r| r.pointer("/node/submissions"))
                .and_then(Value::as_array)
                .and_then(|list| {
                    distinct_named(list.iter().filter(|s| s["accepted"] == true), "block_hash")
                })
                .map(|n| n as u64);
            let count =
                |n: Option<u64>| n.map_or("an unreported number of".into(), |n| n.to_string());
            let why = match slots {
                Some(_) if budget != Some(blocks) => Some(format!(
                    "ran a dense-cadence landing budget of {}, not the pinned \
                     `--scheduled-blocks` {blocks}",
                    budget.map_or("unreported".into(), |n| n.to_string())
                )),
                Some(slots) if scheduled != Some(expected) => Some(format!(
                    "scheduled {} dense-cadence landings, not the {expected} that the pinned \
                     `--scheduled-blocks` {blocks} buys of the gap pattern's {slots} slots",
                    count(scheduled)
                )),
                None if scheduled != Some(expected) => Some(format!(
                    "scheduled {} own blocks, not the pinned `--scheduled-blocks` {blocks}",
                    count(scheduled)
                )),
                None if blocks > 0 && accepted == Some(expected) => {
                    block_landings_off(run, &planned, &args, blocks)?
                }
                None if blocks > 0 && accepted != Some(expected) => Some(format!(
                    "landed {} of its {blocks} scheduled own blocks (`node.submissions` \
                     accepted), not the pinned `--scheduled-blocks` {blocks}",
                    count(accepted)
                )),
                _ => None,
            };
            if let Some(why) = why {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} {why}",
                    run.run.id
                ));
                break;
            }
        }
    }
    // The mid-flight kill caught submits in flight: the harness waits for
    // them before it kills, and reports 0 when none came, which the report
    // itself says means the scenario did not exercise (every harness since
    // #271).
    if args.mid_flight_kill {
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            let outstanding = run
                .report
                .as_ref()
                .and_then(|r| r.pointer("/mid_flight_kill/submits_outstanding_at_kill"))
                .and_then(Value::as_u64);
            if !outstanding.is_some_and(|n| n > 0) {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} killed its frontend with \
                     {} submits outstanding, so the pinned `--mid-flight-kill` did not exercise",
                    run.run.id,
                    outstanding.map_or("an unreported number of".into(), |n| n.to_string())
                ));
                break;
            }
        }
    }
    // The memory floor the preset pins stops a run below it, so a counted
    // run's lowest reading must be at or above it; an unread minimum cannot
    // show that (`phases[].min_mem_available_kib`, in every harness since #271).
    // Nor can a floor check that could not read MemAvailable: a phase that
    // counts one (`mem_available_unread_checks`, since #514) went unguarded
    // for a while, whatever its other readings said. Every phase of a build
    // newer than #514 must carry the count; a harness the driver found to
    // predate it counts none, and is held to its readings alone.
    if let Some(floor_mib) = pinned
        .get("--min-mem-available-mib")
        .and_then(Value::as_u64)
    {
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            let phases = run
                .report
                .as_ref()
                .and_then(|r| r["phases"].as_array())
                .cloned()
                .unwrap_or_default();
            let lowest: Option<u64> = (!phases.is_empty())
                .then(|| {
                    phases
                        .iter()
                        .map(|p| p["min_mem_available_kib"].as_u64())
                        .collect::<Option<Vec<u64>>>()
                })
                .flatten()
                .and_then(|lows| lows.into_iter().min());
            let unread: u64 = phases
                .iter()
                .filter_map(|p| p["mem_available_unread_checks"].as_u64())
                .sum();
            let counts_unread = !manifest
                .builds
                .iter()
                .find(|b| b.label == run.run.build)
                .is_some_and(|b| {
                    b.predates_report_fields
                        .iter()
                        .any(|f| f == "mem_available_unread_checks")
                });
            let uncounted = phases
                .iter()
                .find(|p| p["mem_available_unread_checks"].as_u64().is_none())
                .filter(|_| counts_unread);
            if let Some(phase) = uncounted {
                passed = false;
                findings.push(format!(
                    "**the runs did not hold the pinned memory floor**: {} does not count the \
                     MemAvailable checks it could not read in `{}`, though its harness is newer \
                     than the count (#514)",
                    run.run.id,
                    phase["name"].as_str().unwrap_or("?")
                ));
                break;
            }
            if unread > 0 {
                passed = false;
                findings.push(format!(
                    "**the runs did not hold the pinned memory floor**: {} could not read \
                     MemAvailable at {unread} of its checks, so the pinned \
                     `--min-mem-available-mib` {floor_mib} went unguarded",
                    run.run.id
                ));
                break;
            }
            if !lowest.is_some_and(|kib| kib >= floor_mib * 1024) {
                passed = false;
                findings.push(format!(
                    "**the runs did not hold the pinned memory floor**: {} reports a lowest \
                     MemAvailable of {}, under the pinned `--min-mem-available-mib` {floor_mib}",
                    run.run.id,
                    lowest.map_or("nothing it read".into(), |kib| format!(
                        "{} MiB",
                        kib / 1024
                    ))
                ));
                break;
            }
        }
    }
    // The reconnect phase drives the pinned number of completed reconnects
    // (`reconnects.by_phase`, in every harness since #271).
    if let Some(target) = pinned.get("--reconnect-target").and_then(Value::as_u64) {
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            if run.phase("reconnect").is_none() {
                continue;
            }
            let completed = run
                .report
                .as_ref()
                .and_then(|r| r["reconnects"]["by_phase"].as_array())
                .and_then(|rows| rows.iter().find(|row| row["phase"] == "reconnect"))
                .and_then(|row| row["completed"].as_u64());
            if completed.is_none_or(|n| n < target) {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} completed {} reconnects \
                     in `reconnect`, fewer than the pinned `--reconnect-target` {target}",
                    run.run.id,
                    completed.map_or("an unreported number of".into(), |n| n.to_string())
                ));
                break;
            }
        }
    }
    for (flag, pointer, key) in PINNED_REPORT_COUNTS {
        if let Some(why) = pinned_count_mismatch(runs, flag, pointer, key, pinned.get(*flag)) {
            passed = false;
            findings.push(why);
        }
    }
    // `--node` (#547): the real node's block carries its chain
    // reconciliation and the fake node's does not, so each counted run's
    // block shows which node it drove. A build whose harness predates the
    // flag ran the fake node (legacy-flags.json) and is exempt.
    if let Some(mode) = pinned.get("--node").and_then(Value::as_str) {
        let real = mode == "qbitd";
        for run in runs.iter().filter(|r| r.excluded.is_none()) {
            if predates(manifest, run, "--node") {
                continue;
            }
            let node = run.report.as_ref().and_then(|r| r.get("node"));
            let drove_real = node.map(|n| n.get("chain_reconciliation").is_some());
            if drove_real != Some(real) {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} drove {}, not the \
                     pinned `--node` {mode}",
                    run.run.id,
                    match drove_real {
                        None => "no reported node",
                        Some(true) => "a real qbitd",
                        Some(false) => "the fake node",
                    }
                ));
                break;
            }
        }
    }
    // The template bits the fake node served after every tip: the pinned
    // `--template-bits`, retargeted by height under `--retarget-bits`, as
    // `NodeState::template_bits` serves them (`node::retarget_bits`).
    // `node.retarget_bits` alone only echoes the flag. A real node serves
    // its own chain's bits, which its reconciliation holds. A build older
    // than either flag reports no per-tip bits and is exempt.
    if pinned
        .get("--node")
        .and_then(Value::as_str)
        .unwrap_or("fake")
        == "fake"
    {
        let base = format!("{:08x}", args.template_bits()?);
        let served_after = |height: u64| -> Result<String> {
            if args.retarget_bits {
                crate::node::retarget_bits(&base, height + 1)
            } else {
                Ok(base.clone())
            }
        };
        'bits: for run in runs.iter().filter(|r| r.excluded.is_none()) {
            if ["--template-bits", "--retarget-bits"]
                .iter()
                .any(|flag| predates(manifest, run, flag))
            {
                continue;
            }
            let changes = run
                .report
                .as_ref()
                .and_then(|r| r.pointer("/node/tip_changes"))
                .and_then(Value::as_array)
                .filter(|changes| !changes.is_empty());
            let Some(changes) = changes else {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} reports no tip changes, so \
                     the template bits it served cannot be checked",
                    run.run.id
                ));
                break;
            };
            // Every tip the run drove is among the changes: the external
            // tips it measured, the churn phase's, and the own blocks the
            // node accepted. A report that keeps only the bootstrap tip shows
            // nothing of the bits served after any of them.
            let changed: std::collections::BTreeSet<&str> =
                changes.iter().filter_map(|c| c["hash"].as_str()).collect();
            let report = run.report.as_ref();
            // Each driven record names its tip; one without a hash cannot be
            // matched to a change and is a gap, never skipped.
            let listed = |pointer: &str, key: &'static str| {
                report
                    .and_then(|r| r.pointer(pointer))
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter(move |entry| key != "block_hash" || entry["accepted"] == true)
                    .map(move |entry| entry[key].as_str())
            };
            if let Some(missing) = listed("/time_to_usable_work/tips", "tip")
                .chain(listed("/churn/tip_delivery/tips", "tip"))
                .chain(listed("/node/submissions", "block_hash"))
                .find(|hash| hash.is_none_or(|hash| !changed.contains(hash)))
            {
                passed = false;
                findings.push(format!(
                    "**the runs did not drive the pinned workload**: {} {}, so the bits served \
                     after it cannot be checked",
                    run.run.id,
                    match missing {
                        Some(hash) => format!("reports no tip change for the tip {hash} it drove"),
                        None => "reports a tip it drove without its hash".to_owned(),
                    }
                ));
                break 'bits;
            }
            for change in changes {
                let served = change["next_template_bits"].as_str();
                let wanted = change["height"].as_u64().map(served_after).transpose()?;
                if served.is_none() || served != wanted.as_deref() {
                    passed = false;
                    findings.push(format!(
                        "**the runs did not drive the pinned workload**: {} served template bits \
                         {} after the tip at height {}, not the {} the pinned `--template-bits` \
                         and `--retarget-bits` call for",
                        run.run.id,
                        served.unwrap_or("unreported"),
                        change["height"],
                        wanted.as_deref().unwrap_or("unknown")
                    ));
                    break 'bits;
                }
            }
        }
    }
    if let Some(why) = churn_unrealised(manifest, runs, pinned)? {
        passed = false;
        findings.push(why);
    }
    for why in setting_mismatches(manifest, runs, &expected_settings(pinned)?) {
        passed = false;
        findings.push(why);
    }
    for (flag, pointer) in AGREED_REPORT_FIELDS {
        if let Some(why) = pinned_mismatch(runs, flag, pointer, None) {
            passed = false;
            findings.push(why);
        }
    }
    for (flag, key) in PINNED_FRONTEND_ENV {
        if let Some(why) = frontend_env_mismatch(runs, flag, key, pinned.get(*flag)) {
            passed = false;
            findings.push(why);
        }
    }
    if let Some(why) = pool_fee_mismatch(manifest, runs, pinned.get("--pool-fee-bps")) {
        passed = false;
        findings.push(why);
    }
    let (gate_table, gates_ok) = preset_gate_rows(
        [base, candidate],
        runs,
        budgets,
        pinned.get("--external-tips").and_then(Value::as_u64),
    );
    out.push_str(&gate_table);
    if !gates_ok[1] {
        passed = false;
        findings.push(if gates_ok[0] {
            "the preset's own gates: **regression**, every base run passes them and a candidate \
             run does not"
                .to_owned()
        } else {
            "the preset's own gates: a candidate run fails them (as does a base run)".to_owned()
        });
    }
    out.push_str(&format!(
        "\n### Verdict: {}\n\nThe candidate is held to #473's D1 rule in {}: every repeat \
         exits 0, with `shortfall == 0`, no valid share refused, no submit unanswered, and ACK \
         p99 within the limit. Every candidate run must also pass the preset's own gates, and \
         both builds must report the same target rates.\n",
        if passed { "PASS" } else { "FAIL" },
        gated_phases
            .iter()
            .map(|p| format!("`{p}`"))
            .collect::<Vec<_>>()
            .join(" and ")
    ));
    for finding in findings {
        out.push_str(&format!("- {finding}\n"));
    }
    Ok(Comparison {
        markdown: out,
        passed,
    })
}

/// One line per run, in the order they ran, with the host's load around it.
fn run_table(runs: &[LoadedRun]) -> String {
    let mut out = String::from(
        "| run | build | exit | load before / max during | lowest MemAvailable MiB | \
         steady achieved /s | burst achieved /s |\n|---|---|---|---|---|---|---|\n",
    );
    for run in runs {
        let achieved = |phase: &str| {
            run.phase(phase)
                .and_then(|p| {
                    p["achieved_rate_shares_per_second"]
                        .as_f64()
                        .map(|a| number(a, p["target_rate_shares_per_second"].as_f64()))
                })
                .unwrap_or_else(|| "n/a".into())
        };
        let load = |v: Option<f64>| v.map_or("n/a".into(), |l| format!("{l:.2}"));
        out.push_str(&format!(
            "| {} | {} | {} | {} / {} | {} | {} | {} |\n",
            run.run.id,
            run.run.build,
            if run.run.ceiling_hit {
                "ceiling".to_owned()
            } else {
                run.run.exit_code.map_or("n/a".into(), |c| c.to_string())
            },
            load(run.run.load_before),
            load(run.run.load_max),
            run.run
                .mem_available_min_mib
                .map_or("n/a".into(), |m| number(m as f64, None)),
            achieved("steady_state"),
            achieved("burst"),
        ));
    }
    out
}
