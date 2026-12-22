//! Template churn (`--template-changes-per-minute`): the fake node's template
//! changing on an unchanged tip, the rate's validation at entry, the side
//! report's block for it, and its place in what makes two runs one workload.
//!
//! The last test runs the harness end to end against a debug
//! `qbit-prism-server` and a managed PostgreSQL 16 cluster, as
//! `load_smoke.rs` does: one frontend and 20 sessions for 15 s, twice, once
//! with the node churning and once without.

use anyhow::{ensure, Context, Result};
use clap::Parser;
use qbit_prism_load::{
    cli::Args,
    compare::{self, LoadedRun, Manifest},
    measure::{self, CounterDelta, JobTableReading, MetricsScrape},
    node::{
        NodeState, TemplateChurn, TipOrigin, BASE_COINBASE_VALUE, MAX_TEMPLATE_CHANGES_PER_MINUTE,
        TEMPLATE_CHANGE_FEE_SATS,
    },
    preset::{self, Preset},
    run,
    template_churn::{self, FrontendCounters, NodeChanges, PhaseChurn, CONFIGURED_RATE_POINTER},
};
use qbit_prism_test_gate as test_gate;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const FLAG: &str = "--template-changes-per-minute";
const BITS: &str = "1e7fffff";
const BASE_PRESET: &str = "tip-delivery-2000-miners-400k-2fe-retarget";
const CHURN_PRESET: &str = "tip-delivery-2000-miners-400k-2fe-retarget-template-churn";

async fn template(node: &NodeState) -> Value {
    let reply = node
        .handle(&json!({"id": 7, "method": "getblocktemplate", "params": [{"rules": ["segwit"]}]}))
        .await;
    assert!(reply["error"].is_null(), "{reply}");
    reply["result"].clone()
}

/// `template` without the two fields the node stamps per call and the
/// server strips before it fingerprints.
fn without_clock(template: &Value) -> Value {
    let mut stable = template.clone();
    for field in ["curtime", "mintime"] {
        stable.as_object_mut().unwrap().remove(field);
    }
    stable
}

/// `template` without `coinbasevalue` either: everything a same-tip change
/// must leave alone.
fn without_clock_and_value(template: &Value) -> Value {
    let mut stable = without_clock(template);
    stable.as_object_mut().unwrap().remove("coinbasevalue");
    stable
}

/// An 80-byte block header on `parent`, as `submitblock` reads it.
fn block_on(parent: &str) -> String {
    let mut header = vec![0u8; 80];
    let mut previous = hex::decode(parent).unwrap();
    previous.reverse();
    header[4..36].copy_from_slice(&previous);
    hex::encode(header)
}

#[tokio::test]
async fn a_churning_node_changes_its_template_on_the_same_tip_at_the_configured_rate() -> Result<()>
{
    // The bound: ten changes a second, so the test waits a fraction of one.
    let churn = TemplateChurn::new(MAX_TEMPLATE_CHANGES_PER_MINUTE)?;
    let period = Duration::from_millis(100);
    let node = NodeState::with_churn(BITS, "addr", false, churn);
    assert_eq!(node.template_churn().changes_per_minute(), 600.0);
    let bootstrap = node.tip_changes().pop().context("the bootstrap tip")?;
    let (tip, height) = node.tip();

    // The template a call serves carries one fee step per period since the
    // tip was set: the calls are bracketed on the node's own clock, so the
    // count is known whatever the scheduler did.
    let served = |template: &Value, before: Instant, after: Instant, since: Instant| {
        let value = template["coinbasevalue"].as_u64().unwrap();
        let low = churn.changes_after(before.saturating_duration_since(since));
        let high = churn.changes_after(after.saturating_duration_since(since));
        let changes = (value - BASE_COINBASE_VALUE) / TEMPLATE_CHANGE_FEE_SATS;
        assert_eq!(
            value,
            BASE_COINBASE_VALUE + changes * TEMPLATE_CHANGE_FEE_SATS,
            "a whole number of fee steps"
        );
        assert!(
            (low..=high).contains(&changes),
            "{changes} changes served; the clock allows {low}..={high}"
        );
        changes
    };
    let before = Instant::now();
    let first = template(&node).await;
    let first_changes = served(&first, before, Instant::now(), bootstrap.monotonic);

    tokio::time::sleep(period * 3 + Duration::from_millis(50)).await;
    let before = Instant::now();
    let second = template(&node).await;
    let after = Instant::now();
    let second_changes = served(&second, before, after, bootstrap.monotonic);
    assert!(
        second_changes >= first_changes + 3,
        "three periods passed: {first_changes} then {second_changes}"
    );
    assert_ne!(first["coinbasevalue"], second["coinbasevalue"]);

    // Nothing but the value moved, and the tip is the tip it was.
    assert_eq!(
        without_clock_and_value(&first),
        without_clock_and_value(&second)
    );
    for served in [&first, &second] {
        assert_eq!(served["previousblockhash"], tip.as_str());
        assert_eq!(served["height"], height + 1);
        assert_eq!(served["bits"], BITS);
    }
    assert_eq!(node.tip(), (tip.clone(), height));
    let tips = node.tip_changes();
    assert_eq!(tips.len(), 1, "a template change is not a tip change");
    assert_eq!(tips[0].origin, TipOrigin::Bootstrap);

    // The node's record: every change, in order, each one period after the
    // last on both clocks, with a running count and the value it served.
    let recorded = node.template_changes_until(after);
    assert!(
        (second_changes..=churn.changes_after(after - bootstrap.monotonic))
            .contains(&(recorded.len() as u64)),
        "{} recorded against {second_changes} served",
        recorded.len()
    );
    for (index, change) in recorded.iter().enumerate() {
        let n = index as u64 + 1;
        assert_eq!((change.count, change.on_tip), (n, n));
        assert_eq!((change.tip.as_str(), change.tip_height), (&*tip, height));
        assert_eq!(
            change.coinbasevalue,
            BASE_COINBASE_VALUE + n * TEMPLATE_CHANGE_FEE_SATS
        );
        assert_eq!(change.monotonic, bootstrap.monotonic + period * n as u32);
        assert_eq!(
            change.wall,
            bootstrap.wall + chrono::Duration::milliseconds(100 * n as i64)
        );
    }
    assert_eq!(
        node.template_changes_between(bootstrap.monotonic, after),
        recorded.len() as u64
    );
    assert_eq!(node.template_changes_between(after, after), 0);

    // A new tip starts again from the tip's own value, and the old tip's
    // changes stop at it: none is stamped at or after the tip that replaced
    // it.
    let minted = node.mint_external_block();
    let before = Instant::now();
    let on_new_tip = template(&node).await;
    let after = Instant::now();
    assert_eq!(on_new_tip["previousblockhash"], minted.hash.as_str());
    assert_eq!(on_new_tip["height"], minted.height + 1);
    served(&on_new_tip, before, after, minted.monotonic);
    let recorded = node.template_changes_until(after);
    let on_old_tip: Vec<_> = recorded.iter().filter(|change| change.tip == tip).collect();
    assert!(on_old_tip.len() as u64 >= second_changes);
    assert!(on_old_tip
        .iter()
        .all(|change| change.monotonic < minted.monotonic));
    for (index, change) in recorded.iter().enumerate() {
        assert_eq!(change.count, index as u64 + 1, "the count runs across tips");
    }
    assert_eq!(node.tip_changes().len(), 2, "the mint and nothing else");

    // The node still takes a block on its tip while its template churns.
    let reply = node
        .handle(&json!({"id": 8, "method": "submitblock", "params": [block_on(&minted.hash)]}))
        .await;
    assert!(
        reply["result"].is_null() && reply["error"].is_null(),
        "{reply}"
    );
    let tips = node.tip_changes();
    assert_eq!(tips.len(), 3);
    assert_eq!(tips[2].origin, TipOrigin::Pool);
    Ok(())
}

#[tokio::test]
async fn a_node_without_churn_serves_one_template_per_tip() -> Result<()> {
    // The default command line asks for none.
    let args = Args::try_parse_from(["qbit-prism-load"])?;
    assert_eq!(args.template_changes_per_minute, 0.0);
    assert_eq!(args.template_churn()?, TemplateChurn::OFF);
    assert_eq!(TemplateChurn::new(0.0)?, TemplateChurn::OFF);
    assert!(!TemplateChurn::OFF.is_on());

    for node in [
        NodeState::new(BITS, "addr"),
        NodeState::with_churn(BITS, "addr", false, args.template_churn()?),
    ] {
        let (tip, _) = node.tip();
        let first = template(&node).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let second = template(&node).await;
        assert_eq!(without_clock(&first), without_clock(&second));
        // Byte for byte what the node served before the flag existed.
        assert_eq!(
            serde_json::to_string(&without_clock(&second))?,
            format!(
                "{{\"bits\":\"{BITS}\",\"coinbasevalue\":5000000000,\"height\":101,\
                 \"previousblockhash\":\"{tip}\",\"transactions\":[],\"version\":536870912}}"
            )
        );
        assert!(node.template_changes().is_empty());
        assert_eq!(
            node.template_changes_between(node.tip_changes()[0].monotonic, Instant::now()),
            0
        );
        assert_eq!(node.tip_changes().len(), 1);
    }
    Ok(())
}

/// The command line `words` after the program name, parsed and validated as
/// the harness's entry does.
fn entry(words: &[String]) -> Result<Args> {
    let args = Args::try_parse_from(
        std::iter::once("qbit-prism-load".to_owned()).chain(words.iter().cloned()),
    )?;
    args.validate()?;
    Ok(args)
}

#[test]
fn the_rate_is_refused_when_not_finite_or_negative_and_for_a_real_node() -> Result<()> {
    let with_rate = |rate: &str| entry(&[format!("{FLAG}={rate}")]);
    // Off, an ordinary rate, a fractional one and the bound itself.
    for (rate, expected) in [("0", 0.0), ("12", 12.0), ("0.5", 0.5), ("600", 600.0)] {
        let args = with_rate(rate).with_context(|| format!("{FLAG} {rate}"))?;
        assert_eq!(args.template_churn()?.changes_per_minute(), expected);
        assert_eq!(args.template_churn()?.is_on(), expected > 0.0);
    }
    assert_eq!(MAX_TEMPLATE_CHANGES_PER_MINUTE, 600.0);
    // Out of range and not finite: each parses as a number, and the entry
    // check refuses it by name.
    for rate in [
        "600.001", "601", "1e9", "-0.001", "-1", "NaN", "inf", "-inf", "infinity",
    ] {
        let error = with_rate(rate).expect_err(rate);
        assert!(
            format!("{error:#}").contains(&format!("{FLAG} must be finite and 0..600")),
            "{rate}: {error:#}"
        );
        // The node's own constructor is that check, so no other caller can
        // open a node at a rate the entry refuses.
        assert!(TemplateChurn::new(rate.parse()?).is_err(), "{rate}");
    }
    // Malformed, empty and missing values never reach the range check.
    for words in [
        vec![format!("{FLAG}=fast")],
        vec![format!("{FLAG}=")],
        vec![format!("{FLAG}=12 per minute")],
        vec![FLAG.to_owned()],
    ] {
        assert!(entry(&words).is_err(), "{words:?}");
    }

    // A real node's template is its mempool's: the real-node preset is
    // accepted as it is checked in, at 0, and refused with any churn.
    let real = Preset::load(&preset::presets_dir().join("real-node-smoke.json"))?;
    assert_eq!(real.args["--node"], "qbitd");
    assert_eq!(real.args[FLAG], 0);
    entry(&preset::argv_of(&real.name, &real.args)?)?;
    let mut churning = real.args.clone();
    churning.insert(FLAG.to_owned(), json!(12));
    let error = entry(&preset::argv_of(&real.name, &churning)?).expect_err("qbitd with churn");
    let message = format!("{error:#}");
    assert!(
        message.contains(FLAG) && message.contains("--node qbitd refuses it"),
        "{message}"
    );
    // The same rate on the fake node is fine.
    churning.insert("--node".to_owned(), json!("fake"));
    entry(&preset::argv_of(&real.name, &churning)?)?;
    Ok(())
}

/// A successful scrape of `body` on `instance_id`.
fn scraped(instance_id: &str, body: &str) -> MetricsScrape {
    let mut scrape = MetricsScrape {
        instance_id: instance_id.to_owned(),
        ok: true,
        ..Default::default()
    };
    measure::parse_churn_counters(body, &mut scrape);
    scrape
}

/// A `/metrics` body as the server renders it: both families declared, the
/// refresh family's `_count` by trigger and acquisition, and the delivery
/// counter.
fn metrics_body(refreshes: &[(&str, &str, u64)], deliveries: u64) -> String {
    let mut body = String::from(
        "# HELP qbit_prism_refresh_seconds Template refresh from entry to published work.\n\
         # TYPE qbit_prism_refresh_seconds histogram\n",
    );
    for (trigger, acquisition, count) in refreshes {
        body.push_str(&format!(
            "qbit_prism_refresh_seconds_bucket{{trigger=\"{trigger}\",acquisition=\"{acquisition}\",le=\"+Inf\"}} {count}\n\
             qbit_prism_refresh_seconds_sum{{trigger=\"{trigger}\",acquisition=\"{acquisition}\"}} 0.25\n\
             qbit_prism_refresh_seconds_count{{trigger=\"{trigger}\",acquisition=\"{acquisition}\"}} {count}\n"
        ));
    }
    body.push_str(&format!(
        "# HELP qbit_prism_job_delivery_successes_total Successful local job deliveries.\n\
         # TYPE qbit_prism_job_delivery_successes_total counter\n\
         qbit_prism_job_delivery_successes_total {deliveries}\n"
    ));
    body
}

fn reading(rows: i64, bytes: i64) -> JobTableReading {
    JobTableReading {
        rows,
        total_relation_bytes: bytes,
        read_at: chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
    }
}

fn phase(frontends: Vec<FrontendCounters>) -> PhaseChurn {
    PhaseChurn {
        window_seconds: 30.0,
        node: NodeChanges::Fake {
            configured_changes_per_minute: 12.0,
            changes: 6,
        },
        frontends,
        job_table_start: Ok(reading(100, 65_536)),
        job_table_end: Ok(reading(340, 98_304)),
    }
}

#[test]
fn an_unreadable_republication_count_is_unknown_not_zero() {
    // A frontend that republished: the template series is summed over its
    // acquisitions, and no other trigger is counted as a republication.
    let before = scraped(
        "load-fe-0",
        &metrics_body(
            &[
                ("initial", "full", 1),
                ("tip", "full", 2),
                ("template", "cached", 2),
                ("template", "delta", 1),
            ],
            40,
        ),
    );
    let after = scraped(
        "load-fe-0",
        &metrics_body(
            &[
                ("initial", "full", 1),
                ("tip", "full", 3),
                ("tip", "delta", 1),
                ("template", "cached", 5),
                ("template", "delta", 2),
                ("template", "full", 1),
            ],
            100,
        ),
    );
    let republished = template_churn::frontend_counters(&before, &[], &after, 0);
    assert_eq!(
        republished.template_republications,
        CounterDelta {
            count: Some(5.0),
            unavailable_reason: None
        }
    );
    assert_eq!(republished.job_deliveries.count, Some(60.0));
    assert_eq!(
        republished.refreshes_by_trigger,
        Ok(BTreeMap::from([
            ("initial".to_owned(), 0.0),
            ("template".to_owned(), 5.0),
            ("tip".to_owned(), 2.0),
        ]))
    );

    // A frontend that did not: the server declares the family and has no
    // template series yet, on both scrapes. That is a real zero.
    let idle_before = scraped("load-fe-1", &metrics_body(&[("initial", "full", 1)], 10));
    let idle_after = scraped("load-fe-1", &metrics_body(&[("initial", "full", 1)], 10));
    let idle = template_churn::frontend_counters(&idle_before, &[], &idle_after, 0);
    assert_eq!(idle.template_republications.count, Some(0.0));
    assert_eq!(idle.template_republications.unavailable_reason, None);
    assert_eq!(idle.job_deliveries.count, Some(0.0));

    // A scrape that failed, at either end: unknown, with the scrape's error.
    let failed = MetricsScrape {
        instance_id: "load-fe-1".into(),
        ok: false,
        error: Some("connection refused".into()),
        ..Default::default()
    };
    for (from, to) in [(&idle_before, &failed), (&failed, &idle_after)] {
        let unread = template_churn::frontend_counters(from, &[], to, 0);
        for delta in [&unread.template_republications, &unread.job_deliveries] {
            assert_eq!(delta.count, None);
            assert!(
                delta
                    .unavailable_reason
                    .as_deref()
                    .is_some_and(|reason| reason.contains("connection refused")),
                "{delta:?}"
            );
        }
        assert!(unread.refreshes_by_trigger.is_err());
    }
    let unread = template_churn::frontend_counters(&idle_before, &[], &failed, 0);

    // A server without the series: its scrape succeeds and declares neither
    // family. Unknown, not zero.
    let old_before = scraped("load-fe-1", "qbit_prism_up 1\n");
    let old_after = scraped("load-fe-1", "qbit_prism_up 1\n");
    let old = template_churn::frontend_counters(&old_before, &[], &old_after, 0);
    for delta in [&old.template_republications, &old.job_deliveries] {
        assert_eq!(delta.count, None);
        assert!(
            delta
                .unavailable_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("did not export")),
            "{delta:?}"
        );
    }

    // A counter that went backwards with no restart recorded, and a restart
    // no scrape bracketed: unknown.
    let reset = template_churn::frontend_counters(&after, &[], &before, 0);
    assert_eq!(reset.template_republications.count, None);
    assert_eq!(reset.job_deliveries.count, None);
    let unbracketed = template_churn::frontend_counters(&before, &[], &after, 1);
    assert_eq!(unbracketed.template_republications.count, None);
    // A restart with a scrape on each side is two segments, summed.
    let split = measure::AckSplit {
        end_of_previous: after.clone(),
        start_of_next: scraped("load-fe-0", &metrics_body(&[("initial", "full", 1)], 3)),
    };
    let restarted = scraped(
        "load-fe-0",
        &metrics_body(&[("initial", "full", 1), ("template", "cached", 4)], 30),
    );
    let across = template_churn::frontend_counters(&before, &[&split], &restarted, 1);
    assert_eq!(across.template_republications.count, Some(5.0 + 4.0));
    assert_eq!(across.job_deliveries.count, Some(60.0 + 27.0));

    // The block: a total is the frontends' sum only when every frontend is
    // known. With one unread it is unknown and names the frontend; the
    // frontend that was read keeps its number.
    let block = phase(vec![republished.clone(), unread]).report(&[]);
    let republications = &block["server_republications"];
    assert!(republications["total"]["count"].is_null(), "{block}");
    assert!(republications["total"]["per_minute"].is_null(), "{block}");
    let reason = republications["total"]["unavailable_reason"]
        .as_str()
        .unwrap();
    assert!(
        reason.contains("load-fe-1") && reason.contains("connection refused"),
        "{reason}"
    );
    assert_eq!(republications["frontends"][0]["count"], 5.0);
    assert_eq!(republications["frontends"][0]["per_minute"], 10.0);
    assert!(republications["frontends"][1]["count"].is_null());
    assert!(republications["frontends"][1]["per_minute"].is_null());
    assert!(republications["frontends"][1]["unavailable_reason"].is_string());
    assert!(republications["frontends"][1]["refreshes_by_trigger"].is_null());
    assert!(block["job_deliveries"]["total"]["count"].is_null());
    assert_eq!(block["job_deliveries"]["frontends"][0]["count"], 60.0);

    // With both read, the total is their sum, and a frontend's zero counts
    // as zero.
    let block = phase(vec![republished.clone(), idle.clone()]).report(&[]);
    assert_eq!(block["server_republications"]["total"]["count"], 5.0);
    assert_eq!(block["server_republications"]["total"]["per_minute"], 10.0);
    assert!(block["server_republications"]["total"]["unavailable_reason"].is_null());
    assert_eq!(block["server_republications"]["frontends"][1]["count"], 0.0);
    assert_eq!(block["job_deliveries"]["total"]["count"], 60.0);
    assert_eq!(block["node"]["template_changes"], 6);
    assert_eq!(block["node"]["template_changes_per_minute"], 12.0);
    assert_eq!(block["node"]["configured_changes_per_minute"], 12.0);
    assert_eq!(block["window"]["seconds"], 30.0);
    assert_eq!(
        block["job_table"]["growth"],
        json!({"rows": 240, "total_relation_bytes": 32_768})
    );
    assert!(block["job_table"]["unavailable_reason"].is_null());
    // No frontend at all is not a total of zero either.
    assert_eq!(phase(vec![]).template_republications().count, None);

    // A run without churn reads real zeros: the node made no change and the
    // frontends republished nothing.
    let mut quiet = phase(vec![idle]);
    quiet.node = NodeChanges::Fake {
        configured_changes_per_minute: 0.0,
        changes: 0,
    };
    let block = quiet.report(&[]);
    assert_eq!(block["node"]["configured_changes_per_minute"], 0.0);
    assert_eq!(block["node"]["template_changes"], 0);
    assert_eq!(block["node"]["template_changes_per_minute"], 0.0);
    assert!(block["node"]["unavailable_reason"].is_null());
    assert_eq!(block["server_republications"]["total"]["count"], 0.0);

    // A job table that could not be read at one end has no growth, and says
    // why; a real node's changes are not counted, and say so.
    let mut unread_table = phase(vec![republished]);
    unread_table.job_table_end = Err("qbit_prism_jobs could not be read: timeout".into());
    unread_table.node = NodeChanges::Real;
    let block = unread_table.report(&[]);
    assert_eq!(block["job_table"]["start"]["rows"], 100);
    assert!(block["job_table"]["end"].is_null());
    assert!(block["job_table"]["growth"].is_null());
    assert!(block["job_table"]["unavailable_reason"]
        .as_str()
        .is_some_and(|reason| reason.contains("timeout")));
    assert!(block["node"]["template_changes"].is_null());
    assert!(block["node"]["unavailable_reason"].is_string());
    assert_eq!(block["node"]["configured_changes_per_minute"], 0.0);
}

/// Set `pointer` in `target`, creating objects on the way; a numeric key
/// indexes an existing array.
fn set_pointer(target: &mut Value, pointer: &str, value: Value) {
    let mut node = target;
    let keys: Vec<&str> = pointer.trim_start_matches('/').split('/').collect();
    for key in &keys[..keys.len() - 1] {
        node = match node {
            Value::Array(items) => &mut items[key.parse::<usize>().unwrap()],
            _ => node
                .as_object_mut()
                .unwrap()
                .entry(key.to_string())
                .or_insert_with(|| json!({})),
        };
    }
    node[keys[keys.len() - 1]] = value;
}

/// One counted run per build whose report states `settings` and nothing
/// else. `predating` builds are the ones the driver ran without the flag.
fn runs_reporting(
    settings: &[compare::ExpectedSetting],
    predating: &[&str],
) -> (Manifest, Vec<LoadedRun>) {
    let labels = ["base", "candidate"];
    let builds: Vec<Value> = labels
        .iter()
        .map(|label| {
            let dropped: &[&str] = if predating.contains(label) {
                &[FLAG]
            } else {
                &[]
            };
            json!({
                "label": label, "ref": label, "commit": label,
                "dropped_legacy_flags": dropped,
            })
        })
        .collect();
    let listed: Vec<Value> = labels
        .iter()
        .map(|label| {
            json!({
                "id": format!("{label}-r1"), "build": label, "repeat": 1,
                "dir": format!("runs/{label}-r1"), "exit_code": 0,
                "load_before": 0.5, "load_max": 4.0, "mem_available_min_mib": 30_000,
            })
        })
        .collect();
    let manifest: Manifest = serde_json::from_value(json!({
        "schema": compare::MANIFEST_SCHEMA,
        "preset": {"name": CHURN_PRESET, "sha256": "ab"},
        "builds": builds,
        "runs": listed,
    }))
    .unwrap();
    let mut report = json!({"phases": [{"name": "warm_up"}, {"name": "steady_state"}]});
    for setting in settings {
        set_pointer(&mut report, setting.pointer, setting.value.clone());
    }
    let runs = manifest
        .runs
        .iter()
        .map(|run| LoadedRun {
            run: run.clone(),
            report: Some(report.clone()),
            excluded: None,
        })
        .collect();
    (manifest, runs)
}

#[test]
fn runs_that_differ_only_in_churn_are_different_workloads() -> Result<()> {
    let base = Preset::load(&preset::presets_dir().join(format!("{BASE_PRESET}.json")))?;
    let churn = Preset::load(&preset::presets_dir().join(format!("{CHURN_PRESET}.json")))?;
    // The pair differs in the one flag, so the difference between their
    // numbers is that flag's cost.
    let differing: Vec<&String> = base
        .args
        .keys()
        .filter(|flag| base.args[*flag] != churn.args[*flag])
        .collect();
    assert_eq!(differing, [FLAG]);
    assert_eq!(base.args[FLAG], 0);
    assert_eq!(churn.args[FLAG], 12);
    // The churn preset measures and does not judge: on demand only, every
    // budget that can be null is null, and no phase can reach its shortfall
    // bound, which is above every offer the run makes.
    assert_eq!(churn.schedule, preset::Schedule::Manual);
    let gates = &churn.gates;
    assert_eq!(
        (
            gates.max_rejected_valid_shares,
            gates.max_unanswered_submits,
            gates.tip_last_notify_p99_budget_ms,
            gates.tip_last_notify_median_budget_ms,
            gates.churn_tip_last_notify_p99_budget_ms,
            gates.churn_tip_last_notify_median_budget_ms,
            gates.new_session_first_job_p99_budget_ms,
        ),
        (None, None, None, None, None, None, None)
    );
    assert!(!gates.d1_verdict_table);
    let offers: f64 = compare::expected_phases(&churn.args)?
        .iter()
        .map(|phase| phase.seconds as f64 * phase.rate)
        .sum();
    assert!(
        gates.max_shortfall as f64 > offers,
        "{} against {offers}",
        gates.max_shortfall
    );

    // The comparison holds every counted run to the rate its preset pins,
    // where the side report states the rate the node ran with.
    let rate_of = |settings: &[compare::ExpectedSetting]| -> Value {
        let found: Vec<&compare::ExpectedSetting> = settings
            .iter()
            .filter(|setting| setting.flags.contains(&FLAG))
            .collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].pointer, CONFIGURED_RATE_POINTER);
        found[0].value.clone()
    };
    let expected_base = compare::expected_settings(&base.args)?;
    let expected_churn = compare::expected_settings(&churn.args)?;
    assert_eq!(rate_of(&expected_base), json!(0.0));
    assert_eq!(rate_of(&expected_churn), json!(12.0));

    // Runs of the churn preset that churned are its workload...
    let (manifest, runs) = runs_reporting(&expected_churn, &[]);
    assert_eq!(
        compare::setting_mismatches(&manifest, &runs, &expected_churn),
        Vec::<String>::new()
    );
    // ... and runs that did not churn are not, though nothing else differs.
    let (manifest, runs) = runs_reporting(&expected_base, &[]);
    let found = compare::setting_mismatches(&manifest, &runs, &expected_churn);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0].contains("did not drive the pinned workload")
            && found[0].contains(CONFIGURED_RATE_POINTER)
            && found[0].contains("12"),
        "{found:?}"
    );
    // The other way round: a churning run is never the base preset's.
    let (manifest, runs) = runs_reporting(&expected_churn, &[]);
    assert_eq!(
        compare::setting_mismatches(&manifest, &runs, &expected_base).len(),
        1
    );
    // One churning run among the others is enough.
    let (manifest, mut runs) = runs_reporting(&expected_base, &[]);
    set_pointer(
        runs[1].report.as_mut().unwrap(),
        CONFIGURED_RATE_POINTER,
        json!(12.0),
    );
    let found = compare::setting_mismatches(&manifest, &runs, &expected_base);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("candidate-r1"), "{found:?}");

    // A report without the block cannot be shown to be the workload.
    let (manifest, mut runs) = runs_reporting(&expected_base, &[]);
    runs[0].report.as_mut().unwrap()["phases"][0]
        .as_object_mut()
        .unwrap()
        .remove("template_churn");
    let found = compare::setting_mismatches(&manifest, &runs, &expected_base);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(
        found[0].contains("does not report") && found[0].contains(FLAG),
        "{found:?}"
    );
    // Unless its build predates the flag: the driver left the flag off only
    // because that build served one template per tip anyway.
    let (manifest, mut runs) = runs_reporting(&expected_base, &["base"]);
    runs[0].report.as_mut().unwrap()["phases"][0]
        .as_object_mut()
        .unwrap()
        .remove("template_churn");
    assert_eq!(
        compare::setting_mismatches(&manifest, &runs, &expected_base),
        Vec::<String>::new()
    );
    Ok(())
}

/// `target/<profile>`, the directory this test binary's `deps` sits in.
fn profile_dir() -> Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let deps = exe.parent().context("test binary has no directory")?;
    Ok(deps
        .parent()
        .context("test binary's deps directory has no parent")?
        .to_owned())
}

/// Build the debug server beside this test binary and return its path, as
/// `load_smoke.rs` does and for its reasons: the nested build selects
/// `qbit-prism-load` beside the server and drops the variables `cargo test`
/// sets for this process only, so neither build invalidates the other.
fn build_server() -> Result<PathBuf> {
    let profile = profile_dir()?;
    let target = profile
        .parent()
        .context("profile directory has no parent")?;
    let mut command = std::process::Command::new(env!("CARGO"));
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy().into_owned();
        if [
            "CARGO_PKG_",
            "CARGO_MANIFEST_",
            "CARGO_CRATE_",
            "CARGO_BIN_",
            "CARGO_PRIMARY_PACKAGE",
            "CARGO_TARGET_TMPDIR",
        ]
        .iter()
        .any(|prefix| name.starts_with(prefix))
        {
            command.env_remove(name);
        }
    }
    let status = command
        .args([
            "build",
            "--locked",
            "-p",
            "qbit-prism-load",
            "-p",
            "qbit-prism-server",
            "--bin",
            "qbit-prism-server",
        ])
        .env("CARGO_TARGET_DIR", target)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .context("running cargo build for qbit-prism-server")?;
    ensure!(status.success(), "cargo build qbit-prism-server: {status}");
    let server = profile.join("qbit-prism-server");
    ensure!(server.is_file(), "{} was not built", server.display());
    Ok(server)
}

/// A scratch directory removed on drop.
struct TempDir {
    path: PathBuf,
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn tempdir() -> Result<TempDir> {
    let path = std::env::temp_dir().join(format!("prism-load-churn-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&path)?;
    Ok(TempDir { path })
}

/// The node's poll interval in the end-to-end runs, in seconds, and the
/// churning run's rate: one change a second, so every poll that fetches a
/// template finds one it has not published.
const POLL_SECONDS: &str = "1";
const CHURN_PER_MINUTE: f64 = 60.0;

/// One small harness run at `rate` template changes a minute; its exit code
/// and side report.
async fn small_run(server: &std::path::Path, pg_bin: &str, rate: f64) -> Result<(i32, Value)> {
    let out = tempdir()?;
    let words: Vec<std::ffi::OsString> = [
        "qbit-prism-load",
        "--plan",
        "tips",
        "--frontends",
        "1",
        "--sessions",
        "20",
        "--window-shares",
        "2000",
        "--rate",
        "5",
        "--warmup-seconds",
        "15",
        "--external-tips",
        "1",
        "--replication",
        "none",
        "--blockpoll-seconds",
        POLL_SECONDS,
        "--min-mem-available-mib",
        "1024",
        // A debug server from whatever tree the test runs in: never
        // capacity evidence, and the tips plan writes no artifact.
        "--allow-debug-server",
        "--allow-dirty-tree",
        "--allow-unverified-server-revision",
    ]
    .into_iter()
    .map(Into::into)
    .chain([
        "--template-changes-per-minute".into(),
        rate.to_string().into(),
        "--server-bin".into(),
        server.into(),
        "--pg-bin-dir".into(),
        pg_bin.into(),
        "--out".into(),
        out.path.clone().into(),
    ])
    .collect();
    let args = Args::try_parse_from(words)?;
    args.validate()?;
    let exit = run::execute(args).await?;
    let text = std::fs::read_to_string(out.path.join("load-harness-report.json"))?;
    Ok((exit, serde_json::from_str(&text)?))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_debug_frontend_republishes_on_the_same_tip_only_when_the_node_churns() -> Result<()> {
    let Some(pg_bin) = test_gate::pg_bin_dir(test_gate::site!())? else {
        return Ok(());
    };
    let server = build_server()?;
    for rate in [CHURN_PER_MINUTE, 0.0] {
        let started = Instant::now();
        let (exit, report) = small_run(&server, &pg_bin, rate).await?;
        let phases = report["phases"].as_array().context("phases")?;
        assert_eq!(phases.len(), 1, "the tips plan is warm-up only");
        let block = &phases[0]["template_churn"];
        eprintln!(
            "--template-changes-per-minute {rate}, --blockpoll-seconds {POLL_SECONDS}, harness \
             run {:?}:\n{}",
            started.elapsed(),
            serde_json::to_string_pretty(block)?
        );
        assert_eq!(
            exit, 0,
            "the run completed and reconciled: {}",
            report["aborted"]
        );

        // The rate reached the node through the real entry, and the report
        // states the rate the node ran with where the comparison reads it.
        assert_eq!(
            report.pointer(CONFIGURED_RATE_POINTER),
            Some(&json!(rate)),
            "{block}"
        );
        let window = block["window"]["seconds"].as_f64().context("window")?;
        assert!(
            window >= phases[0]["duration_seconds"].as_f64().context("duration")?,
            "the window holds the phase: {block}"
        );
        let changes = block["node"]["template_changes"]
            .as_u64()
            .context("node changes")?;
        let republications = &block["server_republications"];
        assert!(
            republications["total"]["unavailable_reason"].is_null(),
            "{block}"
        );
        let republished = republications["total"]["count"]
            .as_f64()
            .context("republications")?;
        let frontends = republications["frontends"]
            .as_array()
            .context("frontends")?;
        assert_eq!(frontends.len(), 1);
        assert_eq!(frontends[0]["instance_id"], "load-fe-0");
        assert_eq!(frontends[0]["count"].as_f64(), Some(republished));
        let by_trigger = frontends[0]["refreshes_by_trigger"]
            .as_object()
            .context("refreshes by trigger")?;
        assert_eq!(by_trigger["template"].as_f64(), Some(republished));
        // A refresh for the one external tip is a tip refresh, whatever the
        // template did under it, and is not among them. (Whether the debug
        // server publishes that tip inside the window is the host's speed,
        // not this test's subject.)
        assert!(
            by_trigger.get("tip").and_then(Value::as_f64).unwrap_or(0.0) <= 1.0,
            "{block}"
        );

        if rate > 0.0 {
            // One change a second over the window, give or take the part
            // of a period lost at each of its ends and at the tip between
            // them, where the schedule starts again.
            assert!(
                (changes as f64 - window * rate / 60.0).abs() <= 2.0,
                "{changes} changes in {window} s: {block}"
            );
            // The server republished on the same tip, for the template and
            // for nothing else, and never more often than the node gave it
            // a template to publish (the changes in the window, and the one
            // before it that a poll inside it saw). How many of its polls a
            // debug server finishes in 15 s is the host's speed.
            assert!(republished >= 1.0, "{block}");
            assert!(republished <= changes as f64 + 1.0, "{block}");
            // Each republication sent the sessions new work, built from the
            // changed template.
            assert!(
                block["job_deliveries"]["total"]["count"].as_f64() >= Some(1.0),
                "{block}"
            );
        } else {
            // No churn, and both zeros are measured ones.
            assert_eq!(changes, 0, "{block}");
            assert_eq!(block["node"]["template_changes_per_minute"], 0.0);
            assert_eq!(republished, 0.0, "{block}");
            assert_eq!(republications["total"]["per_minute"], 0.0);
        }

        // Deliveries and the job table were read either way: a number,
        // never a gap.
        let deliveries = &block["job_deliveries"]["total"];
        assert!(deliveries["count"].as_f64().is_some(), "{block}");
        assert!(deliveries["unavailable_reason"].is_null(), "{block}");
        let table = &block["job_table"];
        assert!(table["unavailable_reason"].is_null(), "{block}");
        for end in ["start", "end"] {
            assert!(table[end]["rows"].as_i64().is_some(), "{block}");
            assert!(
                table[end]["total_relation_bytes"].as_i64() > Some(0),
                "{block}"
            );
            assert!(table[end]["read_at"].is_string(), "{block}");
        }
        assert_eq!(
            table["growth"]["rows"].as_i64(),
            Some(table["end"]["rows"].as_i64().unwrap() - table["start"]["rows"].as_i64().unwrap())
        );
        // The phase's one tip, with the figure the run already reports.
        let tips = block["tip_to_notify"]["tips"].as_array().context("tips")?;
        assert_eq!(tips.len(), 1, "{block}");
        assert_eq!(
            tips[0]["tip"],
            report["time_to_usable_work"]["tips"][0]["tip"]
        );
        assert_eq!(
            tips[0]["all_sessions_milliseconds"],
            report["time_to_usable_work"]["tips"][0]["all_sessions_milliseconds"]
        );
        // The node's record of tips holds no template change.
        let tips_recorded = report["node"]["tip_changes"]
            .as_array()
            .context("tip changes")?;
        assert_eq!(tips_recorded.len(), 2, "bootstrap and the one external tip");
    }
    Ok(())
}
