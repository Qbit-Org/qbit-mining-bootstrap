//! Template churn (`--template-changes-per-minute`): the fake node's template
//! changing on an unchanged tip, the rate's validation at entry, the side
//! report's block for it, and its place in what makes two runs one workload.
//!
//! Four tests need PostgreSQL 16 and are gated on `PRISM_TEST_PG_BIN_DIR`.
//! Three are about the block's own job-table reads, each against a managed
//! primary with no load: the reads stay out of a phase's database counters;
//! a read that fails half way still publishes its WAL before them; and a
//! read its time limit cuts off leaves no connection of the pool inside a
//! transaction. The fourth runs the harness end to end against a debug
//! `qbit-prism-server` and a managed cluster, as `load_smoke.rs` does: one
//! frontend and 20 sessions for 15 s, twice, once with the node churning and
//! once without.

use anyhow::{ensure, Context, Result};
use clap::Parser;
use qbit_prism_load::{
    cli::Args,
    cluster::{self, ManagedPostgres, Replication},
    compare::{self, LoadedRun, Manifest},
    measure::{self, CounterDelta, JobTableRead, JobTableReading, MetricsScrape},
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
use sqlx::{postgres::PgPoolOptions, PgPool};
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
async fn changes_counted_up_to_an_instant_do_not_move_when_later_tips_are_minted() -> Result<()> {
    let churn = TemplateChurn::new(MAX_TEMPLATE_CHANGES_PER_MINUTE)?;
    let period = Duration::from_millis(100);
    let node = NodeState::with_churn(BITS, "addr", false, churn);
    let bootstrap = node.tip_changes().pop().context("the bootstrap tip")?;
    let from = bootstrap.monotonic;

    // An interval that ends now, on the first tip.
    tokio::time::sleep(period * 3 + Duration::from_millis(50)).await;
    let to = Instant::now();
    let counted = node.template_changes_between(from, to);
    let listed = node.template_changes_until(to);
    assert_eq!(counted, churn.changes_after(to - from));
    assert!(counted >= 3, "three periods passed: {counted}");
    assert_eq!(listed.len() as u64, counted);

    // The node goes on: two more tips, each with changes of its own, and
    // more changes on the first tip between `to` and the tip that replaced
    // it. None of them belongs to the interval that ended at `to`.
    tokio::time::sleep(period * 2 + Duration::from_millis(50)).await;
    let second = node.mint_external_block();
    tokio::time::sleep(period * 3 + Duration::from_millis(50)).await;
    let third = node.mint_external_block();
    tokio::time::sleep(period * 2 + Duration::from_millis(50)).await;
    let now = Instant::now();
    assert_eq!(node.template_changes_between(from, to), counted);
    let listed_again = node.template_changes_until(to);
    assert_eq!(listed_again.len() as u64, counted);
    for (before, after) in listed.iter().zip(&listed_again) {
        assert_eq!(
            (before.count, before.on_tip, before.monotonic, &before.tip),
            (after.count, after.on_tip, after.monotonic, &after.tip)
        );
        assert!(after.monotonic <= to);
        assert_eq!(after.tip, bootstrap.hash);
    }
    // An interval that ended before any of this is as it was, too.
    let early = from + period + Duration::from_millis(50);
    assert_eq!(node.template_changes_between(from, early), 1);
    assert_eq!(node.template_changes_until(early).len(), 1);
    // An instant before the node existed has no change at all.
    assert!(node
        .template_changes_until(from - Duration::from_secs(1))
        .is_empty());

    // The later changes are counted where they fall: after `to`, on all
    // three tips, and the whole record is the two intervals together.
    let later = node.template_changes_between(to, now);
    let everything = node.template_changes_until(now);
    assert_eq!(everything.len() as u64, counted + later);
    assert!(later >= 2 + 3 + 2 - 2, "{later} changes after the interval");
    for tip in [&second, &third] {
        assert!(
            everything.iter().any(|change| change.tip == tip.hash),
            "the tip at height {} made changes of its own",
            tip.height
        );
    }
    assert!(everything[counted as usize..]
        .iter()
        .all(|change| change.monotonic > to && change.monotonic <= now));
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

/// A read of the job table that published its statistics.
fn read_of(reading: Result<JobTableReading, String>) -> JobTableRead {
    JobTableRead {
        reading,
        statistics_published: Ok(()),
    }
}

/// The block of a run's only phase, with no tips.
fn block_of(phase: &PhaseChurn) -> Value {
    template_churn::reports(&[(phase, &[])]).remove(0)
}

fn phase(frontends: Vec<FrontendCounters>) -> PhaseChurn {
    PhaseChurn {
        window_seconds: 30.0,
        job_table_reads_seconds: 50.0,
        node: NodeChanges::Fake {
            configured_changes_per_minute: 12.0,
            changes: 6,
        },
        frontends,
        job_table_start: read_of(Ok(reading(100, 65_536))),
        job_table_end: read_of(Ok(reading(340, 98_304))),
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
    let block = block_of(&phase(vec![republished.clone(), unread]));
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
    let block = block_of(&phase(vec![republished.clone(), idle.clone()]));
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
    let block = block_of(&quiet);
    assert_eq!(block["node"]["configured_changes_per_minute"], 0.0);
    assert_eq!(block["node"]["template_changes"], 0);
    assert_eq!(block["node"]["template_changes_per_minute"], 0.0);
    assert!(block["node"]["unavailable_reason"].is_null());
    assert_eq!(block["server_republications"]["total"]["count"], 0.0);

    // A job table that could not be read at one end has no growth, and says
    // why; a real node's changes are not counted, and say so.
    let mut unread_table = phase(vec![republished]);
    unread_table.job_table_end = read_of(Err("qbit_prism_jobs could not be read: timeout".into()));
    unread_table.node = NodeChanges::Real;
    let block = block_of(&unread_table);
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

#[test]
fn every_rate_is_over_the_scrapes_window_however_long_the_job_table_reads_took() {
    // One frontend that republished 5 times and delivered 60 jobs between
    // its two scrapes, 30 s apart, while the node changed its template 6
    // times. The job table was read before the first scrape and after the
    // last, and those reads were 50 s apart.
    let before = scraped(
        "load-fe-0",
        &metrics_body(&[("initial", "full", 1), ("template", "cached", 3)], 40),
    );
    let after = scraped(
        "load-fe-0",
        &metrics_body(&[("initial", "full", 1), ("template", "cached", 8)], 100),
    );
    let counters = || template_churn::frontend_counters(&before, &[], &after, 0);
    let rates = |block: &Value| {
        [
            block["node"]["template_changes_per_minute"].clone(),
            block["server_republications"]["total"]["per_minute"].clone(),
            block["server_republications"]["frontends"][0]["per_minute"].clone(),
            block["job_deliveries"]["total"]["per_minute"].clone(),
            block["job_deliveries"]["frontends"][0]["per_minute"].clone(),
        ]
    };
    let measured = phase(vec![counters()]);
    assert_eq!(
        (measured.window_seconds, measured.job_table_reads_seconds),
        (30.0, 50.0)
    );
    let block = block_of(&measured);
    // Each rate is its count over the 30 s the counts were taken in: the
    // node's 6 changes, the frontend's 5 republications and 60 deliveries.
    assert_eq!(
        rates(&block),
        [
            json!(12.0),
            json!(10.0),
            json!(10.0),
            json!(120.0),
            json!(120.0)
        ]
    );
    // The block gives both intervals, each under the figures it belongs to.
    assert_eq!(block["window"]["seconds"], 30.0);
    assert_eq!(block["job_table"]["between_reads"]["seconds"], 50.0);
    for clock in [
        &block["window"]["clock"],
        &block["job_table"]["between_reads"]["clock"],
    ] {
        assert!(clock
            .as_str()
            .is_some_and(|clock| clock.contains("monotonic")));
    }

    // A job table that takes long to scan makes the reads' interval longer
    // and changes no rate: the same counts over the same scrapes.
    let mut slow_scans = phase(vec![counters()]);
    slow_scans.job_table_reads_seconds = 90.0;
    let slow = block_of(&slow_scans);
    assert_eq!(rates(&slow), rates(&block));
    assert_eq!(slow["window"]["seconds"], 30.0);
    assert_eq!(slow["job_table"]["between_reads"]["seconds"], 90.0);
    assert_eq!(slow["node"], block["node"]);
    assert_eq!(
        slow["server_republications"],
        block["server_republications"]
    );
    assert_eq!(slow["job_deliveries"], block["job_deliveries"]);
    // The scrapes' window is what a rate follows.
    let mut longer_window = phase(vec![counters()]);
    longer_window.window_seconds = 60.0;
    assert_eq!(
        rates(&block_of(&longer_window)),
        [json!(6.0), json!(5.0), json!(5.0), json!(60.0), json!(60.0)]
    );
}

#[test]
fn a_phases_block_lists_every_tip_minted_in_it_with_the_figure_the_run_reports() {
    // The warm-up tips, as `time_to_usable_work` reports them: one every
    // session was served on, one with sessions left out, and a third the
    // report does not list at all.
    let usable_work = json!({"tips": [
        {"tip": "w1", "height": 101, "all_sessions_milliseconds": 600.0,
         "all_sessions_unavailable_reason": null},
        {"tip": "w2", "height": 102, "all_sessions_milliseconds": null,
         "all_sessions_unavailable_reason": "3 of 100 sessions got no usable work"},
    ]});
    let minted = [
        ("w1".to_owned(), 101),
        ("w2".to_owned(), 102),
        ("w3".to_owned(), 103),
    ];
    let warm_up = template_churn::all_sessions_tip_figures(&minted, &usable_work);

    // A churn phase's own tips, as its tip delivery has them: computed by
    // the function the churn section is computed by, over two tips. Every
    // session connected at the first was served on it; one connected at the
    // second never was.
    let t = Instant::now();
    let at = |ms: u64| t + Duration::from_millis(ms);
    let tip_at = |hash: &str, height: u64, ms: u64| qbit_prism_load::node::TipChange {
        hash: hash.to_owned(),
        height,
        origin: TipOrigin::External,
        monotonic: at(ms),
        wall: chrono::Utc::now(),
    };
    let opened = |session: usize| qbit_prism_load::client::ConnectionOpened {
        session,
        frontend: 0,
        started: at(0),
        ready: at(10),
        cause: "initial".into(),
    };
    let sighting = |session: usize, tip: &str, ms: u64| qbit_prism_load::client::TipSighting {
        session,
        frontend: 0,
        tip: tip.to_owned(),
        at: at(ms),
    };
    let churn_tips = [tip_at("c1", 104, 1_000), tip_at("c2", 105, 5_000)];
    let delivery = qbit_prism_load::churn::tip_delivery_over(
        &churn_tips,
        &churn_tips,
        &[opened(0), opened(1), opened(2)],
        &[],
        &[
            sighting(0, "c1", 1_200),
            sighting(1, "c1", 1_900),
            sighting(2, "c1", 1_400),
            sighting(0, "c2", 5_300),
            sighting(1, "c2", 5_100),
        ],
        at(9_000),
    );
    let churn = template_churn::connected_at_tip_figures(&delivery);
    assert_eq!(churn.len(), 2);

    // The block of a phase that minted all five.
    let both: Vec<template_churn::TipFigure> = warm_up.iter().chain(&churn).cloned().collect();
    let block = template_churn::reports(&[(&phase(vec![]), &both)]).remove(0);
    let listed = block["tip_to_notify"]["tips"].as_array().unwrap();
    assert_eq!(listed.len(), 5, "{block}");
    // A warm-up tip keeps the figure and the reason `time_to_usable_work`
    // gives it, and says that is where it is from.
    for (index, reported) in usable_work["tips"].as_array().unwrap().iter().enumerate() {
        assert_eq!(listed[index]["reported_in"], "time_to_usable_work.tips");
        for key in [
            "tip",
            "height",
            "all_sessions_milliseconds",
            "all_sessions_unavailable_reason",
        ] {
            assert_eq!(
                listed[index][key], reported[key],
                "{key}: {}",
                listed[index]
            );
        }
    }
    assert_eq!(listed[0]["all_sessions_milliseconds"], 600.0);
    assert!(listed[1]["all_sessions_milliseconds"].is_null());
    // One the report does not list has no figure, and says so.
    assert_eq!(listed[2]["tip"], "w3");
    assert!(listed[2]["all_sessions_milliseconds"].is_null());
    assert!(listed[2]["all_sessions_unavailable_reason"]
        .as_str()
        .is_some_and(|reason| reason.contains("does not list this tip")));
    // A churn tip keeps every figure its phase's tip delivery gives it,
    // under the same names, and says that is where it is from.
    for (index, reported) in delivery["tips"].as_array().unwrap().iter().enumerate() {
        let tip = &listed[3 + index];
        assert_eq!(tip["reported_in"], "churn.tip_delivery.tips");
        for key in [
            "tip",
            "height",
            "last_served_milliseconds",
            "connected_at_tip",
            "served",
            "left_before_served",
            "unserved",
        ] {
            assert_eq!(tip[key], reported[key], "{key}: {tip}");
        }
        // The two figures are over different sessions: neither kind of tip
        // carries the other's.
        assert!(tip.get("all_sessions_milliseconds").is_none(), "{tip}");
    }
    assert_eq!(
        (&listed[3]["tip"], &listed[3]["last_served_milliseconds"]),
        (&json!("c1"), &json!(900.0))
    );
    assert_eq!(
        (
            listed[3]["connected_at_tip"].as_u64(),
            listed[3]["served"].as_u64()
        ),
        (Some(3), Some(3))
    );
    // The second tip left a connected session unserved: no figure, and the
    // count that says why.
    assert_eq!(listed[4]["tip"], "c2");
    assert!(listed[4]["last_served_milliseconds"].is_null());
    assert_eq!(listed[4]["unserved"], 1);
    assert!(listed[0].get("last_served_milliseconds").is_none());

    // A churn phase with no warm-up tip of its own lists its churn tips,
    // and a phase with neither lists none.
    let block = template_churn::reports(&[(&phase(vec![]), &churn)]).remove(0);
    assert_eq!(
        block["tip_to_notify"]["tips"].as_array().map(Vec::len),
        Some(2)
    );
    assert!(template_churn::connected_at_tip_figures(&json!({"tips": []})).is_empty());
    assert!(template_churn::all_sessions_tip_figures(&[], &usable_work).is_empty());
}

#[test]
fn a_failed_or_unpublished_job_table_read_is_marked_and_logged() {
    let frontend = || {
        let scrape = scraped("load-fe-0", &metrics_body(&[("initial", "full", 1)], 10));
        template_churn::frontend_counters(&scrape, &[], &scrape, 0)
    };
    let counters = |block: &Value| block["job_table"]["phase_database_counters"].clone();

    // Both reads clean: nothing to log, and the phase's WAL records, bytes
    // and full-page images are shown free of the reads.
    let clean = phase(vec![frontend()]);
    for (which, read) in [
        ("start", &clean.job_table_start),
        ("end", &clean.job_table_end),
    ] {
        assert!(template_churn::read_warnings("warm_up", which, read).is_empty());
    }
    let block = block_of(&clean);
    assert_eq!(counters(&block)["clean_of_job_table_reads"], true);
    assert!(counters(&block)["unavailable_reason"].is_null());
    for end in ["start", "end"] {
        let read = &block["job_table"]["reads"][end];
        assert_eq!(read["read"], true, "{block}");
        assert_eq!(read["statistics_published"], true, "{block}");
        assert!(
            read["unavailable_reason"].is_null() && read["statistics_unpublished_reason"].is_null()
        );
    }
    // The block says which figures that covers, and which it does not.
    let kept = counters(&block)["kept_clean_of_the_reads"]
        .as_str()
        .unwrap()
        .to_owned();
    let not_kept = counters(&block)["not_kept_clean_of_the_reads"]
        .as_str()
        .unwrap()
        .to_owned();
    for figure in ["records", "bytes", "full_page_images"] {
        assert!(kept.contains(figure), "{kept}");
    }
    for figure in ["writes", "syncs", "checkpoints", "fewer WAL records"] {
        assert!(not_kept.contains(figure), "{not_kept}");
    }

    // A start read whose scan failed but which published its statistics:
    // logged, no start figure and no growth, and the counters still clean,
    // because what the scan wrote was published before they were read.
    let mut failed = phase(vec![frontend()]);
    failed.job_table_start = read_of(Err(
        "qbit_prism_jobs could not be read: canceling statement due to statement timeout".into(),
    ));
    let warnings = template_churn::read_warnings("steady_state", "start", &failed.job_table_start);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].contains("steady_state")
            && warnings[0].contains("start read of the job table failed")
            && warnings[0].contains("statement timeout"),
        "{warnings:?}"
    );
    let block = block_of(&failed);
    assert_eq!(block["job_table"]["reads"]["start"]["read"], false);
    assert!(block["job_table"]["reads"]["start"]["unavailable_reason"]
        .as_str()
        .is_some_and(|reason| reason.contains("statement timeout")));
    assert!(block["job_table"]["start"].is_null() && block["job_table"]["growth"].is_null());
    assert!(block["job_table"]["unavailable_reason"].is_string());
    assert_eq!(counters(&block)["clean_of_job_table_reads"], true);

    // A start read that could not publish its statistics, whether or not it
    // read the table: logged, and this phase's counters cannot be shown
    // clean. A reading it did take is still reported.
    for reading in [
        Ok(reading(100, 65_536)),
        Err("qbit_prism_jobs could not be read: the read did not finish within 15 s".to_owned()),
    ] {
        let scanned = reading.is_ok();
        let mut unpublished = phase(vec![frontend()]);
        unpublished.job_table_start = JobTableRead {
            reading,
            statistics_published: Err("pg_stat_force_next_flush() failed: no such function".into()),
        };
        let warnings =
            template_churn::read_warnings("burst", "start", &unpublished.job_table_start);
        assert_eq!(warnings.len(), if scanned { 1 } else { 2 }, "{warnings:?}");
        let leak = warnings.last().unwrap();
        assert!(
            leak.contains("burst")
                && leak.contains("did not publish its own statistics")
                && leak.contains("no such function"),
            "{leak}"
        );
        let block = block_of(&unpublished);
        assert_eq!(block["job_table"]["reads"]["start"]["read"], scanned);
        assert_eq!(
            block["job_table"]["reads"]["start"]["statistics_published"],
            false
        );
        assert_eq!(block["job_table"]["start"].is_object(), scanned);
        assert_eq!(
            counters(&block)["clean_of_job_table_reads"],
            false,
            "{block}"
        );
        let reason = counters(&block)["unavailable_reason"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(
            reason.contains("this phase's start read") && reason.contains("no such function"),
            "{reason}"
        );
    }
}

#[test]
fn an_end_read_that_could_not_publish_marks_the_phase_after_it_and_no_other() {
    let frontend = || {
        let scrape = scraped("load-fe-0", &metrics_body(&[("initial", "full", 1)], 10));
        template_churn::frontend_counters(&scrape, &[], &scrape, 0)
    };
    let counters = |block: &Value| block["job_table"]["phase_database_counters"].clone();
    let tip = |name: &str| template_churn::TipFigure {
        tip: name.to_owned(),
        height: 101,
        delivery: template_churn::TipDelivery::AllSessions {
            milliseconds: Some(250.0),
            unavailable_reason: None,
        },
    };

    // Three phases of one run. The first one's end read could not publish
    // its statistics; every other read is clean.
    let mut first = phase(vec![frontend()]);
    first.job_table_end.statistics_published = Err("the connection was lost".into());
    let second = phase(vec![frontend()]);
    let third = phase(vec![frontend()]);
    let warnings = template_churn::read_warnings("warm_up", "end", &first.job_table_end);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let (first_tips, third_tips) = ([tip("a"), tip("b")], [tip("c")]);
    let blocks =
        template_churn::reports(&[(&first, &first_tips), (&second, &[]), (&third, &third_tips)]);
    assert_eq!(blocks.len(), 3);
    // The first phase's counters were read before that end read ran: its
    // block says the read did not publish, and its counters stay clean.
    assert_eq!(
        blocks[0]["job_table"]["reads"]["end"]["statistics_published"],
        false
    );
    assert_eq!(counters(&blocks[0])["clean_of_job_table_reads"], true);
    assert!(counters(&blocks[0])["unavailable_reason"].is_null());
    // The second phase is the one that read's WAL can land in: marked, with
    // the read and its reason named, though both its own reads are clean.
    for end in ["start", "end"] {
        assert_eq!(
            blocks[1]["job_table"]["reads"][end]["statistics_published"],
            true
        );
    }
    assert_eq!(
        counters(&blocks[1])["clean_of_job_table_reads"],
        false,
        "{}",
        blocks[1]
    );
    let reason = counters(&blocks[1])["unavailable_reason"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        reason.contains("the previous phase's end read")
            && reason.contains("the connection was lost"),
        "{reason}"
    );
    // It goes no further: the third phase follows a clean end read.
    assert_eq!(counters(&blocks[2])["clean_of_job_table_reads"], true);
    // Each phase keeps its own tips.
    let tips = |block: &Value| block["tip_to_notify"]["tips"].as_array().unwrap().len();
    assert_eq!(
        (tips(&blocks[0]), tips(&blocks[1]), tips(&blocks[2])),
        (2, 0, 1)
    );

    // A phase can carry both: the read before it and its own start read.
    let mut second = phase(vec![frontend()]);
    second.job_table_start.statistics_published = Err("no such function".into());
    let blocks = template_churn::reports(&[(&first, &[]), (&second, &[])]);
    let reason = counters(&blocks[1])["unavailable_reason"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        reason.contains("the previous phase's end read")
            && reason.contains("this phase's start read"),
        "{reason}"
    );
    // The order is the run's: the same phase last in the run has no phase
    // after it to mark, and the one before it is not marked for it.
    let blocks = template_churn::reports(&[(&third, &[]), (&first, &[])]);
    assert_eq!(counters(&blocks[0])["clean_of_job_table_reads"], true);
    assert_eq!(counters(&blocks[1])["clean_of_job_table_reads"], true);
    // A run of one phase has no read before its start read.
    assert_eq!(
        counters(&block_of(&first))["clean_of_job_table_reads"],
        true
    );
    assert!(template_churn::reports(&[]).is_empty());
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

/// Run `statements` in order on one connection and publish that backend's
/// statistics before returning, so the WAL they wrote is in `pg_stat_wal`
/// by the time anything reads it.
async fn run_and_publish(pool: &PgPool, statements: &[&str]) -> Result<()> {
    let mut connection = pool.acquire().await?;
    for statement in statements {
        sqlx::query(statement).execute(&mut *connection).await?;
    }
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&mut *connection)
        .await?;
    Ok(())
}

/// The WAL records between two counter reads.
fn wal_records(from: &measure::DatabaseCounters, to: &measure::DatabaseCounters) -> Result<i64> {
    let delta = measure::database_delta(from, to);
    delta
        .wal
        .records
        .with_context(|| format!("the WAL delta is unknown: {:?}", delta.wal))
}

/// Rows of the test's job table, in four bands of full pages: each band's
/// dead rows are pruned by the first scan after they expire, and a pruned
/// page is no longer full, so each step of the test needs pages no scan has
/// pruned.
const JOB_ROWS: i64 = 8_000;
const BANDS: i64 = 4;
const BAND: i64 = JOB_ROWS / BANDS;
/// The most WAL records that may fall between a phase's two counter reads
/// in this test without being the job-table scan's.
///
/// None of them is the harness's own: between the two reads it only reads
/// statistics views. What can fall there is the server's
/// background WAL, whatever the runner's speed: the background writer's
/// standby snapshot (at most one every 15 s, one or two records) and, if a
/// checkpoint completes just then, its checkpoint record and snapshot.
/// Eight covers one of each twice over. A slower runner makes the window
/// longer, not these records more frequent.
const BACKGROUND_WAL_RECORDS_AT_MOST: i64 = 8;
/// The control must clear that bound by this factor at least, or the test
/// says so instead of passing on a margin too thin to mean anything.
const CONTROL_MARGIN: i64 = 4;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_job_table_reads_stay_out_of_a_phases_database_counters() -> Result<()> {
    let Some(pg_bin) = test_gate::pg_bin_dir(test_gate::site!())? else {
        return Ok(());
    };
    let bin = PathBuf::from(pg_bin);
    cluster::verify_bin_dir(&bin)?;
    // The primary every managed run gets, with nothing else writing to it.
    let mut managed = ManagedPostgres::start(bin, Replication::None, 20, false)
        .await
        .context("start the managed primary")?;
    let pool = PgPool::connect(&managed.primary_url).await?;
    let outcome = job_table_reads_against(&pool).await;
    pool.close().await;
    managed.stop();
    outcome
}

async fn job_table_reads_against(pool: &PgPool) -> Result<()> {
    // Autovacuum off for the table: only a scan may prune it.
    run_and_publish(
        pool,
        &[
            "CREATE TABLE qbit_prism_jobs (job_id bigint PRIMARY KEY, payload text NOT NULL) \
             WITH (autovacuum_enabled = false)",
            &format!(
                "INSERT INTO qbit_prism_jobs \
                 SELECT g, repeat('x', 400) FROM generate_series(1, {JOB_ROWS}) g"
            ),
        ],
    )
    .await?;
    // What a pruning scan of one band writes is a count of pages, not a
    // timing: one prune record for each full page that holds dead rows. The
    // band's pages are read from the table itself, and half of them is the
    // least the scan must write (a page the background writer holds at that
    // instant is skipped, and the pages at a band's edges are shared).
    let pages: i64 = sqlx::query_scalar(
        "SELECT (pg_relation_size('qbit_prism_jobs') / current_setting('block_size')::bigint)::bigint",
    )
    .fetch_one(pool)
    .await?;
    let scan_wal_records_at_least = pages / BANDS / 2;
    assert!(
        scan_wal_records_at_least >= CONTROL_MARGIN * BACKGROUND_WAL_RECORDS_AT_MOST,
        "{pages} pages give a control of {scan_wal_records_at_least} records, too close to the \
         bound of {BACKGROUND_WAL_RECORDS_AT_MOST}"
    );
    let expire = |band: i64| {
        format!(
            "DELETE FROM qbit_prism_jobs WHERE job_id > {} AND job_id <= {} AND job_id % 2 = 0",
            band * BAND,
            (band + 1) * BAND
        )
    };

    // The control: a scan of the job table over expired rows writes WAL, and
    // read inside a counter window it is in that window's figures. This is
    // what every phase of every preset would carry.
    // The scan cannot be called on its own, so the window here is the one
    // from a phase's end counters, which `phase_database_end` reads just
    // before it scans, to a counter read after it.
    run_and_publish(pool, &[&expire(0)]).await?;
    let end = measure::phase_database_end(pool).await;
    let after = measure::database_counters(pool).await;
    let reading = end.job_table.reading.clone().map_err(anyhow::Error::msg)?;
    assert_eq!(reading.rows, JOB_ROWS - BAND / 2);
    assert!(reading.total_relation_bytes > 0);
    assert_eq!(end.job_table.statistics_published, Ok(()));
    let visible = wal_records(&end.counters, &after)?;
    assert!(
        visible >= scan_wal_records_at_least,
        "a scan inside a counter window put {visible} WAL records in it, fewer than the \
         {scan_wal_records_at_least} that pruning the band's pages writes"
    );

    // A phase's start: rows have expired since the last scan, and the scan
    // that prunes them runs before the counters the phase starts from.
    run_and_publish(pool, &[&expire(1)]).await?;
    let start = measure::phase_database_start(pool).await;
    let end = measure::phase_database_end(pool).await;
    let expected_rows = JOB_ROWS - 2 * (BAND / 2);
    for read in [&start.job_table, &end.job_table] {
        assert_eq!(read.reading.as_ref().map(|r| r.rows), Ok(expected_rows));
        assert_eq!(read.statistics_published, Ok(()));
    }
    let in_phase = wal_records(&start.counters, &end.counters)?;
    eprintln!(
        "{pages} pages; a scan inside a counter window: {visible} WAL records (at least \
         {scan_wal_records_at_least}); a phase whose start read pruned: {in_phase} (at most \
         {BACKGROUND_WAL_RECORDS_AT_MOST})"
    );
    assert!(
        in_phase <= BACKGROUND_WAL_RECORDS_AT_MOST,
        "the start read's scan put {in_phase} WAL records in the phase's counters"
    );

    // What expiring one band costs by itself, with no scan near it: one
    // record a row and the commit. Every band holds the same rows.
    let before = measure::database_counters(pool).await;
    run_and_publish(pool, &[&expire(2)]).await?;
    let after = measure::database_counters(pool).await;
    let expiry = wal_records(&before, &after)?;
    assert!(
        (expiry - (BAND / 2 + 1)).abs() <= BACKGROUND_WAL_RECORDS_AT_MOST,
        "expiring {} rows wrote {expiry} WAL records",
        BAND / 2
    );

    // A phase's end: rows expire during the phase, as the server's own
    // expiry makes them, so the phase's counters hold that expiry and
    // nothing more. The scan that prunes those rows is the phase's end
    // read, after the counters the phase ends at. (The start read pruned
    // the band above, before the counters the phase starts from.)
    let start = measure::phase_database_start(pool).await;
    run_and_publish(pool, &[&expire(3)]).await?;
    let end = measure::phase_database_end(pool).await;
    let in_phase = wal_records(&start.counters, &end.counters)?;
    // The end read did prune, and its WAL is published by the time it
    // returns: it is there for the next read, so it cannot surface inside a
    // later phase.
    let afterwards = measure::database_counters(pool).await;
    let after_phase = wal_records(&end.counters, &afterwards)?;
    eprintln!(
        "expiring one band: {expiry} WAL records; a phase that expired one and whose end read \
         pruned it: {in_phase} in it (the expiry, give or take \
         {BACKGROUND_WAL_RECORDS_AT_MOST}), {after_phase} after it (at least \
         {scan_wal_records_at_least})"
    );
    assert!(
        (in_phase - expiry).abs() <= BACKGROUND_WAL_RECORDS_AT_MOST,
        "the phase's counters hold {in_phase} WAL records where its own expiry wrote {expiry}: \
         the end read's scan is among them"
    );
    assert!(
        after_phase >= scan_wal_records_at_least,
        "the end read's scan wrote {after_phase} WAL records after the phase's counters"
    );
    assert_eq!(
        end.job_table.reading.as_ref().map(|r| r.rows),
        Ok(JOB_ROWS - BANDS * (BAND / 2))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_table_read_that_fails_half_way_still_publishes_its_wal() -> Result<()> {
    let Some(pg_bin) = test_gate::pg_bin_dir(test_gate::site!())? else {
        return Ok(());
    };
    let bin = PathBuf::from(pg_bin);
    cluster::verify_bin_dir(&bin)?;
    let mut managed = ManagedPostgres::start(bin, Replication::None, 20, false)
        .await
        .context("start the managed primary")?;
    let pool = PgPool::connect(&managed.primary_url).await?;
    let outcome = failing_job_table_read_against(&pool).await;
    pool.close().await;
    managed.stop();
    outcome
}

async fn failing_job_table_read_against(pool: &PgPool) -> Result<()> {
    // A job table whose scan reads every row and then fails, as a scan the
    // server cancels half way does after it has pruned what it reached: the
    // rows are behind a view whose last branch raises. No index, so the
    // scan is of the heap.
    run_and_publish(
        pool,
        &[
            "CREATE TABLE jobs_behind_the_view (job_id bigint NOT NULL, payload text NOT NULL) \
             WITH (autovacuum_enabled = false)",
            &format!(
                "INSERT INTO jobs_behind_the_view \
                 SELECT g, repeat('x', 400) FROM generate_series(1, {BAND}) g"
            ),
            "CREATE FUNCTION the_scan_fails() RETURNS bigint LANGUAGE plpgsql VOLATILE AS \
             $$ BEGIN RAISE EXCEPTION 'the scan fails here'; END $$",
            "CREATE VIEW qbit_prism_jobs AS \
             SELECT job_id FROM jobs_behind_the_view UNION ALL SELECT the_scan_fails()",
            "DELETE FROM jobs_behind_the_view WHERE job_id % 2 = 0",
        ],
    )
    .await?;
    let pages: i64 = sqlx::query_scalar(
        "SELECT (pg_relation_size('jobs_behind_the_view') / current_setting('block_size')::bigint)::bigint",
    )
    .fetch_one(pool)
    .await?;
    // One prune record for each full page, as in the test above.
    let scan_wal_records_at_least = pages / 2;
    assert!(
        scan_wal_records_at_least >= CONTROL_MARGIN * BACKGROUND_WAL_RECORDS_AT_MOST,
        "{pages} pages give {scan_wal_records_at_least} records, too close to the bound of \
         {BACKGROUND_WAL_RECORDS_AT_MOST}"
    );

    // The phase's start read fails after its scan pruned every page.
    let before = measure::database_counters(pool).await;
    let start = measure::phase_database_start(pool).await;
    let failure = start
        .job_table
        .reading
        .clone()
        .expect_err("the scan raises after its last row");
    assert!(failure.contains("the scan fails here"), "{failure}");
    // It is not silent: the harness logs it, and the block marks it.
    let warnings = template_churn::read_warnings("warm_up", "start", &start.job_table);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("the scan fails here"), "{warnings:?}");
    // It ended its own transaction and published its statistics before it
    // returned, so the WAL of what it pruned is already counted when the
    // phase's start counters are read...
    //
    // What this catches, and how far: a read that rolled a failed scan back
    // without forcing the flush would leave the publishing to its backend,
    // which does it at a transaction's end only when its last report is at
    // least a second old (PostgreSQL's minimum interval between reports),
    // and otherwise when it has been idle for ten seconds or exits. In this
    // test the backend reported less than a second before, so such a read
    // shows 0 records here and fails. That rests on PostgreSQL's interval,
    // not on the harness; the code under test does not depend on it, since
    // it forces the flush and waits for it.
    assert_eq!(start.job_table.statistics_published, Ok(()));
    let before_phase = wal_records(&before, &start.counters)?;
    // ... and none of it is left to surface inside the phase.
    let end = measure::phase_database_end(pool).await;
    let in_phase = wal_records(&start.counters, &end.counters)?;
    eprintln!(
        "{pages} pages; a start read that failed after pruning: {before_phase} WAL records \
         before the phase's counters (at least {scan_wal_records_at_least}), {in_phase} in the \
         phase (at most {BACKGROUND_WAL_RECORDS_AT_MOST})"
    );
    assert!(
        before_phase >= scan_wal_records_at_least,
        "the failed read's scan had published {before_phase} WAL records when the phase's \
         counters were read; pruning the pages writes {scan_wal_records_at_least} at least"
    );
    assert!(
        in_phase <= BACKGROUND_WAL_RECORDS_AT_MOST,
        "the failed start read put {in_phase} WAL records in the phase's counters"
    );
    // The pool is usable after it: the statement reset and both counter
    // reads that followed succeeded, and so does this.
    assert!(start.counters.wal.is_ok() && end.counters.wal.is_ok());
    assert!(end.job_table.reading.is_err());
    assert_eq!(end.job_table.statistics_published, Ok(()));
    let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(pool).await?;
    assert_eq!(one, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_table_read_cut_off_by_its_time_limit_leaves_no_connection_in_a_transaction(
) -> Result<()> {
    let Some(pg_bin) = test_gate::pg_bin_dir(test_gate::site!())? else {
        return Ok(());
    };
    let bin = PathBuf::from(pg_bin);
    cluster::verify_bin_dir(&bin)?;
    let mut managed = ManagedPostgres::start(bin, Replication::None, 20, false)
        .await
        .context("start the managed primary")?;
    // The pool the reads run on, with one connection: whatever the cut-off
    // read's connection becomes, every later statement of the pool meets it.
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(1))
        .connect(&managed.primary_url)
        .await?;
    // The test's own connections, outside that pool.
    let outside = PgPool::connect(&managed.primary_url).await?;
    let outcome = cut_off_read_against(&pool, &outside).await;
    pool.close().await;
    outside.close().await;
    managed.stop();
    outcome
}

/// Client backends other than the asking one that match `condition`.
async fn other_backends(outside: &PgPool, condition: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(&format!(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND {condition}"
    ))
    .fetch_one(outside)
    .await?)
}

async fn cut_off_read_against(pool: &PgPool, outside: &PgPool) -> Result<()> {
    run_and_publish(
        outside,
        &[
            "CREATE TABLE qbit_prism_jobs (job_id bigint PRIMARY KEY, payload text NOT NULL)",
            "INSERT INTO qbit_prism_jobs SELECT g, 'x' FROM generate_series(1, 100) g",
            "CREATE TABLE written_since (n bigint NOT NULL)",
        ],
    )
    .await?;

    // The scan will wait: another session holds the table locked.
    let mut locker = outside.acquire().await?;
    sqlx::query("BEGIN").execute(&mut *locker).await?;
    sqlx::query("LOCK TABLE qbit_prism_jobs IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *locker)
        .await?;

    // A phase's start with a read limit of half a second and a server limit
    // far beyond it, so it is the harness's limit that fires, while the scan
    // waits for the lock inside the read's open transaction.
    let limits = measure::JobTableLimits {
        statement_timeout: Duration::from_secs(60),
        read_limit: Duration::from_millis(500),
    };
    let start = measure::phase_database_start_within(pool, limits).await;
    let failure = start
        .job_table
        .reading
        .clone()
        .expect_err("the read was cut off");
    assert!(failure.contains("did not finish within 0.5 s"), "{failure}");
    // A read that was cut off cannot say its statistics are published, and
    // says so: logged twice over, and the phase is marked.
    assert!(start.job_table.statistics_published.is_err());
    let warnings = template_churn::read_warnings("warm_up", "start", &start.job_table);
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    // The limit did fire after the BEGIN: the server still has the read's
    // session, in its transaction, waiting for the lock.
    assert_eq!(
        other_backends(
            outside,
            "wait_event_type = 'Lock' AND xact_start IS NOT NULL \
             AND query LIKE '%FROM qbit_prism_jobs)%'"
        )
        .await?,
        1,
        "the read's session waits for the lock inside its transaction"
    );

    // The lock goes, so on the server the statement now succeeds. Wait until
    // no session is busy any more.
    sqlx::query("COMMIT").execute(&mut *locker).await?;
    drop(locker);
    let settling = Instant::now();
    while other_backends(outside, "state = 'active'").await? > 0 {
        ensure!(
            settling.elapsed() < Duration::from_secs(10),
            "a session was still busy 10 s after the lock was released"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The pool serves a statement again, on whatever connection it now has.
    let before = measure::database_counters(pool).await;
    ensure!(before.wal.is_ok(), "the pool is unusable: {:?}", before.wal);
    // Rows written since, by another session, with their WAL published...
    run_and_publish(
        outside,
        &["INSERT INTO written_since SELECT g FROM generate_series(1, 2000) g"],
    )
    .await?;
    // ... are seen by the next counter read on the pool: it is not reading
    // inside a transaction that froze its view of the statistics.
    let after = measure::database_counters(pool).await;
    let seen = wal_records(&before, &after)?;
    // And no session is in a transaction: the read's connection did not go
    // back to the pool with the read's transaction open, holding its lock.
    let in_a_transaction = other_backends(outside, "xact_start IS NOT NULL").await?;
    eprintln!(
        "after a read cut off inside its transaction: {in_a_transaction} session(s) still in a \
         transaction; a counter read on the pool saw {seen} WAL records of 2,000 rows written \
         since"
    );
    assert_eq!(
        in_a_transaction, 0,
        "a connection of the pool was left inside the cut-off read's transaction"
    );
    assert!(
        seen >= 2_000,
        "a counter read on the pool saw {seen} WAL records after 2,000 rows were written"
    );
    // The next phase boundary reads the table as usual.
    let end = measure::phase_database_end(pool).await;
    assert_eq!(end.job_table.reading.as_ref().map(|r| r.rows), Ok(100));
    assert_eq!(end.job_table.statistics_published, Ok(()));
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
        // The window is the scrapes' own. The job table was read before it
        // opened and after it closed, so the reads' interval is the longer
        // one, and no count or rate here is over that.
        let between_reads = block["job_table"]["between_reads"]["seconds"]
            .as_f64()
            .context("the job-table reads' interval")?;
        assert!(
            window < between_reads,
            "the window ({window} s) is the scrapes', inside the job-table reads' interval \
             ({between_reads} s): {block}"
        );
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
        // Both reads published their statistics, so the phase's WAL
        // records, bytes and full-page images are shown free of them.
        for end in ["start", "end"] {
            assert_eq!(table["reads"][end]["read"], true, "{block}");
            assert_eq!(table["reads"][end]["statistics_published"], true, "{block}");
        }
        assert_eq!(
            table["phase_database_counters"]["clean_of_job_table_reads"], true,
            "{block}"
        );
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
        assert_eq!(tips[0]["reported_in"], "time_to_usable_work.tips");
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
