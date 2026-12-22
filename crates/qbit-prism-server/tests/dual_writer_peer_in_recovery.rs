//! 3.1 dual writer: the peer sync refuses a peer database that is in
//! recovery (#975), on two disposable local PostgreSQL servers: a primary
//! holding node A's and node B's databases, and a streaming standby of it.
//! Set PRISM_TEST_PG_BIN_DIR to the directory containing initdb, pg_ctl and
//! pg_basebackup.
//!
//! `PRISM_PEER_DATABASE_URL_FALLBACK` is documented as a second path to the
//! peer's database, and nothing in its validation can tell a replica's
//! address from the primary's: the sync itself, on the path that answered,
//! is where a standby is found out. On a standby the sync barrier's advisory
//! lock is always free and a sequence's replayed `last_value` can run ahead
//! of the primary, so a cursor taken there could pass rows that commit
//! later; the refusal therefore comes before any stream is read.
use anyhow::{ensure, Context, Result};
use qbit_prism_server::{
    config::DualWriterConfig,
    ledger::Ledger,
    metrics::Metrics,
    node_identity::{NodeIdentity, NodeIndex},
    peer_sync::{PassReport, PeerSync, Refusal},
};
use qbit_prism_test_gate as gate;
use serde_json::Value;
use sqlx::PgPool;
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};

/// One disposable PostgreSQL server, stopped when dropped.
struct Cluster {
    bin: PathBuf,
    data: PathBuf,
}

impl Cluster {
    fn command(&self, binary: &str, args: &[&str]) -> Result<()> {
        let output = Command::new(self.bin.join(binary)).args(args).output()?;
        ensure!(
            output.status.success(),
            "{binary} failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }

    fn control(&self, args: &[&str]) -> Result<()> {
        let mut all = vec!["-D", self.data.to_str().context("invalid test path")?];
        all.extend_from_slice(args);
        self.command("pg_ctl", &all)
    }

    /// Start on a loopback port nothing listens on, with its socket in
    /// `socket`, and return the port. A port another process took between
    /// the probe and the start is not fatal: another one is tried.
    fn start(&self, socket: &Path) -> Result<u16> {
        let log = self.data.with_extension("log");
        let mut failure = None;
        for _ in 0..5 {
            let port = std::net::TcpListener::bind("127.0.0.1:0")?
                .local_addr()?
                .port();
            let started = self.control(&[
                "-l",
                log.to_str().context("invalid test path")?,
                "-o",
                &format!("-h 127.0.0.1 -p {port} -k {}", socket.display()),
                "-w",
                "start",
            ]);
            match started {
                Ok(()) => return Ok(port),
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.expect("five starts were tried")).with_context(|| {
            format!(
                "the server did not start; its log: {}",
                std::fs::read_to_string(&log).unwrap_or_default()
            )
        })
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = self.control(&["-m", "immediate", "-w", "stop"]);
    }
}

/// Node B's configuration with these two paths to node A's database.
fn peer_paths(first: &str, fallback: Option<&str>) -> DualWriterConfig {
    DualWriterConfig {
        identity: NodeIdentity {
            node: NodeIndex::B,
            carry_owner: false,
        },
        peer_database_url: first.to_owned(),
        peer_database_url_fallback: fallback.map(str::to_owned),
        peer_sync_interval: Duration::from_millis(10),
        peer_sync_batch_rows: 5000,
        peer_ingest_wait: Duration::from_millis(250),
    }
}

fn hex(seed: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(seed.as_bytes()))
}

async fn append(ledger: &Ledger, ids: &[&str]) -> Result<()> {
    for id in ids {
        let share = qbit_prism::AcceptedShare {
            share_seq: 0,
            share_id: format!("worker:{}", hex(id)),
            miner_id: "miner".into(),
            order_key: "miner".into(),
            p2mr_program_hex: "11".repeat(32),
            share_difficulty: 1,
            network_difficulty: 100,
            template_height: 100,
            job_id: "job".into(),
            job_issued_at_ms: 1,
            accepted_at_ms: 0,
            ntime: 1_800_000_000,
            credit_policy: None,
        };
        ensure!(
            ledger.append(share, None).await?.inserted,
            "{id} was not appended"
        );
    }
    Ok(())
}

/// Save a prepared job with its template and balance blobs, as a
/// publication does: a row of a `sync_seq` stream, whose pull stops at the
/// mark read at the peer's sync barrier.
async fn prepare(ledger: &Ledger, seed: &str) -> Result<()> {
    let template = hex(&format!("template {seed}"));
    let balances = hex(&format!("balances {seed}"));
    let mut tx = ledger.pool.begin().await?;
    sqlx::query("INSERT INTO qbit_prism_templates(template_sha256,template_bytes) VALUES($1,$2)")
        .bind(&template)
        .bind(seed.as_bytes())
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO qbit_prism_balance_snapshots(prior_balances_digest,balances) VALUES($1,$2)",
    )
    .bind(&balances)
    .bind(format!("[{seed}]").as_bytes())
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO qbit_prism_jobs(job_id,instance_id,parent_hash,payout_revision,payload,\
         expires_at,window_anchor_ms,window_prior_balances_sha256,template_sha256) \
         VALUES($1,$2,$3,0,'{\"compact\":true}'::jsonb,clock_timestamp()+interval '1 hour',1000,$4,$5)",
    )
    .bind(format!("prepared:{}:{}", ledger.instance_id, hex(seed)))
    .bind(&ledger.instance_id)
    .bind(hex(&format!("parent {seed}")))
    .bind(&balances)
    .bind(&template)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Node A's shares and prepared jobs in `pool`'s database.
async fn held_of_node_a(pool: &PgPool) -> Result<(i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT (SELECT count(*) FROM qbit_share_ledger WHERE origin_node=0),\
         (SELECT count(*) FROM qbit_prism_jobs WHERE origin_node=0 AND job_id LIKE 'prepared:%')",
    )
    .fetch_one(pool)
    .await?)
}

/// Every cursor row of `pool`'s database, whole, its write time included.
async fn cursor_rows(pool: &PgPool) -> Result<Vec<Value>> {
    Ok(
        sqlx::query_scalar(
            "SELECT to_jsonb(c) FROM qbit_prism_peer_sync_cursors c ORDER BY stream",
        )
        .fetch_all(pool)
        .await?,
    )
}

/// Pass until node B holds `held` of node A's shares and prepared jobs.
async fn pass_until_b_holds(
    sync: &mut PeerSync,
    b: &Ledger,
    held: (i64, i64),
) -> Result<PassReport> {
    let mut last = PassReport::default();
    for _ in 0..200 {
        last = sync.pass().await?;
        if held_of_node_a(&b.pool).await? == held {
            return Ok(last);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    anyhow::bail!("node B never held {held:?} of node A's rows; last pass {last:?}")
}

fn scraped(scrape: &str, sample: &str) -> bool {
    scrape.lines().any(|line| line == sample)
}

/// A standby of the peer's server is refused, on every pass, before any
/// stream is read: node B's first path to node A is dead and its fallback
/// names a hot standby of node A's server, which answers every read a pull
/// makes and holds rows node B lacks. Each pass on it refuses the peer as
/// `peer_identity`, says that the URL must name the peer's writable primary,
/// inserts nothing and leaves every cursor row as it was. Node A's primary
/// itself is accepted, before, and so is the same fallback URL once that
/// server is promoted and no longer in recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_in_recovery_is_refused() -> Result<()> {
    let Some(bin) = gate::pg_bin_dir(gate::site!())? else {
        return Ok(());
    };
    let dir = tempfile::tempdir()?;
    let primary = Cluster {
        bin: bin.clone().into(),
        data: dir.path().join("primary"),
    };
    let standby = Cluster {
        bin: bin.into(),
        data: dir.path().join("standby"),
    };
    primary.command(
        "initdb",
        &[
            "-D",
            primary.data.to_str().context("invalid test path")?,
            "-A",
            "trust",
            "--no-locale",
            "-E",
            "UTF8",
        ],
    )?;
    let primary_port = primary.start(dir.path())?;
    let user = String::from_utf8(Command::new("id").arg("-un").output()?.stdout)?
        .trim()
        .to_owned();
    let url =
        |port: u16, database: &str| format!("postgresql://{user}@127.0.0.1:{port}/{database}");
    let admin = PgPool::connect(&url(primary_port, "postgres")).await?;
    for database in ["node_a", "node_b"] {
        sqlx::query(&format!("CREATE DATABASE {database}"))
            .execute(&admin)
            .await?;
    }
    admin.close().await;
    let a_primary = url(primary_port, "node_a");
    let a = Ledger::connect(&a_primary, "node-a".into(), 4, true).await?;
    let b = Ledger::connect(&url(primary_port, "node_b"), "node-b".into(), 4, true).await?;
    a.set_node_identity(NodeIndex::A, "test").await?;
    b.set_node_identity(NodeIndex::B, "test").await?;
    append(&a, &["before-1", "before-2"]).await?;
    prepare(&a, "before").await?;

    // Node A's writable primary is a peer the sync accepts: node B pulls
    // from it, which also gives every stream its cursor.
    let (mut on_primary, _) = PeerSync::new(b.clone(), &peer_paths(&a_primary, None), None);
    let report = pass_until_b_holds(&mut on_primary, &b, (2, 1)).await?;
    ensure!(
        report.reached_peer && report.refused.is_none() && report.own_log_caught_up,
        "{report:?}"
    );
    drop(on_primary);
    let cursors = cursor_rows(&b.pool).await?;
    ensure!(
        cursors.len() == 3,
        "a stream has no cursor yet: {cursors:?}"
    );

    // A hot standby of node A's server, and rows node A commits after the
    // copy, which the standby replays: a pull there would find them.
    standby.command(
        "pg_basebackup",
        &[
            "-D",
            standby.data.to_str().context("invalid test path")?,
            "-d",
            &format!("host=127.0.0.1 port={primary_port} user={user}"),
            "-R",
            "-X",
            "stream",
            "-c",
            "fast",
        ],
    )?;
    let standby_port = standby.start(dir.path())?;
    let a_standby = url(standby_port, "node_a");
    append(&a, &["after-1", "after-2"]).await?;
    prepare(&a, "after").await?;
    let written: String = sqlx::query_scalar("SELECT pg_current_wal_lsn()::text")
        .fetch_one(&a.pool)
        .await?;
    let replica = PgPool::connect(&a_standby).await?;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if sqlx::query_scalar::<_, bool>(
                "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= $1::text::pg_lsn",
            )
            .bind(&written)
            .fetch_one(&replica)
            .await?
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("the standby never replayed node A's later rows")??;
    ensure!(held_of_node_a(&replica).await? == (4, 2));
    ensure!(held_of_node_a(&b.pool).await? == (2, 1));

    // Node B with a dead first path and a fallback that names the standby.
    let metrics = Arc::new(Metrics::default());
    let (mut on_b, _) = PeerSync::new(
        b.clone(),
        &peer_paths(&url(primary_port, "no_such_database"), Some(&a_standby)),
        Some(metrics.clone()),
    );
    let unreachable = on_b.pass().await?;
    ensure!(!unreachable.reached_peer, "{unreachable:?}");
    for pass in 1..=3 {
        let report = on_b.pass().await?;
        ensure!(
            report.reached_peer && report.path == Some(1),
            "pass {pass} did not read the fallback: {report:?}"
        );
        let Some(Refusal::PeerIdentity(why)) = &report.refused else {
            anyhow::bail!("pass {pass} did not refuse the standby: {report:?}")
        };
        ensure!(
            why.contains("in recovery")
                && why.contains("must each name the peer's writable primary"),
            "{why}"
        );
        // Nothing was read past the check: no cursor, no row.
        ensure!(
            cursor_rows(&b.pool).await? == cursors,
            "pass {pass} moved a cursor on a standby's answer: {report:?}"
        );
        ensure!(
            report.applied.inserted.is_empty()
                && report.applied.conflicts.is_empty()
                && !report.more,
            "{report:?}"
        );
        ensure!(held_of_node_a(&b.pool).await? == (2, 1));
        // The node's own log was verified on this server: a peer that is
        // refused, like one that is unreachable, does not take it out of
        // service.
        ensure!(report.own_log_caught_up, "{report:?}");
        let scrape = metrics.render();
        for sample in [
            "qbit_prism_peer_sync_refused{reason=\"peer_identity\"} 1",
            "qbit_prism_peer_sync_path{path=\"fallback\"} 1",
            "qbit_prism_peer_sync_peer_reachable 1",
        ] {
            ensure!(scraped(&scrape, sample), "{sample} missing from {scrape}");
        }
    }

    // Promoted, that server is a writable primary personalised as node A,
    // and the same URL is a peer the sync accepts.
    standby.control(&["-w", "promote"])?;
    let report = pass_until_b_holds(&mut on_b, &b, (4, 2)).await?;
    ensure!(
        report.reached_peer && report.path == Some(1) && report.refused.is_none(),
        "{report:?}"
    );
    ensure!(
        scraped(
            &metrics.render(),
            "qbit_prism_peer_sync_refused{reason=\"peer_identity\"} 0"
        ),
        "the refusal outlived the promotion"
    );
    replica.close().await;
    a.pool.close().await;
    b.pool.close().await;
    Ok(())
}
