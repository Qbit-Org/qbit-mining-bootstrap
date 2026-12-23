//! 3.1 dual writer, the peer sync (D1), on two local PostgreSQL databases:
//! node A and node B, each a fixture database personalised by
//! `Ledger::set_node_identity`, each pulling the other's rows by identity.
use anyhow::{ensure, Context, Result};
use qbit_prism_server::{
    config::DualWriterConfig,
    ledger::{
        peer_sync::{peer, Applied, PreparedBatch, PREPARED, PREPARED_CHUNK_ROWS},
        BlobPruneCursor, BlobPruneResult, Ledger,
    },
    metrics::Metrics,
    node_identity::{NodeIdentity, NodeIndex},
    peer_sync::{PassReport, PeerSync, Refusal},
};
use qbit_prism_test_gate as gate;
use serde_json::Value;
use sqlx::PgPool;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

#[path = "support/ledger_database.rs"]
#[allow(dead_code)]
mod ledger_database;
use ledger_database::FixtureDatabase;

const ORDER_LOCK: i64 = 0x505249534d000002;

/// Two personalised nodes on two fixture databases.
struct Pair {
    a: Ledger,
    b: Ledger,
    a_url: String,
    b_url: String,
}

/// Open A and B, personalise them, run `test`, and drop both databases
/// whatever happens.
async fn pair(raw: &str, test: impl AsyncFnOnce(&Pair) -> Result<()>) -> Result<()> {
    let a_db = FixtureDatabase::open(raw, "sync_a_").await?;
    let b_db = match FixtureDatabase::open(raw, "sync_b_").await {
        Ok(db) => db,
        Err(error) => return a_db.close(Err(error)).await,
    };
    let result = async {
        let a = Ledger::connect(&a_db.url, "node-a".into(), 8, true).await?;
        let b = Ledger::connect(&b_db.url, "node-b".into(), 8, true).await?;
        a.set_node_identity(NodeIndex::A, "test").await?;
        b.set_node_identity(NodeIndex::B, "test").await?;
        let pair = Pair {
            a,
            b,
            a_url: a_db.url.clone(),
            b_url: b_db.url.clone(),
        };
        let result = test(&pair).await;
        pair.a.pool.close().await;
        pair.b.pool.close().await;
        result
    }
    .await;
    let result = b_db.close(result).await;
    a_db.close(result).await
}

fn config(node: NodeIndex, peer: &str, fallback: Option<&str>) -> DualWriterConfig {
    DualWriterConfig {
        identity: NodeIdentity {
            node,
            carry_owner: node == NodeIndex::A,
        },
        peer_database_url: peer.to_owned(),
        peer_database_url_fallback: fallback.map(str::to_owned),
        peer_sync_interval: Duration::from_millis(10),
        peer_sync_batch_rows: 5000,
        peer_ingest_wait: Duration::from_millis(250),
    }
}

fn sync(ledger: &Ledger, node: NodeIndex, peer: &str) -> (PeerSync, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::default());
    let (sync, _) = PeerSync::new(
        ledger.clone(),
        &config(node, peer, None),
        Some(metrics.clone()),
    );
    (sync, metrics)
}

/// Pass until `done` holds, at most a few seconds: the `sync_seq` streams
/// wait for the peer's older transactions, which concurrent tests share.
async fn pass_until(
    sync: &mut PeerSync,
    mut done: impl AsyncFnMut(&PassReport) -> Result<bool>,
) -> Result<PassReport> {
    let mut last = PassReport::default();
    for _ in 0..200 {
        last = sync.pass().await?;
        if done(&last).await? {
            return Ok(last);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    anyhow::bail!("the condition never held; last pass {last:?}")
}

fn hex(seed: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(seed.as_bytes()))
}

fn share(id: &str) -> qbit_prism::AcceptedShare {
    qbit_prism::AcceptedShare {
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
    }
}

/// Append `ids` through the native append; returns their share_seq values.
async fn append(ledger: &Ledger, ids: &[&str]) -> Result<Vec<i64>> {
    let mut seqs = Vec::new();
    for id in ids {
        let appended = ledger.append(share(id), None).await?;
        ensure!(appended.inserted, "{id} was not appended");
        seqs.push(i64::try_from(appended.share.share_seq)?);
    }
    Ok(seqs)
}

/// Land a block the way a landing writes it, in one transaction: the block
/// row, its audit snapshot and bundle, one payout and one carry row, and a
/// CTV fanout set with one artifact. Returns the block hash.
async fn land(ledger: &Ledger, seed: &str, height: i64) -> Result<String> {
    let block = hex(&format!("block {seed}"));
    let snapshot = hex(&format!("snapshot {seed}"));
    let mut tx = ledger.pool.begin().await?;
    land_in(
        &mut tx,
        seed,
        height,
        &block,
        &snapshot,
        &hex(&format!("coinbase {seed}")),
    )
    .await?;
    tx.commit().await?;
    Ok(block)
}

async fn land_in(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    seed: &str,
    height: i64,
    block: &str,
    snapshot: &str,
    coinbase: &str,
) -> Result<()> {
    let audit = hex(&format!("audit {seed}"));
    sqlx::query("INSERT INTO qbit_pool_blocks(block_hash,block_height,parent_hash,coinbase_txid,payout_manifest_sha256,as_issued_audit_sha256) VALUES($1,$2,$3,$4,$5,$6)")
        .bind(block).bind(height).bind(hex(&format!("parent {seed}"))).bind(coinbase)
        .bind(hex(&format!("manifest {seed}"))).bind(&audit)
        .execute(&mut **tx).await?;
    sqlx::query("INSERT INTO qbit_prism_audit_snapshots(snapshot_sha256,first_share_seq,last_share_seq,anchor_ms,share_count) VALUES($1,1,3,1000,3) ON CONFLICT DO NOTHING")
        .bind(snapshot).execute(&mut **tx).await?;
    sqlx::query("INSERT INTO qbit_pool_audit_bundles(block_hash,audit_bundle,audit_bundle_sha256,coinbase_tx_hex,share_snapshot_sha256) VALUES($1,'{}'::jsonb,$2,'00',$3)")
        .bind(block).bind(&audit).bind(snapshot)
        .execute(&mut **tx).await?;
    sqlx::query("INSERT INTO qbit_pool_payout_entries(block_hash,block_height,miner_id,payout_order_key,p2mr_program,onchain_amount_sats,carry_forward_balance_sats,action) VALUES($1,$2,'miner','miner',decode(repeat('11',32),'hex'),0,10,'accrued')")
        .bind(block).bind(height).execute(&mut **tx).await?;
    sqlx::query("INSERT INTO qbit_payout_carry_forward(block_hash,block_height,miner_id,payout_order_key,p2mr_program,gross_amount_sats,prior_balance_sats,candidate_balance_sats,onchain_amount_sats,carry_forward_balance_sats,action) VALUES($1,$2,'miner','miner',decode(repeat('11',32),'hex'),10,0,10,0,10,'accrued')")
        .bind(block).bind(height).execute(&mut **tx).await?;
    let set = hex(&format!("set {seed}"));
    sqlx::query("INSERT INTO qbit_ctv_fanout_sets(block_hash,manifest_set_json,manifest_set,manifest_set_sha256,settlement_mode,parent_coinbase_txid,parent_coinbase_tx_hex,fanout_count,fanout_output_sum_sats,covenant_output_value_sats) VALUES($1,'{}','{}'::jsonb,$2,'ctv_fanout',$3,'00',1,1,1)")
        .bind(block).bind(&set).bind(coinbase).execute(&mut **tx).await?;
    sqlx::query("INSERT INTO qbit_ctv_fanout_artifacts(fanout_txid,block_hash,manifest_set_sha256,manifest_json,manifest,manifest_sha256,precommitment_sha256,ctv_hash,commitment_witness_leaf_hex,chunk_index,chunk_count,parent_coinbase_txid,parent_coinbase_vout,fanout_tx_template_hex,fanout_tx_hex,covenant_output_value_sats,fanout_output_sum_sats) VALUES($1,$2,$3,'{}','{}'::jsonb,$4,$5,$6,'00',0,1,$7,0,'00','00',1,1)")
        .bind(hex(&format!("fanout {seed}"))).bind(block).bind(&set)
        .bind(hex(&format!("manifest {seed}"))).bind(hex(&format!("pre {seed}"))).bind(hex(&format!("ctv {seed}"))).bind(coinbase)
        .execute(&mut **tx).await?;
    Ok(())
}

/// Save a prepared job with its template and balance blobs, as a
/// publication does; returns its job id.
async fn prepare(ledger: &Ledger, seed: &str) -> Result<String> {
    let job_id = format!("prepared:{}:{}", ledger.instance_id, hex(seed));
    let template = hex(&format!("template {seed}"));
    let balances = hex(&format!("balances {seed}"));
    let mut tx = ledger.pool.begin().await?;
    sqlx::query("INSERT INTO qbit_prism_templates(template_sha256,template_bytes) VALUES($1,$2) ON CONFLICT DO NOTHING")
        .bind(&template).bind(seed.as_bytes()).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO qbit_prism_balance_snapshots(prior_balances_digest,balances) VALUES($1,$2) ON CONFLICT DO NOTHING")
        .bind(&balances).bind(format!("[{seed}]").as_bytes()).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO qbit_prism_jobs(job_id,instance_id,parent_hash,payout_revision,payload,expires_at,window_anchor_ms,window_prior_balances_sha256,template_sha256) VALUES($1,$2,$3,0,'{\"compact\":true}'::jsonb,clock_timestamp()+interval '1 hour',1000,$4,$5)")
        .bind(&job_id).bind(&ledger.instance_id).bind(hex(&format!("parent {seed}")))
        .bind(&balances).bind(&template).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(job_id)
}

async fn count(pool: &PgPool, sql: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(sql).fetch_one(pool).await?)
}

/// The share rows of `origin` as `(share_seq, share_id)`, in order.
async fn shares_of(pool: &PgPool, origin: i16) -> Result<Vec<(i64, String)>> {
    Ok(sqlx::query_as(
        "SELECT share_seq,share_id FROM qbit_share_ledger WHERE origin_node=$1 ORDER BY share_seq",
    )
    .bind(origin)
    .fetch_all(pool)
    .await?)
}

async fn share_rows(pool: &PgPool, origin: i16) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(s) FROM qbit_share_ledger s WHERE origin_node=$1 ORDER BY share_seq",
    )
    .bind(origin)
    .fetch_all(pool)
    .await?)
}

async fn last_share_seq(pool: &PgPool) -> Result<i64> {
    count(
        pool,
        "SELECT last_value FROM qbit_share_ledger_share_seq_seq",
    )
    .await
}

/// Steady state (S1): B pulls everything A originated, by identity, with
/// derived columns at B's own defaults, and A pulls B's back. Shares keep
/// their share_seq and every column, the safe peer mark covers them, and
/// each node's sequence rises above the peer rows it holds with its own
/// parity. A second pass applies nothing.
#[tokio::test]
async fn steady_sync_copies_each_nodes_rows_to_the_other() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let a_seqs = append(&pair.a, &["a1", "a2", "a3"]).await?;
        let block = land(&pair.a, "x", 100).await?;
        let job = prepare(&pair.a, "p").await?;
        sqlx::query("INSERT INTO qbit_prism_node_roles(epoch,carry_owner,action,recorded_by) VALUES(0,true,'seed','test')")
            .execute(&pair.a.pool)
            .await?;
        let (mut on_b, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let report = pass_until(&mut on_b, async |_| {
            Ok(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_jobs WHERE job_id LIKE 'prepared:%'").await? == 1
                && count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 1)
        })
        .await?;
        ensure!(report.own_log_caught_up && report.reached_peer, "{report:?}");
        // Shares, identical to A's, under the safe peer mark.
        ensure!(share_rows(&pair.b.pool, 0).await? == share_rows(&pair.a.pool, 0).await?);
        ensure!(
            shares_of(&pair.b.pool, 0).await?.iter().map(|(seq, _)| *seq).collect::<Vec<_>>() == a_seqs
        );
        let mark: Option<i64> = sqlx::query_scalar("SELECT qbit_prism_peer_share_mark()")
            .fetch_one(&pair.b.pool)
            .await?;
        ensure!(mark >= a_seqs.last().copied(), "mark {mark:?} below {a_seqs:?}");
        ensure!(
            count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_share_hashes WHERE origin_node=0").await? == 3
        );
        let b_last = last_share_seq(&pair.b.pool).await?;
        ensure!(b_last > *a_seqs.last().unwrap() && b_last % 2 == 1, "B's sequence {b_last}");
        // The landing, inert until B confirms it, with every child row.
        let (chain, maturity, publication): (String, String, Option<i64>) = sqlx::query_as(
            "SELECT chain_state,maturity_state,audit_publication_sequence FROM qbit_pool_blocks WHERE block_hash=$1 AND origin_node=0",
        )
        .bind(&block)
        .fetch_one(&pair.b.pool)
        .await?;
        ensure!((chain.as_str(), maturity.as_str(), publication) == ("prepared", "immature", None));
        for table in [
            "qbit_pool_audit_bundles",
            "qbit_pool_payout_entries",
            "qbit_payout_carry_forward",
            "qbit_ctv_fanout_sets",
            "qbit_ctv_fanout_artifacts",
        ] {
            let rows = count(&pair.b.pool, &format!("SELECT count(*) FROM {table} WHERE block_hash='{block}' AND origin_node=0")).await?;
            ensure!(rows == 1, "{table} holds {rows} rows of the block");
        }
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_audit_snapshots").await? == 1);
        let status: String = sqlx::query_scalar("SELECT settlement_status FROM qbit_ctv_fanout_artifacts")
            .fetch_one(&pair.b.pool)
            .await?;
        ensure!(status == "awaiting_maturity");
        ensure!(
            count(&pair.b.pool, "SELECT count(*) FROM qbit_payout_carry_forward_current").await? == 0,
            "an unconfirmed peer landing must not count on B's balances"
        );
        // The prepared job with both its blobs, and the journal row.
        ensure!(count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{job}' AND origin_node=0")).await? == 1);
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_templates").await? == 1);
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_balance_snapshots").await? == 1);
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_node_roles WHERE origin_node=0").await? == 1);
        // Idempotent: another pass applies nothing and finds no conflict.
        let again = on_b.pass().await?;
        ensure!(again.applied.inserted.is_empty() && again.applied.conflicts.is_empty(), "{again:?}");
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_peer_sync_conflicts").await? == 0);
        // Metrics and status.
        let scrape = metrics.render();
        for line in [
            "qbit_prism_peer_sync_peer_reachable 1",
            "qbit_prism_peer_sync_own_log_caught_up 1",
            "qbit_prism_peer_sync_lag_rows{stream=\"shares\"} 0",
            "qbit_prism_peer_sync_rows_total{table=\"qbit_share_ledger\"} 3",
            "qbit_prism_peer_sync_path{path=\"primary\"} 1",
        ] {
            ensure!(scrape.contains(line), "{line} missing from {scrape}");
        }
        // And back: B's own rows reach A, odd, with A's sequence above them.
        let b_seqs = append(&pair.b, &["b1", "b2"]).await?;
        ensure!(b_seqs.iter().all(|seq| seq % 2 == 1 && *seq > *a_seqs.last().unwrap()));
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |_| Ok(shares_of(&pair.a.pool, 1).await?.len() == 2)).await?;
        ensure!(share_rows(&pair.a.pool, 1).await? == share_rows(&pair.b.pool, 1).await?);
        let a_last = last_share_seq(&pair.a.pool).await?;
        ensure!(a_last > *b_seqs.last().unwrap() && a_last % 2 == 0, "A's sequence {a_last}");
        // A's own rows were never pulled back as the peer's.
        ensure!(shares_of(&pair.a.pool, 0).await?.len() == 3);
        let next = append(&pair.a, &["a4"]).await?;
        ensure!(next[0] > *b_seqs.last().unwrap(), "A's new share orders after B's");
        Ok(())
    })
    .await
}

/// The pulls never skip a row that commits out of order. A's share append
/// in flight holds ORDER_LOCK, so B's scan stops below it and takes it once
/// it commits. A landing whose transaction is still open when a later
/// landing commits is not passed over: B's safe mark waits for it.
#[tokio::test]
async fn out_of_order_commits_are_never_skipped() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let first = append(&pair.a, &["s0"]).await?;
        // An append in flight: ORDER_LOCK held, its share_seq drawn, not committed.
        let mut in_flight = pair.a.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(ORDER_LOCK)
            .execute(&mut *in_flight)
            .await?;
        let late: i64 = sqlx::query_scalar("INSERT INTO qbit_share_ledger(share_id,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,writer_id,writer_epoch) VALUES('worker:late','miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',to_timestamp(0.001),1,clock_timestamp(),'node-a',0) RETURNING share_seq")
            .fetch_one(&mut *in_flight)
            .await?;
        ensure!(late > first[0]);
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        on_b.pass().await?;
        let mark: Option<i64> = sqlx::query_scalar("SELECT qbit_prism_peer_share_mark()")
            .fetch_one(&pair.b.pool)
            .await?;
        ensure!(mark.is_some_and(|mark| mark < late), "the mark {mark:?} passed the uncommitted {late}");
        in_flight.commit().await?;
        let after = append(&pair.a, &["s2"]).await?;
        pass_until(&mut on_b, async |_| Ok(shares_of(&pair.b.pool, 0).await?.len() == 3)).await?;
        ensure!(
            shares_of(&pair.b.pool, 0).await?.iter().map(|(seq, _)| *seq).collect::<Vec<_>>()
                == [first[0], late, after[0]]
        );
        // Landings: X1's transaction draws its sync_seq first and stays open
        // while X2 commits.
        let mut open = pair.a.pool.begin().await?;
        land_in(&mut open, "x1", 101, &hex("block x1"), &hex("snapshot x1"), &hex("coinbase x1")).await?;
        let x2 = land(&pair.a, "x2", 102).await?;
        for _ in 0..10 {
            on_b.pass().await?;
            ensure!(
                count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 0,
                "B pulled a landing past one still in flight"
            );
        }
        open.commit().await?;
        pass_until(&mut on_b, async |_| {
            Ok(count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 2)
        })
        .await?;
        let held: Vec<String> = sqlx::query_scalar("SELECT block_hash FROM qbit_pool_blocks ORDER BY sync_seq")
            .fetch_all(&pair.b.pool)
            .await?;
        ensure!(held == [hex("block x1"), x2], "{held:?}");
        Ok(())
    })
    .await
}

/// A node restored from an old backup (S6) pulls back its own rows the peer
/// holds before its latch is set, raises its sequences above everything the
/// peer has seen of it, and then appends without colliding; the peer takes
/// the new rows as usual. A recovery cut short leaves the latch down, even
/// with the backup on the server and timeline it was verified on.
#[tokio::test]
async fn a_restored_node_recovers_its_own_log_from_the_peer() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let early = append(&pair.a, &["e1", "e2"]).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        // The backup: a copy of A as it is now.
        let backup = FixtureDatabase::open(&raw, "sync_backup_").await?;
        let result = async {
            pg_copy(&pair.a.pool, &backup).await?;
            // A goes on, and B pulls everything.
            let later = append(&pair.a, &["l1", "l2", "l3"]).await?;
            let block = land(&pair.a, "after-backup", 200).await?;
            let job = prepare(&pair.a, "after-backup").await?;
            sqlx::query("INSERT INTO qbit_prism_node_roles(epoch,carry_owner,action,recorded_by) VALUES(1,true,'seed','test')")
                .execute(&pair.a.pool)
                .await?;
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
            pass_until(&mut on_b, async |_| {
                Ok(shares_of(&pair.b.pool, 0).await?.len() == 5
                    && count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 1
                    && count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_jobs").await? == 1)
            })
            .await?;
            // A is restored from the backup: its later rows are gone.
            let restored = Ledger::connect(&backup.url, "node-a".into(), 8, true).await?;
            ensure!(shares_of(&restored.pool, 0).await?.len() == 2);
            ensure!(restored.recorded_node_identity().await?.map(|r| r.node) == Some(NodeIndex::A));
            // The backup kept A's last verification, on this server and
            // timeline: a restore that kept the timeline. B answers, but
            // recovery fails partway (B's journal is locked). The node found
            // its own rows missing, so it must not latch on that evidence.
            let mut lock = pair.b.pool.begin().await?;
            sqlx::raw_sql("LOCK TABLE qbit_prism_node_roles IN ACCESS EXCLUSIVE MODE")
                .execute(&mut *lock)
                .await?;
            let (mut on_restored, metrics) = sync(&restored, NodeIndex::A, &pair.b_url);
            let cut_short = on_restored.pass().await;
            lock.rollback().await?;
            ensure!(cut_short.is_err(), "recovery read a locked journal: {cut_short:?}");
            ensure!(metrics
                .render()
                .contains("qbit_prism_peer_sync_own_log_caught_up 0"));
            let verified: Option<i64> =
                sqlx::query_scalar("SELECT verified_system_identifier FROM qbit_prism_node_lineage")
                    .fetch_one(&restored.pool)
                    .await?;
            ensure!(verified.is_none(), "the verification outlived missing own rows");
            let report = on_restored.pass().await?;
            ensure!(report.own_log_caught_up, "{report:?}");
            ensure!(
                shares_of(&restored.pool, 0).await?.iter().map(|(seq, _)| *seq).collect::<Vec<_>>()
                    == [early.clone(), later.clone()].concat()
            );
            ensure!(share_rows(&restored.pool, 0).await? == share_rows(&pair.a.pool, 0).await?);
            ensure!(count(&restored.pool, &format!("SELECT count(*) FROM qbit_pool_blocks WHERE block_hash='{block}' AND origin_node=0")).await? == 1);
            ensure!(count(&restored.pool, &format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{job}'")).await? == 1);
            ensure!(count(&restored.pool, "SELECT count(*) FROM qbit_prism_node_roles WHERE origin_node=0").await? == 1);
            // The restored sequences rose above everything B saw of A.
            let restored_last = last_share_seq(&restored.pool).await?;
            ensure!(restored_last >= *later.last().unwrap() && restored_last % 2 == 0);
            let fresh = append(&restored, &["after-restore"]).await?;
            ensure!(fresh[0] > *later.last().unwrap());
            let block_seq: i64 = count(&pair.b.pool, "SELECT max(sync_seq) FROM qbit_pool_blocks").await?;
            let new_block = land(&restored, "after-restore", 201).await?;
            let new_seq: i64 = count(&restored.pool, &format!("SELECT sync_seq FROM qbit_pool_blocks WHERE block_hash='{new_block}'")).await?;
            ensure!(new_seq > block_seq, "the restored node reused a sync_seq B has passed");
            // B, now pulling from the restored A, takes the new rows and finds no conflict.
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &backup.url);
            pass_until(&mut on_b, async |_| {
                Ok(shares_of(&pair.b.pool, 0).await?.len() == 6
                    && count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 2)
            })
            .await?;
            ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_peer_sync_conflicts").await? == 0);
            restored.pool.close().await;
            Ok(())
        }
        .await;
        backup.close(result).await
    })
    .await
}

/// Node A's shares that `peer` holds and `local` neither holds identically,
/// column for column under the same share_seq, nor records as a conflict.
async fn own_shares_left_silently_different(local: &PgPool, peer: &PgPool) -> Result<Vec<Value>> {
    let held: BTreeMap<i64, Value> = share_rows(local, 0)
        .await?
        .into_iter()
        .filter_map(|row| Some((row.get("share_seq")?.as_i64()?, row)))
        .collect();
    let recorded: Vec<String> = sqlx::query_scalar(
        "SELECT row_key FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_share_ledger' AND origin_node=0",
    )
    .fetch_all(local)
    .await?;
    let mut silent = Vec::new();
    for row in share_rows(peer, 0).await? {
        let share_seq = row
            .get("share_seq")
            .and_then(Value::as_i64)
            .context("share_seq")?;
        let share_id = row
            .get("share_id")
            .and_then(Value::as_str)
            .context("share_id")?;
        if held.get(&share_seq) != Some(&row) && !recorded.iter().any(|key| key == share_id) {
            silent.push(row);
        }
    }
    Ok(silent)
}

/// The value of `series` in a metrics scrape, 0 when it is absent.
fn scraped(scrape: &str, series: &str) -> f64 {
    scrape
        .lines()
        .find_map(|line| line.strip_prefix(series))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0.0)
}

const SHARE_CONFLICTS: &str = "qbit_prism_peer_sync_conflicts_total{table=\"qbit_share_ledger\"}";

/// #972: a node whose database was rolled back, and which appended a share
/// before its own-log recovery ran. The new row took a share_seq the peer
/// holds with other content, at the highest own share held here and below
/// the peer's cursor, so neither node's pull ever offers it. Recovery never
/// sets the latch over that: afterwards every own share the peer holds is
/// held here identically or recorded as a conflict, the conflict is
/// counted, the local row is kept, and the latch stays unset on the next
/// pass, after a restart and without the peer.
#[tokio::test]
async fn a_restored_node_that_appended_before_recovery_never_latches_over_a_silent_difference(
) -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["e1", "e2"]).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        // The backup: a copy of A as it is now.
        let backup = FixtureDatabase::open(&raw, "sync_backup_").await?;
        let result = async {
            pg_copy(&pair.a.pool, &backup).await?;
            // A goes on, and B pulls everything.
            let later = append(&pair.a, &["l1", "l2", "l3"]).await?;
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
            pass_until(&mut on_b, async |_| Ok(shares_of(&pair.b.pool, 0).await?.len() == 5)).await?;
            // A is rolled back to the backup, and appends one share before
            // its own-log recovery has run.
            let restored = Ledger::connect(&backup.url, "node-a".into(), 8, true).await?;
            ensure!(shares_of(&restored.pool, 0).await?.len() == 2);
            let overwritten = append(&restored, &["n1"]).await?[0];
            // The new row took the share_seq of the first share B holds past
            // the backup, with another share's content: nothing here passes
            // because the two rows happen to agree or to lie apart.
            let kept = (overwritten, share("n1").share_id);
            let theirs = (later[0], share("l1").share_id);
            ensure!(overwritten == later[0], "the new row took {overwritten}, B holds {later:?}");
            ensure!(shares_of(&pair.b.pool, 0).await?.contains(&theirs));
            ensure!(shares_of(&restored.pool, 0).await?.last() == Some(&kept));
            let silent = own_shares_left_silently_different(&restored.pool, &pair.b.pool).await?;
            ensure!(silent.len() == 3, "before recovery: {silent:?}");

            // B's three shares past the backup come in two batches, the
            // overwritten one in the first: the second is applied all the
            // same.
            let (mut on_restored, metrics) =
                sync_in_batches(&restored, NodeIndex::A, &pair.b_url, 2);
            let first = on_restored.pass().await;
            // Every own share B holds is here as B holds it, or recorded.
            let silent = own_shares_left_silently_different(&restored.pool, &pair.b.pool).await?;
            ensure!(
                silent.is_empty(),
                "recovery ({first:?}) left own shares the peer holds different here with nothing recorded: {silent:?}"
            );
            // The overwritten one cannot be put back: it is recorded, under
            // the share B holds, and the local row is kept, not written over.
            let recorded: Vec<(String, i16)> = sqlx::query_as(
                "SELECT row_key,origin_node FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_share_ledger'",
            )
            .fetch_all(&restored.pool)
            .await?;
            ensure!(recorded == [(theirs.1.clone(), 0)], "{recorded:?}");
            let held = shares_of(&restored.pool, 0).await?;
            ensure!(held.contains(&kept) && !held.contains(&theirs), "{held:?}");
            // The two B holds above it came back as B holds them.
            ensure!(
                held.iter().map(|(seq, _)| *seq).collect::<Vec<_>>()[2..] == later[..],
                "{held:?}"
            );
            // Counted, and the latch unset.
            let scrape = metrics.render();
            ensure!(scraped(&scrape, SHARE_CONFLICTS) >= 1.0, "{scrape}");
            ensure!(scrape.contains("qbit_prism_peer_sync_own_log_caught_up 0"), "{scrape}");
            ensure!(
                first.as_ref().is_err_and(|error| format!("{error:#}").contains("diverged")),
                "{first:?}"
            );
            ensure!(!on_restored.subscribe().borrow().own_log_caught_up);
            ensure!(
                restored.node_lineage().await?.and_then(|lineage| lineage.verified).is_none(),
                "the verification outlived a diverged own log"
            );
            // It stays unset: the next pass, which finds the two shares above
            // the overwritten one held already, meets the difference again.
            let sightings = scraped(&metrics.render(), SHARE_CONFLICTS);
            let again = on_restored.pass().await;
            ensure!(
                again.as_ref().is_err_and(|error| format!("{error:#}").contains("diverged")),
                "{again:?}"
            );
            let scrape = metrics.render();
            ensure!(scraped(&scrape, SHARE_CONFLICTS) > sightings, "{scrape}");
            ensure!(scrape.contains("qbit_prism_peer_sync_own_log_caught_up 0"), "{scrape}");
            // So does a restart, with the peer and without it.
            let (mut restarted, metrics) = sync(&restored, NodeIndex::A, &pair.b_url);
            let refused = restarted.pass().await;
            ensure!(
                refused.as_ref().is_err_and(|error| format!("{error:#}").contains("diverged")),
                "{refused:?}"
            );
            ensure!(metrics
                .render()
                .contains("qbit_prism_peer_sync_own_log_caught_up 0"));
            let (mut cut_off, _) = sync(&restored, NodeIndex::A, &dead_url(&pair.b_url)?);
            ensure!(!cut_off.pass().await?.own_log_caught_up);
            ensure!(
                own_shares_left_silently_different(&restored.pool, &pair.b.pool).await?.is_empty()
            );
            let seen: i64 = sqlx::query_scalar(
                "SELECT seen_count FROM qbit_prism_peer_sync_conflicts WHERE row_key=$1",
            )
            .bind(&theirs.1)
            .fetch_one(&restored.pool)
            .await?;
            ensure!(seen >= 3, "each pass that met the difference counts it: {seen}");
            restored.pool.close().await;
            Ok(())
        }
        .await;
        backup.close(result).await
    })
    .await
}

/// A pool of one connection to `url`: each statement on it runs on that
/// connection, so a transaction opened on it stays open across them.
async fn one_connection(url: &str) -> Result<PgPool> {
    Ok(sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await?)
}

/// `pool`'s node's cursor over the peer's shares and its refused mark.
async fn share_cursor(pool: &PgPool) -> Result<(i64, Option<i64>)> {
    Ok(sqlx::query_as(
        "SELECT scanned_through,ingested_through FROM qbit_prism_peer_sync_cursors WHERE stream='shares'",
    )
    .fetch_one(pool)
    .await?)
}

/// The conflicts `pool`'s database records for shares node A originated.
async fn own_share_conflicts(pool: &PgPool) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT row_key FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_share_ledger' \
         AND origin_node=0 ORDER BY row_key",
    )
    .fetch_all(pool)
    .await?)
}

/// [`sync`], reading the peer's shares `rows` at a time.
fn sync_in_batches(
    ledger: &Ledger,
    node: NodeIndex,
    peer: &str,
    rows: u32,
) -> (PeerSync, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::default());
    let config = DualWriterConfig {
        peer_sync_batch_rows: rows,
        ..config(node, peer, None)
    };
    let (sync, _) = PeerSync::new(ledger.clone(), &config, Some(metrics.clone()));
    (sync, metrics)
}

/// #972, the other way round: the restored node's new share takes a
/// share_seq at which the peer holds nothing, at or below the peer's cursor
/// over this node's shares. No row the peer holds differs here once the
/// lost ones are back, yet the peer reads this node's shares upward from
/// its cursor only and never takes the new one, so the two ledgers would
/// differ for good. Recovery records it as a conflict, under the share held
/// here, and the latch stays unset on the next pass and after a restart.
///
/// The first recovery here fails to record it, as one that crashed at that
/// point would. It must not have kept the lost shares above the new one by
/// then: with those back, the highest own share held agrees with the peer's,
/// and nothing would lead the next recovery to the share below them. And it
/// must have forgotten the last verification by then, which the backup
/// still shows: the latch would set from it.
///
/// Once recorded, the share keeps the latch unset whatever the peer's
/// refused mark does: at the end the mark moves past it.
#[tokio::test]
async fn a_restored_node_whose_new_share_the_peer_will_never_read_never_latches() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["e1", "e2"]).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        let backup = FixtureDatabase::open(&raw, "sync_backup_").await?;
        let result = async {
            pg_copy(&pair.a.pool, &backup).await?;
            // A draws a share_seq it never commits, as an append that rolls
            // back does, so the shares it appends next leave it empty.
            let skipped: i64 =
                sqlx::query_scalar("SELECT nextval('qbit_share_ledger_share_seq_seq')")
                    .fetch_one(&pair.a.pool)
                    .await?;
            let later = append(&pair.a, &["l1", "l2", "l3"]).await?;
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
            pass_until(&mut on_b, async |_| {
                Ok(shares_of(&pair.b.pool, 0).await?.len() == 5)
            })
            .await?;
            let (cursor, refused) = share_cursor(&pair.b.pool).await?;
            // A is rolled back to the backup and appends one share before
            // its own-log recovery has run: at the position B holds nothing
            // at, below the shares B holds and below B's cursor.
            let restored = Ledger::connect(&backup.url, "node-a".into(), 8, true).await?;
            let ours = (append(&restored, &["n1"]).await?[0], share("n1").share_id);
            ensure!(
                ours.0 == skipped && ours.0 < later[0] && ours.0 <= cursor && refused.is_none(),
                "the new row took {}; B holds {later:?}, cursor {cursor}, refused {refused:?}",
                ours.0
            );
            ensure!(shares_of(&pair.b.pool, 0)
                .await?
                .iter()
                .all(|(seq, _)| *seq != ours.0));

            // Recording a conflict fails, for the first recovery only.
            sqlx::raw_sql(
                "CREATE FUNCTION fail_record() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 RAISE EXCEPTION 'recording the conflict fails'; END $$; \
                 CREATE TRIGGER fail_record BEFORE INSERT ON qbit_prism_peer_sync_conflicts \
                 FOR EACH ROW EXECUTE FUNCTION fail_record();",
            )
            .execute(&restored.pool)
            .await?;
            let (mut stopped, metrics) = sync(&restored, NodeIndex::A, &pair.b_url);
            let cut_short = stopped.pass().await;
            ensure!(
                cut_short.as_ref().is_err_and(|error| {
                    let error = format!("{error:#}");
                    error.contains("recording the conflict fails") && !error.contains("diverged")
                }),
                "{cut_short:?}"
            );
            // Nothing above the new share was taken back before it was
            // recorded, and the latch is unset.
            let kept = shares_of(&restored.pool, 0).await?;
            ensure!(
                kept.len() == 3 && kept.contains(&ours),
                "a recovery that failed to record the share the peer never reads kept {kept:?}"
            );
            ensure!(own_share_conflicts(&restored.pool).await?.is_empty());
            // The backup shows the evidence of its last verification, as a
            // restore that kept the timeline does. Recovery forgot it before
            // it tried to record the share, so neither the failed pass nor a
            // start without the peer sets the latch from it.
            ensure!(
                metrics
                    .render()
                    .contains("qbit_prism_peer_sync_own_log_caught_up 0"),
                "the recovery that failed to record the share set the latch"
            );
            ensure!(
                restored
                    .node_lineage()
                    .await?
                    .and_then(|lineage| lineage.verified)
                    .is_none(),
                "the verification outlived a share the peer never reads"
            );
            let (mut cut_off, _) = sync(&restored, NodeIndex::A, &dead_url(&pair.b_url)?);
            ensure!(!cut_off.pass().await?.own_log_caught_up);
            sqlx::raw_sql("DROP TRIGGER fail_record ON qbit_prism_peer_sync_conflicts")
                .execute(&restored.pool)
                .await?;

            // The node starts again: the share is found, as it would have
            // been the first time.
            let (mut on_restored, metrics) = sync(&restored, NodeIndex::A, &pair.b_url);
            let first = on_restored.pass().await;
            // The shares B holds are back as B holds them: no row B holds
            // differs here, and none is recorded.
            ensure!(share_rows(&restored.pool, 0).await?.len() == 6);
            ensure!(
                own_shares_left_silently_different(&restored.pool, &pair.b.pool)
                    .await?
                    .is_empty()
            );
            // The share B will never read is recorded, and kept.
            let recorded = own_share_conflicts(&restored.pool).await?;
            ensure!(
                recorded == [ours.1.as_str()],
                "recovery ({first:?}) recorded {recorded:?} for the share the peer never reads"
            );
            ensure!(shares_of(&restored.pool, 0).await?.contains(&ours));
            let scrape = metrics.render();
            ensure!(scraped(&scrape, SHARE_CONFLICTS) >= 1.0, "{scrape}");
            ensure!(
                scrape.contains("qbit_prism_peer_sync_own_log_caught_up 0"),
                "{scrape}"
            );
            ensure!(
                first
                    .as_ref()
                    .is_err_and(|error| format!("{error:#}").contains("diverged")),
                "{first:?}"
            );
            ensure!(
                restored
                    .node_lineage()
                    .await?
                    .and_then(|lineage| lineage.verified)
                    .is_none(),
                "the verification outlived a diverged own log"
            );
            // It stays unset on the next pass and after a restart, with the
            // peer and without it, and each sighting is counted.
            let sightings = scraped(&metrics.render(), SHARE_CONFLICTS);
            let again = on_restored.pass().await;
            ensure!(
                again
                    .as_ref()
                    .is_err_and(|error| format!("{error:#}").contains("diverged")),
                "{again:?}"
            );
            ensure!(scraped(&metrics.render(), SHARE_CONFLICTS) > sightings);
            let (mut restarted, metrics) = sync(&restored, NodeIndex::A, &pair.b_url);
            let refused = restarted.pass().await;
            ensure!(
                refused
                    .as_ref()
                    .is_err_and(|error| format!("{error:#}").contains("diverged")),
                "{refused:?}"
            );
            ensure!(metrics
                .render()
                .contains("qbit_prism_peer_sync_own_log_caught_up 0"));
            let (mut cut_off, _) = sync(&restored, NodeIndex::A, &dead_url(&pair.b_url)?);
            ensure!(!cut_off.pass().await?.own_log_caught_up);
            ensure!(own_share_conflicts(&restored.pool).await? == [ours.1.as_str()]);
            // And B, pulling from the restored node, never takes it.
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &backup.url);
            for _ in 0..3 {
                on_b.pass().await?;
            }
            let theirs = shares_of(&pair.b.pool, 0).await?;
            ensure!(theirs.len() == 5 && !theirs.contains(&ours), "{theirs:?}");
            // B's refused mark moves past the recorded share, as it does when
            // B refuses a later share of this node's. The share is recorded:
            // it keeps the latch unset until it is resolved, wherever the
            // mark stands.
            sqlx::query(
                "UPDATE qbit_prism_peer_sync_cursors SET ingested_through=$1 WHERE stream='shares'",
            )
            .bind(later[2])
            .execute(&pair.b.pool)
            .await?;
            let (cursor, refused) = share_cursor(&pair.b.pool).await?;
            ensure!(
                refused.is_some_and(|refused| ours.0 < refused && refused <= cursor),
                "{ours:?} {refused:?} {cursor}"
            );
            let (mut past_the_mark, metrics) = sync(&restored, NodeIndex::A, &pair.b_url);
            let refused = past_the_mark.pass().await;
            ensure!(
                refused
                    .as_ref()
                    .is_err_and(|error| format!("{error:#}").contains("diverged")),
                "with the peer's refused mark past the recorded share: {refused:?}"
            );
            ensure!(metrics
                .render()
                .contains("qbit_prism_peer_sync_own_log_caught_up 0"));
            restored.pool.close().await;
            Ok(())
        }
        .await;
        backup.close(result).await
    })
    .await
}

/// Start an own-log recovery of A and stop it at its read of the batch of
/// its own shares B holds, after it has read the ranges B's ledger has a
/// partition attached for, or, with `before_it`, at the single-row read
/// that precedes that: the recovery's task, the connection to B whose
/// transaction holds it there (roll it back to let the read go), and the
/// recovery's backend on B.
///
/// It is stopped at each of its reads of B's rows in turn, on the header
/// mappings every one of them reads, until it stands at the read of the
/// batch: the next request for the mappings waits behind the read it lets
/// through, and is granted when that ends.
async fn recovery_at_its_batch_read(
    pair: &Pair,
    before_it: bool,
) -> Result<(tokio::task::JoinHandle<Result<PassReport>>, PgPool, i32)> {
    let batch_read = "WITH picked AS MATERIALIZED (SELECT s.* FROM qbit_share_ledger s \
                      WHERE s.origin_node BETWEEN $1 AND $1 AND s.share_seq>$2";
    ensure!(peer::shares_of_sql().starts_with(batch_read));
    let mappings = "LOCK TABLE qbit_prism_share_hashes IN ACCESS EXCLUSIVE MODE";
    let mut holder = one_connection(&pair.b_url).await?;
    let mut holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&holder)
        .await?;
    sqlx::raw_sql(&format!("BEGIN; {mappings}"))
        .execute(&holder)
        .await?;
    let recovery = tokio::spawn({
        let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        async move { restarted.pass().await }
    });
    // Three waits stand before the batch's: the read of the highest own
    // share B holds waits when it is prepared and again when it runs, and
    // the read at A's own cursor, which is the lower since A has appended
    // since it last pulled, runs the statement already prepared.
    let mut single_rows = 0;
    loop {
        let waiting = blocked_by(&pair.b.pool, holder_pid, "WITH picked AS MATERIALIZED").await?;
        let read: String = sqlx::query_scalar("SELECT query FROM pg_stat_activity WHERE pid=$1")
            .bind(waiting)
            .fetch_one(&pair.b.pool)
            .await?;
        if read.starts_with(batch_read) {
            ensure!(!before_it, "no single-row read stood before the batch's");
            return Ok((recovery, holder, waiting));
        }
        single_rows += 1;
        if before_it && single_rows == 3 {
            return Ok((recovery, holder, waiting));
        }
        let next = one_connection(&pair.b_url).await?;
        let next_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&next)
            .await?;
        sqlx::raw_sql("BEGIN").execute(&next).await?;
        let queued = tokio::spawn({
            let next = next.clone();
            async move { sqlx::raw_sql(mappings).execute(&next).await }
        });
        blocked_by(&pair.b.pool, holder_pid, mappings).await?;
        sqlx::raw_sql("ROLLBACK").execute(&holder).await?;
        holder.close().await;
        queued.await??;
        (holder, holder_pid) = (next, next_pid);
    }
}

/// #972: a restart with nothing lost records no conflict and sets the
/// latch, whatever the peer has yet to take or has refused. Each case is an
/// own share held here that the peer does not hold, and each fails one
/// bound of the rule for a share the peer will never read: one below every
/// share the peer holds (its retention dropped what this node keeps), an
/// accepted one the peer refused (at or below its refused mark), a rejected
/// one it refused (which leaves no mark), and those above its cursor, which
/// it has yet to read. Two cases are the read order: a pull that lands
/// after recovery read the peer's cursor and before it reads the peer's
/// rows, and one that lands after it read the peer's rows and before the
/// peer's cursor is read again. The last four are about the peer's
/// partitions: one it had detached when its rows were read and has attached
/// again since, a share in one it has archived and detached while it keeps
/// an older one, one it starts to detach between the recovery's read of its
/// attached ranges and its read of its rows, and one whose detach commits
/// just before those two reads.
#[tokio::test]
async fn a_restart_with_nothing_lost_never_takes_the_peers_backlog_or_refusals_for_a_rollback(
) -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        // A restart of A: caught up in one pass, and no conflict for a share
        // A originated, in the table or in the pass.
        let restart = async |case: &str| -> Result<()> {
            let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
            let report = restarted.pass().await;
            let recorded = own_share_conflicts(&pair.a.pool).await?;
            ensure!(recorded.is_empty(), "{case}: {recorded:?} after {report:?}");
            ensure!(
                report.as_ref().is_ok_and(|report| report.own_log_caught_up),
                "{case}: {report:?}"
            );
            ensure!(
                pair.a.node_lineage().await?.and_then(|lineage| lineage.verified).is_some(),
                "{case}: no verification"
            );
            Ok(())
        };
        // 1. An own share B never held, below every one it holds: B's
        //    cursor starts above it.
        let old = append(&pair.a, &["old"]).await?[0];
        sqlx::query("INSERT INTO qbit_prism_peer_sync_cursors(stream,peer_node,scanned_through) VALUES('shares',0,$1)")
            .bind(old)
            .execute(&pair.b.pool)
            .await?;
        let held = (append(&pair.a, &["held"]).await?[0], share("held").share_id);
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| Ok(shares_of(&pair.b.pool, 0).await? == std::slice::from_ref(&held))).await?;
        let (cursor, refused) = share_cursor(&pair.b.pool).await?;
        ensure!(old < held.0 && held.0 <= cursor && refused.is_none(), "{old} {cursor} {refused:?}");
        restart("a share below every one the peer holds").await?;
        // 2. An accepted share B refuses, crediting its header to another
        //    share, and a rejected one B refuses, holding its ID as a
        //    rejected share of its own.
        let contested = append(&pair.a, &["contested"]).await?[0];
        let rejected_twice = format!("worker:{}", hex("rejected twice"));
        for pool in [&pair.a.pool, &pair.b.pool] {
            sqlx::query("INSERT INTO qbit_share_ledger(share_id,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,accepted,reject_reason,writer_id,writer_epoch) VALUES($1,'miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',to_timestamp(0.001),1,clock_timestamp(),false,'stale-job','writer',0)")
                .bind(&rejected_twice).execute(pool).await?;
        }
        let rejected: i64 = sqlx::query_scalar("SELECT share_seq FROM qbit_share_ledger WHERE share_id=$1")
            .bind(&rejected_twice)
            .fetch_one(&pair.a.pool)
            .await?;
        let header = hex("contested");
        let mut tx = pair.b.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(ORDER_LOCK).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO qbit_share_ledger(share_id,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,writer_id,writer_epoch) VALUES($1,'miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',to_timestamp(0.001),1,clock_timestamp(),'node-b',0)")
            .bind(format!("other:{header}")).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO qbit_prism_share_hashes(header_hash,share_id) VALUES($1,$2)")
            .bind(&header).bind(format!("other:{header}")).execute(&mut *tx).await?;
        tx.commit().await?;
        pass_until(&mut on_b, async |_| {
            Ok(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_share_ledger' AND origin_node=0").await? == 2)
        })
        .await?;
        let (cursor, refused) = share_cursor(&pair.b.pool).await?;
        ensure!(
            contested < rejected && rejected <= cursor && refused == Some(contested),
            "{contested} {rejected} {cursor} {refused:?}"
        );
        ensure!(shares_of(&pair.b.pool, 0).await? == std::slice::from_ref(&held));
        // 3. Shares B has yet to read: above its cursor.
        let ahead = append(&pair.a, &["ahead1", "ahead2"]).await?;
        ensure!(ahead[0] > cursor);
        restart("shares the peer refused, and shares above its cursor").await?;
        // 4. B pulls those two after A's recovery has read B's cursor and
        //    before it reads any row B holds: the recovery waits at its
        //    first statement after the cursor, on a table only A reads.
        let mut lock = pair.a.pool.begin().await?;
        let blocker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *lock)
            .await?;
        sqlx::raw_sql("LOCK TABLE qbit_prism_peer_sync_conflicts IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await?;
        let recovery = tokio::spawn({
            let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
            async move { restarted.pass().await }
        });
        blocked_by(&pair.a.pool, blocker, "SELECT row_key FROM qbit_prism_peer_sync_conflicts").await?;
        pass_until(&mut on_b, async |_| Ok(shares_of(&pair.b.pool, 0).await?.len() == 3)).await?;
        let (moved, _) = share_cursor(&pair.b.pool).await?;
        ensure!(moved >= ahead[1] && moved > cursor, "{cursor} {moved}");
        lock.rollback().await?;
        let report = recovery.await?;
        let recorded = own_share_conflicts(&pair.a.pool).await?;
        ensure!(recorded.is_empty(), "a pull between the two reads: {recorded:?} after {report:?}");
        ensure!(
            report.as_ref().is_ok_and(|report| report.own_log_caught_up),
            "a pull between the two reads: {report:?}"
        );
        // 5. The other side of the read order: a pull that lands after the
        //    recovery has read the rows B holds, and before B's cursor is
        //    read again. The cursor the rule uses is the one read before
        //    those rows; one read after them has passed a share they lack.
        //    B's pull stops before its commit, the share inserted and its
        //    cursor moved, and neither visible yet.
        let late = (append(&pair.a, &["late"]).await?[0], share("late").share_id);
        gate_on(
            &pair.b.pool,
            "AFTER INSERT OR UPDATE ON qbit_prism_peer_sync_cursors FOR EACH ROW WHEN (NEW.stream='shares')",
        )
        .await?;
        let mut gate = pair.b.pool.acquire().await?;
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate)
            .await?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(BLOB_GATE)
            .execute(&mut *gate)
            .await?;
        let pull = tokio::spawn(async move { on_b.pass().await });
        let pull_pid = blocked_by(
            &pair.b.pool,
            gate_pid,
            "INSERT INTO qbit_prism_peer_sync_cursors",
        )
        .await?;
        ensure!(shares_of(&pair.b.pool, 0).await?.len() == 3);
        // The recovery reads B's cursor, which the pull has yet to move,
        // and waits at its first statement after it, as in 4.
        let mut lock = pair.a.pool.begin().await?;
        let blocker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *lock)
            .await?;
        sqlx::raw_sql("LOCK TABLE qbit_prism_peer_sync_conflicts IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await?;
        let recovery = tokio::spawn({
            let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
            async move { restarted.pass().await }
        });
        blocked_by(&pair.a.pool, blocker, "SELECT row_key FROM qbit_prism_peer_sync_conflicts").await?;
        // From here B's cursor cannot be read before the pull has
        // committed: a request for the table waits behind the pull's own
        // lock on it, and every later read of the table waits behind that
        // request.
        let queue = one_connection(&pair.b_url).await?;
        let queue_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&queue)
            .await?;
        sqlx::raw_sql("BEGIN").execute(&queue).await?;
        let queued = tokio::spawn({
            let queue = queue.clone();
            async move {
                sqlx::raw_sql("LOCK TABLE qbit_prism_peer_sync_cursors IN ACCESS EXCLUSIVE MODE")
                    .execute(&queue)
                    .await?;
                sqlx::raw_sql("ROLLBACK").execute(&queue).await?;
                anyhow::Ok(())
            }
        });
        blocked_by(&pair.b.pool, pull_pid, "LOCK TABLE qbit_prism_peer_sync_cursors").await?;
        // The recovery goes on: it reads the rows B holds, without the
        // share the pull has yet to commit, and waits at its next read of
        // B's cursor.
        lock.rollback().await?;
        blocked_by(
            &pair.b.pool,
            queue_pid,
            "SELECT stream,scanned_through,ingested_through FROM qbit_prism_peer_sync_cursors",
        )
        .await?;
        ensure!(shares_of(&pair.b.pool, 0).await?.len() == 3);
        // The pull lands, and then B's cursor can be read.
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(BLOB_GATE)
            .execute(&mut *gate)
            .await?;
        queued.await??;
        queue.close().await;
        pull.await??;
        let report = recovery.await?;
        ensure!(shares_of(&pair.b.pool, 0).await?.contains(&late));
        ensure!(share_cursor(&pair.b.pool).await?.0 >= late.0);
        let recorded = own_share_conflicts(&pair.a.pool).await?;
        ensure!(
            recorded.is_empty(),
            "a pull after the peer's rows were read: {recorded:?} after {report:?}"
        );
        ensure!(
            report.as_ref().is_ok_and(|report| report.own_log_caught_up),
            "a pull after the peer's rows were read: {report:?}"
        );
        // 6. A partition B has detached when the recovery reads B's rows,
        //    and has attached again (an archive restored) before the
        //    recovery looks for the shares those rows lack. A's share in it
        //    is one B holds: the rows were read without it only because its
        //    range was not attached while they were.
        let bounds: Vec<(i64, i64)> = sqlx::query_as(
            "SELECT lower_seq,upper_seq FROM qbit_prism_share_partitions WHERE state='attached' \
             AND lower_seq>$1 ORDER BY lower_seq LIMIT 3",
        )
        .bind(late.0)
        .fetch_all(&pair.a.pool)
        .await?;
        ensure!(bounds.len() == 3, "{bounds:?}");
        sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
            .bind(bounds[0].0 + 10)
            .execute(&pair.a.pool)
            .await?;
        let back = (append(&pair.a, &["back"]).await?[0], share("back").share_id);
        ensure!(bounds[0].0 < back.0 && back.0 < bounds[0].1, "{back:?} {bounds:?}");
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.contains(&back))
        })
        .await?;
        let partition: String = sqlx::query_scalar(
            "SELECT partition_name FROM qbit_prism_share_partitions WHERE lower_seq<=$1 AND upper_seq>$1",
        )
        .bind(back.0)
        .fetch_one(&pair.b.pool)
        .await?;
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {partition}"
        ))
        .execute(&pair.b.pool)
        .await?;
        ensure!(!shares_of(&pair.b.pool, 0).await?.contains(&back));
        ensure!(share_cursor(&pair.b.pool).await?.0 >= back.0);
        let (recovery, holder, _) = recovery_at_its_batch_read(pair, false).await?;
        // A's own ledger is taken before the batch is read, so the recovery
        // stops again at its first read of it afterwards: the one that looks
        // for the own shares the batch lacks.
        let mut own = pair.a.pool.begin().await?;
        let own_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *own)
            .await?;
        sqlx::raw_sql("LOCK TABLE qbit_share_ledger IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *own)
            .await?;
        sqlx::raw_sql("ROLLBACK").execute(&holder).await?;
        holder.close().await;
        blocked_by(
            &pair.a.pool,
            own_pid,
            "SELECT l.share_seq,l.share_id FROM qbit_share_ledger l",
        )
        .await?;
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger ATTACH PARTITION {partition} FOR VALUES FROM ({}) TO ({})",
            bounds[0].0, bounds[0].1
        ))
        .execute(&pair.b.pool)
        .await?;
        ensure!(shares_of(&pair.b.pool, 0).await?.contains(&back));
        own.rollback().await?;
        let report = recovery.await?;
        let recorded = own_share_conflicts(&pair.a.pool).await?;
        ensure!(
            recorded.is_empty(),
            "a partition the peer attached again during the pass: {recorded:?} after {report:?}"
        );
        ensure!(
            report.as_ref().is_ok_and(|report| report.own_log_caught_up),
            "a partition the peer attached again during the pass: {report:?}"
        );
        // 7. A share in a range B has archived and detached, above an older
        //    one B keeps. B detaches a partition on its own conditions,
        //    whatever older ones stay attached, so the older rows B holds
        //    say nothing of this one.
        let bounds = bounds[1..].to_vec();
        let mut beyond = Vec::new();
        for (lower, upper) in &bounds {
            sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
                .bind(lower + 10)
                .execute(&pair.a.pool)
                .await?;
            let at = append(&pair.a, &[&format!("in the partition from {lower}")]).await?[0];
            ensure!(*lower < at && at < *upper, "{at} in {lower}..{upper}");
            beyond.push(at);
        }
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            let held: Vec<i64> = shares_of(&pair.b.pool, 0)
                .await?
                .into_iter()
                .map(|(seq, _)| seq)
                .collect();
            Ok(beyond.iter().all(|at| held.contains(at)))
        })
        .await?;
        let partition: String = sqlx::query_scalar(
            "SELECT partition_name FROM qbit_prism_share_partitions WHERE lower_seq<=$1 AND upper_seq>$1",
        )
        .bind(beyond[0])
        .fetch_one(&pair.b.pool)
        .await?;
        sqlx::raw_sql(&format!(
            "ALTER TABLE qbit_share_ledger DETACH PARTITION {partition}"
        ))
        .execute(&pair.b.pool)
        .await?;
        let held: Vec<i64> = shares_of(&pair.b.pool, 0)
            .await?
            .into_iter()
            .map(|(seq, _)| seq)
            .collect();
        ensure!(
            !held.contains(&beyond[0]) && held.contains(&beyond[1]) && held.contains(&late.0),
            "{held:?} {beyond:?}"
        );
        ensure!(share_cursor(&pair.b.pool).await?.0 >= beyond[1]);
        restart("a share in a range the peer has detached, above one it keeps").await?;
        // 8. A partition B starts to detach after the recovery has read the
        //    ranges B has attached and before it reads B's rows. The two
        //    reads are one: the detach marks its partition, which the rows'
        //    read still sees, and finishes only when the recovery's
        //    transaction is over.
        let (lower, upper): (i64, i64) = sqlx::query_as(
            "SELECT lower_seq,upper_seq FROM qbit_prism_share_partitions WHERE state='attached' \
             AND lower_seq>$1 ORDER BY lower_seq LIMIT 1",
        )
        .bind(beyond[1])
        .fetch_one(&pair.a.pool)
        .await?;
        sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
            .bind(lower + 10)
            .execute(&pair.a.pool)
            .await?;
        let leaving = (append(&pair.a, &["leaving"]).await?[0], share("leaving").share_id);
        ensure!(lower < leaving.0 && leaving.0 < upper, "{leaving:?} in {lower}..{upper}");
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.contains(&leaving))
        })
        .await?;
        let partition: String = sqlx::query_scalar(
            "SELECT partition_name FROM qbit_prism_share_partitions WHERE lower_seq<=$1 AND upper_seq>$1",
        )
        .bind(leaving.0)
        .fetch_one(&pair.b.pool)
        .await?;
        let (recovery, holder, reader) = recovery_at_its_batch_read(pair, false).await?;
        let detach = tokio::spawn({
            let pool = pair.b.pool.clone();
            let statement = format!(
                "ALTER TABLE qbit_share_ledger DETACH PARTITION {partition} CONCURRENTLY"
            );
            async move { sqlx::raw_sql(&statement).execute(&pool).await }
        });
        // The detach has marked the partition and waits for the recovery's
        // transaction, which holds the parent table.
        blocked_by(&pair.b.pool, reader, "ALTER TABLE qbit_share_ledger DETACH PARTITION").await?;
        ensure!(
            count(
                &pair.b.pool,
                &format!(
                    "SELECT count(*) FROM pg_inherits WHERE inhrelid='{partition}'::regclass AND inhdetachpending"
                )
            )
            .await?
                == 1
        );
        ensure!(!shares_of(&pair.b.pool, 0).await?.contains(&leaving));
        sqlx::raw_sql("ROLLBACK").execute(&holder).await?;
        holder.close().await;
        let report = recovery.await?;
        detach.await??;
        let recorded = own_share_conflicts(&pair.a.pool).await?;
        ensure!(
            recorded.is_empty(),
            "a partition the peer began to detach between the two reads: {recorded:?} after {report:?}"
        );
        ensure!(
            report.as_ref().is_ok_and(|report| report.own_log_caught_up),
            "a partition the peer began to detach between the two reads: {report:?}"
        );
        // 9. A plain detach that commits after the recovery's last read
        //    before the batch's transaction. It waits for that read, runs
        //    when it ends, and stays uncommitted until the recovery waits
        //    for it: at the lock on the parent table that its transaction
        //    takes before either read. Had it read the ranges first, they
        //    would name a partition the rows' read no longer finds.
        // The next partition up, which A attaches as its sequence nears it.
        let (lower, upper) = (upper, upper + (upper - lower));
        sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
            .bind(lower + 10)
            .execute(&pair.a.pool)
            .await?;
        sqlx::raw_sql("SELECT qbit_prism_share_partition_ensure()")
            .execute(&pair.a.pool)
            .await?;
        let gone = (append(&pair.a, &["gone"]).await?[0], share("gone").share_id);
        ensure!(lower < gone.0 && gone.0 < upper, "{gone:?} in {lower}..{upper}");
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.contains(&gone))
        })
        .await?;
        let partition: String = sqlx::query_scalar(
            "SELECT partition_name FROM qbit_prism_share_partitions WHERE lower_seq<=$1 AND upper_seq>$1",
        )
        .bind(gone.0)
        .fetch_one(&pair.b.pool)
        .await?;
        let (recovery, holder, reader) = recovery_at_its_batch_read(pair, true).await?;
        let detaching = one_connection(&pair.b_url).await?;
        let detaching_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&detaching)
            .await?;
        sqlx::raw_sql("BEGIN").execute(&detaching).await?;
        let detach = tokio::spawn({
            let detaching = detaching.clone();
            let statement = format!("ALTER TABLE qbit_share_ledger DETACH PARTITION {partition}");
            async move { sqlx::raw_sql(&statement).execute(&detaching).await }
        });
        blocked_by(&pair.b.pool, reader, "ALTER TABLE qbit_share_ledger DETACH PARTITION").await?;
        sqlx::raw_sql("ROLLBACK").execute(&holder).await?;
        holder.close().await;
        detach.await??;
        // The detach has run and holds the parent table; the recovery waits
        // for it.
        blocked_by(&pair.b.pool, detaching_pid, "").await?;
        sqlx::raw_sql("COMMIT").execute(&detaching).await?;
        detaching.close().await;
        let report = recovery.await?;
        ensure!(!shares_of(&pair.b.pool, 0).await?.contains(&gone));
        let recorded = own_share_conflicts(&pair.a.pool).await?;
        ensure!(
            recorded.is_empty(),
            "a partition the peer detached before the batch's transaction: {recorded:?} after {report:?}"
        );
        ensure!(
            report.as_ref().is_ok_and(|report| report.own_log_caught_up),
            "a partition the peer detached before the batch's transaction: {report:?}"
        );
        Ok(())
    })
    .await
}

/// #972: the shares a rolled-back node lost can lie below the ones it has
/// appended since, where a read of the peer's rows above the highest one
/// held here never reaches. Here the restored node's sequence was raised
/// above the peer's cursor before it appended, as its pulls of the peer's
/// rows raise it, so its new share collides with nothing and the peer will
/// read it. Recovery finds where the two copies stop agreeing and takes the
/// lost shares back from there upward, in batches.
///
/// Twice. First the peer has yet to read the new share, and the restored
/// database's own cursor over the peer's shares lies above the lost ones,
/// as a frontend that went on running its passes after the rollback leaves
/// it: the highest own share the peer holds at or below the highest held
/// here is a lost one, and the search down from it finds the end of the
/// agreement. A pass whose first statement after that comparison fails
/// leaves the latch unset although the database still shows its last
/// verification; a batch that fails stops the pass with the latch unset and
/// the batches before it kept; the next pass finds the new end of the
/// agreement and takes back the rest.
///
/// Then the peer has read the new share before the recovery runs, so the
/// highest own share held here is one the peer holds alike, and proves
/// nothing about the ones below it. The restored database's own cursor over
/// the peer's shares is the backup's, below everything appended since, and
/// recovery compares from there.
#[tokio::test]
async fn a_restored_node_takes_back_the_own_shares_below_the_ones_it_appended_since() -> Result<()>
{
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    takes_back_the_own_shares_below_the_ones_appended_since(&raw, false).await?;
    takes_back_the_own_shares_below_the_ones_appended_since(&raw, true).await
}

/// [`a_restored_node_takes_back_the_own_shares_below_the_ones_it_appended_since`],
/// with the peer having read the restored node's new share before the
/// recovery runs, or not.
async fn takes_back_the_own_shares_below_the_ones_appended_since(
    raw: &str,
    the_peer_read_the_new_share: bool,
) -> Result<()> {
    pair(raw, async |pair| {
        let early = append(&pair.a, &["e1", "e2"]).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        let backup = FixtureDatabase::open(raw, "sync_backup_").await?;
        let result = async {
            pg_copy(&pair.a.pool, &backup).await?;
            let names: Vec<String> = (1..=11).map(|n| format!("lost{n}")).collect();
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let lost = append(&pair.a, &names).await?;
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
            pass_until(&mut on_b, async |_| {
                Ok(shares_of(&pair.b.pool, 0).await?.len() == 13)
            })
            .await?;
            let (cursor, _) = share_cursor(&pair.b.pool).await?;
            let restored = Ledger::connect(&backup.url, "node-a".into(), 8, true).await?;
            sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
                .bind(cursor + cursor % 2 + 10)
                .execute(&restored.pool)
                .await?;
            let fresh = (append(&restored, &["n1"]).await?[0], share("n1").share_id);
            ensure!(
                fresh.0 > cursor && fresh.0 > lost[10],
                "{fresh:?} {cursor} {lost:?}"
            );
            let positions = async |pool: &PgPool| -> Result<Vec<i64>> {
                Ok(shares_of(pool, 0)
                    .await?
                    .into_iter()
                    .map(|(seq, _)| seq)
                    .collect())
            };
            // The backup shows the evidence of its last verification, on the
            // server it is restored on: a restore that kept the timeline.
            ensure!(restored
                .node_lineage()
                .await?
                .and_then(|lineage| lineage.verified)
                .is_some());
            let (mut on_restored, metrics) =
                sync_in_batches(&restored, NodeIndex::A, &pair.b_url, 4);
            if the_peer_read_the_new_share {
                // B reads the new share from the restored node before its
                // recovery runs: the highest own share held here is then one
                // B holds alike, above the eleven B holds and this database
                // lacks.
                let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &backup.url);
                pass_until(&mut on_b, async |_| {
                    Ok(shares_of(&pair.b.pool, 0).await?.contains(&fresh))
                })
                .await?;
                ensure!(share_cursor(&pair.b.pool).await?.0 >= fresh.0);
                let own_cursor = restored.peer_sync_cursor("shares").await?;
                ensure!(
                    own_cursor.is_none_or(|(scanned, _)| scanned < lost[0]),
                    "the restored database's cursor over the peer's shares: {own_cursor:?}"
                );
                let report = on_restored.pass().await;
                ensure!(
                    positions(&restored.pool).await? == [&early[..], &lost[..], &[fresh.0]].concat(),
                    "after {report:?} the restored node holds {:?}",
                    positions(&restored.pool).await?
                );
                ensure!(
                    report.as_ref().is_ok_and(|report| report.own_log_caught_up),
                    "{report:?}"
                );
            } else {
                // A frontend that went on running its passes after the
                // rollback has scanned the peer's ledger past the lost shares.
                sqlx::query(
                    "INSERT INTO qbit_prism_peer_sync_cursors(stream,peer_node,scanned_through) \
                     VALUES('shares',1,$1) ON CONFLICT(stream) DO UPDATE SET \
                     scanned_through=EXCLUDED.scanned_through",
                )
                .bind(lost[10])
                .execute(&restored.pool)
                .await?;
                // Forgetting the verification fails, once: the first
                // statement after the comparison that found a lost share.
                // Putting the seventh lost share back fails, once.
                sqlx::raw_sql(&format!(
                    "CREATE FUNCTION fail_forget() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                     RAISE EXCEPTION 'forgetting the verification fails'; END $$; \
                     CREATE TRIGGER fail_forget BEFORE UPDATE ON qbit_prism_node_lineage FOR EACH ROW \
                     WHEN (OLD.verified_at IS NOT NULL AND NEW.verified_at IS NULL) \
                     EXECUTE FUNCTION fail_forget(); \
                     CREATE FUNCTION fail_put_back() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                     RAISE EXCEPTION 'putting the lost share back fails'; END $$; \
                     CREATE TRIGGER fail_put_back BEFORE INSERT ON qbit_share_ledger FOR EACH ROW \
                     WHEN (NEW.share_id='{}') EXECUTE FUNCTION fail_put_back();",
                    share("lost7").share_id
                ))
                .execute(&restored.pool)
                .await?;
                let unforgotten = on_restored.pass().await;
                ensure!(
                    unforgotten.as_ref().is_err_and(|error| {
                        let error = format!("{error:#}");
                        error.contains("forgetting the verification fails")
                            && !error.contains("diverged")
                    }),
                    "{unforgotten:?}"
                );
                // The database still shows the verification, and the pass
                // that knew of a lost share did not set the latch from it.
                ensure!(restored
                    .node_lineage()
                    .await?
                    .and_then(|lineage| lineage.verified)
                    .is_some());
                ensure!(
                    metrics
                        .render()
                        .contains("qbit_prism_peer_sync_own_log_caught_up 0"),
                    "a pass that found a lost own share and failed at its next statement set the latch"
                );
                ensure!(
                    positions(&restored.pool).await? == [&early[..], &[fresh.0]].concat()
                );
                sqlx::raw_sql("DROP TRIGGER fail_forget ON qbit_prism_node_lineage")
                    .execute(&restored.pool)
                    .await?;
                let cut_short = on_restored.pass().await;
                ensure!(
                    cut_short.as_ref().is_err_and(|error| {
                        let error = format!("{error:#}");
                        error.contains("putting the lost share back fails")
                            && !error.contains("diverged")
                    }),
                    "{cut_short:?}"
                );
                // The first batch is back, below the share appended since,
                // and nothing above it; the latch is unset, with the peer and
                // without it.
                ensure!(
                    positions(&restored.pool).await?
                        == [&early[..], &lost[..4], &[fresh.0]].concat(),
                    "{:?}",
                    positions(&restored.pool).await?
                );
                ensure!(metrics
                    .render()
                    .contains("qbit_prism_peer_sync_own_log_caught_up 0"));
                ensure!(
                    restored
                        .node_lineage()
                        .await?
                        .and_then(|lineage| lineage.verified)
                        .is_none(),
                    "the verification outlived missing own rows"
                );
                let (mut cut_off, _) = sync(&restored, NodeIndex::A, &dead_url(&pair.b_url)?);
                ensure!(!cut_off.pass().await?.own_log_caught_up);
                sqlx::raw_sql("DROP TRIGGER fail_put_back ON qbit_share_ledger")
                    .execute(&restored.pool)
                    .await?;
                // The next pass takes back the rest, and the latch is set.
                let report = on_restored.pass().await?;
                ensure!(report.own_log_caught_up, "{report:?}");
                ensure!(
                    positions(&restored.pool).await?
                        == [&early[..], &lost[..], &[fresh.0]].concat()
                );
            }
            // Every share B holds is here as B holds it, and nothing is
            // recorded.
            ensure!(
                share_rows(&restored.pool, 0).await?[..13]
                    == share_rows(&pair.b.pool, 0).await?[..13]
            );
            ensure!(
                count(
                    &restored.pool,
                    "SELECT count(*) FROM qbit_prism_peer_sync_conflicts"
                )
                .await?
                    == 0
            );
            ensure!(scraped(&metrics.render(), SHARE_CONFLICTS) == 0.0);
            // B reads the share appended since, if it had not: it lies above
            // B's cursor.
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &backup.url);
            pass_until(&mut on_b, async |_| {
                Ok(shares_of(&pair.b.pool, 0).await?.contains(&fresh))
            })
            .await?;
            ensure!(share_rows(&pair.b.pool, 0).await? == share_rows(&restored.pool, 0).await?);
            ensure!(
                count(
                    &pair.b.pool,
                    "SELECT count(*) FROM qbit_prism_peer_sync_conflicts"
                )
                .await?
                    == 0
            );
            restored.pool.close().await;
            Ok(())
        }
        .await;
        backup.close(result).await
    })
    .await
}

/// Detach the partition of `ledger`'s share ledger that holds `share_seq`,
/// as share-archive does once the partition is archived and verified: the
/// table leaves the parent, and the catalog records it detached.
async fn detach_the_partition_of(ledger: &Ledger, share_seq: i64) -> Result<String> {
    let partition: String = sqlx::query_scalar(
        "SELECT partition_name FROM qbit_prism_share_partitions WHERE state='attached' \
         AND (lower_seq IS NULL OR lower_seq<=$1) AND upper_seq>$1",
    )
    .bind(share_seq)
    .fetch_one(&ledger.pool)
    .await?;
    sqlx::raw_sql(&format!(
        "ALTER TABLE qbit_share_ledger DETACH PARTITION {partition}"
    ))
    .execute(&ledger.pool)
    .await?;
    sqlx::query(
        "UPDATE qbit_prism_share_partitions SET state='detached',sealed_at=clock_timestamp(),\
         archive_uri='file:///archived',archive_manifest_sha256=repeat('0',64),\
         archived_at=clock_timestamp(),archive_verified_at=clock_timestamp(),\
         detached_at=clock_timestamp() WHERE partition_name=$1",
    )
    .bind(&partition)
    .execute(&ledger.pool)
    .await?;
    Ok(partition)
}

/// #972: ordinary archiving, on either node, never stops a healthy node from
/// latching. Share-archive detaches one partition at a time, each on its own
/// conditions, which look neither at the conflicts table nor at what the
/// other node keeps. Every restart here must set the latch, record nothing
/// new, and find nothing that differs: a trigger fails the statement that
/// forgets the verification, which a recovery runs the moment it takes
/// anything for a difference.
///
/// First with rows an operator kept in the conflicts table for shares that
/// are alike on both nodes again: one whose partition this node then
/// detaches (the peer still returns its copy, and this database holds
/// nothing to compare it with), and one whose partition the peer then
/// detaches (the share is held here, and the peer's ledger no longer finds
/// it). Then with no own share left in this node's attached partitions,
/// while the peer keeps its copies: below every attached partition, and in a
/// detached range above an attached one; and with one new share above that
/// range, which the peer has yet to read.
#[tokio::test]
async fn archiving_on_either_node_never_keeps_a_healthy_nodes_latch_unset() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    // A restart of A: caught up in one pass, with what the conflicts table
    // holds for A's shares unchanged.
    async fn restart(pair: &Pair, kept: (i64, i64), case: &str) -> Result<()> {
        let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let report = restarted.pass().await;
        let recorded: (i64, i64) = sqlx::query_as(
            "SELECT count(*),COALESCE(sum(seen_count),0)::bigint FROM qbit_prism_peer_sync_conflicts \
             WHERE source_table='qbit_share_ledger' AND origin_node=0",
        )
        .fetch_one(&pair.a.pool)
        .await?;
        ensure!(
            recorded == kept,
            "{case}: the conflicts table holds {recorded:?} (rows, sightings) after {report:?}"
        );
        ensure!(
            report.as_ref().is_ok_and(|report| report.own_log_caught_up),
            "{case}: {report:?}"
        );
        Ok(())
    }
    let never_forget =
        "CREATE FUNCTION never_forget() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         RAISE EXCEPTION 'a start with nothing lost forgot its verification'; END $$; \
         CREATE TRIGGER never_forget BEFORE UPDATE ON qbit_prism_node_lineage FOR EACH ROW \
         WHEN (OLD.verified_at IS NOT NULL AND NEW.verified_at IS NULL) \
         EXECUTE FUNCTION never_forget();";
    // A share of A's in each of the partitions from `lower` on, which B reads.
    async fn share_in(
        pair: &Pair,
        on_b: &mut PeerSync,
        lower: i64,
        id: &str,
    ) -> Result<(i64, String)> {
        sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
            .bind(lower + 10)
            .execute(&pair.a.pool)
            .await?;
        sqlx::raw_sql("SELECT qbit_prism_share_partition_ensure()")
            .execute(&pair.a.pool)
            .await?;
        let held = (append(&pair.a, &[id]).await?[0], share(id).share_id);
        pass_until(on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.contains(&held))
        })
        .await?;
        Ok(held)
    }
    async fn partitions_above(pair: &Pair, share_seq: i64) -> Result<Vec<i64>> {
        Ok(sqlx::query_scalar(
            "SELECT lower_seq FROM qbit_prism_share_partitions WHERE state='attached' AND lower_seq>$1 \
             ORDER BY lower_seq LIMIT 3",
        )
        .bind(share_seq)
        .fetch_all(&pair.a.pool)
        .await?)
    }

    // Rows kept in the conflicts table for shares that are alike again.
    pair(&raw, async |pair| {
        let first = append(&pair.a, &["first"]).await?[0];
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let lowers = partitions_above(pair, first).await?;
        ensure!(lowers.len() == 3, "{lowers:?}");
        let here = share_in(pair, &mut on_b, lowers[0], "archived here").await?;
        let there = share_in(pair, &mut on_b, lowers[1], "archived there").await?;
        share_in(pair, &mut on_b, lowers[2], "newest").await?;
        sqlx::query(
            "INSERT INTO qbit_prism_peer_sync_conflicts(source_table,row_key,origin_node,detail) \
             SELECT 'qbit_share_ledger',id,0,'kept by the operator' FROM unnest($1::text[]) id",
        )
        .bind(vec![here.1.clone(), there.1.clone()])
        .execute(&pair.a.pool)
        .await?;
        sqlx::raw_sql(never_forget).execute(&pair.a.pool).await?;
        restart(pair, (2, 2), "kept rows for shares that are alike").await?;
        // This node archives and detaches the partition of one.
        detach_the_partition_of(&pair.a, here.0).await?;
        ensure!(!shares_of(&pair.a.pool, 0).await?.contains(&here));
        ensure!(shares_of(&pair.b.pool, 0).await?.contains(&here));
        restart(
            pair,
            (2, 2),
            "a kept row for a share this node has archived",
        )
        .await?;
        // And the apply itself leaves such a row out, where a batch holds one
        // beside rows that are missing here.
        let to_b = one_connection(&pair.b_url).await?;
        let batch = peer::shares_with_ids(
            &mut *to_b.acquire().await?,
            NodeIndex::A,
            std::slice::from_ref(&here.1),
        )
        .await?;
        to_b.close().await;
        ensure!(batch.row_count == 1);
        let applied = pair
            .a
            .apply_share_batch(NodeIndex::A, NodeIndex::A, &batch, None, Some(here.0), None)
            .await?;
        ensure!(
            applied.inserted.values().all(|rows| *rows == 0) && applied.total_conflicts() == 0,
            "{applied:?}"
        );
        // The peer archives and detaches the partition of the other.
        detach_the_partition_of(&pair.b, there.0).await?;
        ensure!(shares_of(&pair.a.pool, 0).await?.contains(&there));
        ensure!(!shares_of(&pair.b.pool, 0).await?.contains(&there));
        restart(pair, (2, 2), "a kept row for a share the peer has archived").await?;
        Ok(())
    })
    .await?;

    // No own share left in an attached partition.
    pair(&raw, async |pair| {
        let lowest = append(&pair.a, &["o1", "o2"]).await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 2)
        })
        .await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        sqlx::raw_sql(never_forget).execute(&pair.a.pool).await?;
        // Every partition that held one is detached, from the bottom: B's
        // copies lie below every partition A has attached.
        let lowers = partitions_above(pair, lowest[1]).await?;
        ensure!(lowers.len() == 3, "{lowers:?}");
        detach_the_partition_of(&pair.a, lowest[0]).await?;
        ensure!(shares_of(&pair.a.pool, 0).await?.is_empty());
        ensure!(shares_of(&pair.b.pool, 0).await?.len() == 2);
        restart(
            pair,
            (0, 0),
            "no own share held, the peer's copies below every attached partition",
        )
        .await?;
        // A share above an attached partition, whose partition A detaches
        // while the one below it stays: B's copy lies above A's floor, in a
        // range A no longer keeps.
        let above = share_in(pair, &mut on_b, lowers[1], "above").await?;
        restart(
            pair,
            (0, 0),
            "an own share in a partition above an attached one",
        )
        .await?;
        detach_the_partition_of(&pair.a, above.0).await?;
        ensure!(shares_of(&pair.a.pool, 0).await?.is_empty());
        ensure!(shares_of(&pair.b.pool, 0).await?.contains(&above));
        restart(
            pair,
            (0, 0),
            "no own share held, the peer's copy in a range detached above an attached one",
        )
        .await?;
        // A share B has yet to read. The highest own share B holds at or
        // below it is the one A has archived: the first row a recovery
        // compares.
        sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
            .bind(lowers[2] + 10)
            .execute(&pair.a.pool)
            .await?;
        sqlx::raw_sql("SELECT qbit_prism_share_partition_ensure()")
            .execute(&pair.a.pool)
            .await?;
        let unread = append(&pair.a, &["unread"]).await?[0];
        ensure!(unread > above.0 && unread > share_cursor(&pair.b.pool).await?.0);
        restart(
            pair,
            (0, 0),
            "the highest own share the peer holds lies in a range this node has archived",
        )
        .await?;
        Ok(())
    })
    .await
}

/// What one own-log recovery of a copy of `golden` did, its statements run
/// through `through` with the one at `fails` cut off: the statements seen,
/// how the pass ended, whether the latch is set and whether the rollback
/// gauge reads 1 after it, and how the next pass of the same frontend
/// ended, with nothing failing.
struct Recovered {
    seen: Vec<String>,
    pass: Result<PassReport>,
    latched: bool,
    rollback_gauge_raised: bool,
    next: Result<PassReport>,
}

async fn recover_a_copy(
    raw: &str,
    pair: &Pair,
    golden: &FixtureDatabase,
    through: &Arc<Statements>,
    batch_rows: u32,
    fails: Option<usize>,
) -> Result<Recovered> {
    let copy = golden.copy(raw).await?;
    let result = async {
        let restored = Ledger::connect(
            &relay(&copy.url, through.clone()).await?,
            "node-a".into(),
            8,
            true,
        )
        .await?;
        // The connections a pass takes, open before it starts: a statement a
        // new connection runs as it opens is retried by the pool, where the
        // pass's own are not.
        let mut open = Vec::new();
        for _ in 0..4 {
            open.push(restored.pool.acquire().await?);
        }
        drop(open);
        let (mut frontend, metrics) = sync_in_batches(
            &restored,
            NodeIndex::A,
            &relay(&pair.b_url, through.clone()).await?,
            batch_rows,
        );
        through.start(fails);
        let pass = frontend.pass().await;
        let seen = through.stop();
        let latched = !metrics
            .render()
            .contains("qbit_prism_peer_sync_own_log_caught_up 0");
        let rollback_gauge_raised = metrics
            .render()
            .contains("qbit_prism_peer_sync_rollback_evidence 1");
        let next = frontend.pass().await;
        restored.pool.close().await;
        Ok(Recovered {
            seen,
            pass,
            latched,
            rollback_gauge_raised,
            next,
        })
    }
    .await;
    match result {
        Ok(recovered) => copy.close(Ok(())).await.map(|()| recovered),
        Err(error) => Err(copy.abandon(error).await),
    }
}

/// #972, the rule the latch rests on: from the moment an own-log recovery
/// has seen an own share the peer may lack, or one of the peer's this
/// database lacks, no statement that fails leaves the latch set. The
/// database shows the evidence of its last verification throughout, as a
/// restore that kept the timeline does, so a pass that errs without having
/// noted the difference sets the latch from it.
///
/// Every statement the recovery runs after the one whose answer shows the
/// difference is failed, one at a time, each on a fresh copy of the restored
/// database: the frontend's connections to its own database and to the peer
/// go through a relay that cuts the connection at that statement. The test
/// names none of them, so a statement added to the recovery later is failed
/// too. After each, the latch is unset and the rollback gauge reads 1 (or
/// the pass ended on a conflict it had recorded); and the same frontend's
/// next pass ends as an undisturbed one does, so the failure left nothing
/// behind (an open transaction on the peer connection among other things).
///
/// Twice: a new share at a position the peer has scanned past and holds
/// nothing at, found with the highest own share matching; and lost shares
/// below a new one, found by the comparison of the highest own share.
#[tokio::test]
async fn a_statement_that_fails_after_recovery_saw_a_difference_never_leaves_the_latch_set(
) -> Result<()> {
    use qbit_prism_server::ledger::peer_sync::{HOLDS_SHARES_ALIKE_START, OWN_SHARES_ABSENT};
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let through = Arc::new(Statements::default());
    // Each: which statement's answer shows the difference, and how an
    // undisturbed recovery ends.
    for unread in [true, false] {
        pair(&raw, async |pair| {
            append(&pair.a, &["e1", "e2"]).await?;
            let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
            pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
            let golden = FixtureDatabase::open(&raw, "sync_backup_").await?;
            let result = async {
                pg_copy(&pair.a.pool, &golden).await?;
                let skipped: i64 =
                    sqlx::query_scalar("SELECT nextval('qbit_share_ledger_share_seq_seq')")
                        .fetch_one(&pair.a.pool)
                        .await?;
                let lost = append(&pair.a, &["l1", "l2"]).await?;
                let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
                pass_until(&mut on_b, async |_| {
                    Ok(shares_of(&pair.b.pool, 0).await?.len() == 4)
                })
                .await?;
                let (cursor, _) = share_cursor(&pair.b.pool).await?;
                {
                    let restored = Ledger::connect(&golden.url, "node-a".into(), 8, true).await?;
                    if !unread {
                        // Above the peer's cursor: the peer will read it, and
                        // the lost shares lie below it.
                        sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)")
                            .bind(cursor + cursor % 2 + 10)
                            .execute(&restored.pool)
                            .await?;
                    }
                    let new = append(&restored, &["n1"]).await?[0];
                    ensure!(
                        if unread {
                            new == skipped && new < lost[0]
                        } else {
                            new > cursor
                        },
                        "{new} {skipped} {lost:?} {cursor}"
                    );
                    ensure!(restored
                        .node_lineage()
                        .await?
                        .and_then(|lineage| lineage.verified)
                        .is_some());
                    restored.pool.close().await;
                }
                // Read in batches of three where the new share is found
                // beside the first batch, so that a second batch is read,
                // and with it the peer's partitions, after it is found.
                let batch_rows = if unread { 3 } else { 5000 };
                let whole =
                    recover_a_copy(&raw, pair, &golden, &through, batch_rows, None).await?;
                let position = |start: &str| {
                    whole
                        .seen
                        .iter()
                        .position(|statement| statement.starts_with(start))
                };
                let (shown, last) = if unread {
                    // The read of the own shares the peer's batch lacks finds
                    // the new one; the recovery ends on the conflict.
                    ensure!(
                        whole.pass.as_ref().is_err_and(|error| format!("{error:#}").contains("diverged")),
                        "{:?}",
                        whole.pass
                    );
                    (position(OWN_SHARES_ABSENT), whole.seen.len() - 1)
                } else {
                    // The first comparison, of the highest own share the peer
                    // holds, finds it missing; the recovery ends when it has
                    // recorded the verification.
                    ensure!(
                        whole.pass.as_ref().is_ok_and(|report| report.own_log_caught_up),
                        "{:?}",
                        whole.pass
                    );
                    (
                        position(HOLDS_SHARES_ALIKE_START),
                        position("UPDATE qbit_prism_node_lineage SET verified_system_identifier=$1")
                            .context("the verification is recorded")?,
                    )
                };
                let shown = shown.context("the statement that shows the difference")?;
                ensure!(shown < last, "{shown} {last} {:#?}", whole.seen);
                // The read of the peer's partitions is among the statements
                // that follow, in both.
                ensure!(
                    whole.seen[shown + 1..=last]
                        .iter()
                        .any(|statement| statement == peer::ATTACHED_SHARE_RANGES),
                    "{:#?}",
                    whole.seen
                );
                for fails in shown + 1..=last {
                    let failed =
                        recover_a_copy(&raw, pair, &golden, &through, batch_rows, Some(fails))
                            .await?;
                    let statement = &whole.seen[fails];
                    ensure!(
                        failed.seen.len() == fails + 1 && failed.seen[..=shown] == whole.seen[..=shown],
                        "statement {fails} ({statement}) of {last}: the recovery ran {:#?}, not {:#?}",
                        failed.seen,
                        whole.seen
                    );
                    ensure!(
                        failed.pass.is_err(),
                        "statement {fails} ({statement}) was cut off and the pass ended {:?}",
                        failed.pass
                    );
                    ensure!(
                        !failed.latched,
                        "statement {fails} of {last} ({statement}) failed after the recovery saw a \
                         difference at statement {shown}, and the latch is set: {:?}",
                        failed.pass
                    );
                    // The node waits for the peer from here, and its rollback
                    // gauge says so, unless the pass ended on a conflict it
                    // had recorded: that wait is for an operator.
                    ensure!(
                        failed.rollback_gauge_raised
                            || failed
                                .pass
                                .as_ref()
                                .is_err_and(|error| format!("{error:#}").contains("diverged")),
                        "statement {fails} of {last} ({statement}) failed after the recovery saw a \
                         difference at statement {shown}, and the rollback gauge reads 0: {:?}",
                        failed.pass
                    );
                    ensure!(
                        match (&whole.pass, &failed.next) {
                            (Ok(_), Ok(next)) => next.own_log_caught_up,
                            (Err(_), Err(next)) => format!("{next:#}").contains("diverged"),
                            _ => false,
                        },
                        "after statement {fails} ({statement}) failed, the next pass ended {:?}",
                        failed.next
                    );
                }
                Ok(())
            }
            .await;
            golden.close(result).await
        })
        .await?;
    }
    Ok(())
}

/// The statements run through a [`relay`], in the order their clients sent
/// them, and the one of them that is to fail.
#[derive(Default)]
struct Statements(std::sync::Mutex<Counted>);

#[derive(Default)]
struct Counted {
    counting: bool,
    seen: Vec<String>,
    /// The position, among those seen, of the statement that never reaches
    /// the server: its connection is cut instead.
    fails: Option<usize>,
}

impl Statements {
    /// Count from here, failing the statement at `fails` if one is given.
    fn start(&self, fails: Option<usize>) {
        *self.0.lock().unwrap() = Counted {
            counting: true,
            seen: Vec::new(),
            fails,
        };
    }

    /// Stop counting, and what was seen.
    fn stop(&self) -> Vec<String> {
        let mut counted = self.0.lock().unwrap();
        counted.counting = false;
        std::mem::take(&mut counted.seen)
    }

    /// Note `sql`, about to be sent. Whether it is the one to fail: counting
    /// stops with it, so what its client runs after the failure passes.
    fn fails_at(&self, sql: String) -> bool {
        let mut counted = self.0.lock().unwrap();
        if !counted.counting {
            return false;
        }
        counted.seen.push(sql);
        if Some(counted.seen.len() - 1) == counted.fails {
            counted.counting = false;
            return true;
        }
        false
    }
}

/// A TCP relay in front of the PostgreSQL server of `url`: the same URL
/// through it. It reads the frontend's messages one by one and tells
/// `statements` of each statement executed (a simple query, or the Execute
/// of a prepared one, under its SQL text) before it sends it on. The one
/// that is to fail it does not send: it closes both sockets, which the
/// client sees as its connection lost in that statement. Whatever fallible
/// statement a client runs, now or once more are added, is one of them.
async fn relay(url: &str, statements: Arc<Statements>) -> Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut url = url::Url::parse(url)?;
    let upstream = (
        url.host_str().context("the URL's host")?.to_owned(),
        url.port().unwrap_or(5432),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    fn text(bytes: &[u8]) -> (String, &[u8]) {
        let end = bytes
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(bytes.len());
        (
            String::from_utf8_lossy(&bytes[..end]).into_owned(),
            bytes.get(end + 1..).unwrap_or_default(),
        )
    }
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (upstream, statements) = (upstream.clone(), statements.clone());
            tokio::spawn(async move {
                let Ok(server) = tokio::net::TcpStream::connect(upstream).await else {
                    return;
                };
                // Each message goes on at once, as it would without a relay.
                if client.set_nodelay(true).is_err() || server.set_nodelay(true).is_err() {
                    return;
                }
                let (mut from_client, mut to_client) = client.into_split();
                let (mut from_server, mut to_server) = server.into_split();
                let answers = tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
                });
                let sent = async {
                    // The startup packet has no type byte. The URL asks for
                    // no TLS, so nothing precedes it.
                    let mut length = [0u8; 4];
                    from_client.read_exact(&mut length).await?;
                    let mut startup = vec![0u8; u32::from_be_bytes(length) as usize - 4];
                    from_client.read_exact(&mut startup).await?;
                    to_server
                        .write_all(&[&length[..], &startup].concat())
                        .await?;
                    let mut prepared = BTreeMap::new();
                    let mut bound = BTreeMap::new();
                    loop {
                        let mut head = [0u8; 5];
                        from_client.read_exact(&mut head).await?;
                        let length = u32::from_be_bytes([head[1], head[2], head[3], head[4]]);
                        let mut body = vec![0u8; length as usize - 4];
                        from_client.read_exact(&mut body).await?;
                        let executed = match head[0] {
                            b'Q' => Some(text(&body).0),
                            b'P' => {
                                let (name, rest) = text(&body);
                                prepared.insert(name, text(rest).0);
                                None
                            }
                            b'B' => {
                                let (portal, rest) = text(&body);
                                let sql = prepared.get(&text(rest).0).cloned();
                                bound.insert(portal, sql.unwrap_or_default());
                                None
                            }
                            b'E' => Some(bound.get(&text(&body).0).cloned().unwrap_or_default()),
                            _ => None,
                        };
                        if executed.is_some_and(|sql| statements.fails_at(sql)) {
                            return Ok(());
                        }
                        to_server.write_all(&[&head[..], &body].concat()).await?;
                    }
                };
                let _: std::io::Result<()> = sent.await;
                answers.abort();
            });
        }
    });
    url.set_host(Some("127.0.0.1"))?;
    url.set_port(Some(port)).ok().context("the relay's port")?;
    url.query_pairs_mut().append_pair("sslmode", "disable");
    Ok(url.to_string())
}

/// Copy `source`'s database into the empty fixture `target` through
/// pg_dump and pg_restore, the way a backup is restored.
async fn pg_copy(source: &PgPool, target: &FixtureDatabase) -> Result<()> {
    let bin = gate::pg_bin_dir(gate::site!())?.context("PRISM_TEST_PG_BIN_DIR is required")?;
    let (database, schema): (String, String) =
        sqlx::query_as("SELECT current_database()::text,current_schema()::text")
            .fetch_one(source)
            .await?;
    let source_url = {
        let mut url = url::Url::parse(&target.url)?;
        url.set_path(&format!("/{database}"));
        url.set_query(None);
        url.to_string()
    };
    let target_url = {
        let mut url = url::Url::parse(&target.url)?;
        url.set_query(None);
        url.to_string()
    };
    let dump = tempfile::NamedTempFile::new()?;
    let status = std::process::Command::new(std::path::Path::new(&bin).join("pg_dump"))
        .args(["--format=custom", "--schema", &schema, "--file"])
        .arg(dump.path())
        .arg(&source_url)
        .status()?;
    ensure!(status.success(), "pg_dump failed");
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {} CASCADE", target.schema))
        .execute(&PgPool::connect(&target_url).await?)
        .await?;
    let status = std::process::Command::new(std::path::Path::new(&bin).join("pg_restore"))
        .args(["--no-owner", "--dbname", &target_url])
        .arg(dump.path())
        .status()?;
    ensure!(status.success(), "pg_restore failed");
    if schema != target.schema {
        sqlx::query(&format!(
            "ALTER SCHEMA {schema} RENAME TO {}",
            target.schema
        ))
        .execute(&PgPool::connect(&target_url).await?)
        .await?;
    }
    Ok(())
}

/// CONTRACT D-8 and D-17: the own-log latch. With the peer reachable it is
/// set once the own log is verified. Starting without the peer it is set
/// when the database is on the server its own log was last verified on, and
/// stays unset, with the rollback gauge raised, when the verification is
/// missing or names another timeline; the peer coming back sets it. Losing
/// the peer later never clears it.
#[tokio::test]
async fn the_own_log_latch_without_and_with_the_peer() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let dead = dead_url(&pair.b_url)?;
        // 1. No verification recorded, the peer unreachable: not caught up.
        let (mut cut_off, metrics) = sync(&pair.a, NodeIndex::A, &dead);
        let report = cut_off.pass().await?;
        ensure!(!report.reached_peer && !report.own_log_caught_up, "{report:?}");
        ensure!(metrics.render().contains("qbit_prism_peer_sync_rollback_evidence 1"));
        // 2. With the peer: verified, caught up, evidence recorded.
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let report = on_a.pass().await?;
        ensure!(report.reached_peer && report.own_log_caught_up, "{report:?}");
        let lineage = pair.a.node_lineage().await?.context("lineage")?;
        let (evidence, _) = lineage.verified.context("the verification was not recorded")?;
        ensure!(evidence == pair.a.lineage_evidence().await?);
        // A verification is recorded only while the server still shows the
        // evidence recovery began on: after a failover partway, it is not.
        let moved = qbit_prism_server::ledger::LineageEvidence {
            timeline: evidence.timeline + 1,
            ..evidence
        };
        let refused = pair.a.record_own_log_verified(moved).await;
        ensure!(
            refused.as_ref().is_err_and(|error| error.to_string().contains("changed during own-log recovery")),
            "{refused:?}"
        );
        ensure!(pair.a.node_lineage().await?.and_then(|lineage| lineage.verified).map(|(e, _)| e) == Some(evidence));
        // 3. A restart without the peer, on the same server: caught up at once.
        let (mut restarted, metrics) = sync(&pair.a, NodeIndex::A, &dead);
        let report = restarted.pass().await?;
        ensure!(!report.reached_peer && report.own_log_caught_up, "{report:?}");
        ensure!(metrics.render().contains("qbit_prism_peer_sync_rollback_evidence 0"));
        // 4. Another timeline recorded (a restore or promotion): not caught up
        //    without the peer, caught up once the peer confirms the own log.
        sqlx::query("UPDATE qbit_prism_node_lineage SET verified_timeline=verified_timeline+1")
            .execute(&pair.a.pool)
            .await?;
        let (mut rolled_back, _) = sync(&pair.a, NodeIndex::A, &dead);
        ensure!(!rolled_back.pass().await?.own_log_caught_up);
        // While a frontend whose database was restored under it stops (the
        // engine sets this when the evidence changes as it runs), no share is
        // appended.
        pair.a.set_own_log_lost(true);
        let refused = append(&pair.a, &["while-lost"]).await;
        ensure!(
            refused.as_ref().is_err_and(|error| error
                .downcast_ref::<qbit_prism_server::ledger::OwnLogLost>()
                .is_some()),
            "{refused:?}"
        );
        // The frontend stops with the flag set; its restart has a fresh one.
        pair.a.set_own_log_lost(false);
        append(&pair.a, &["after-restart"]).await?;
        let (mut recovering, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        ensure!(recovering.pass().await?.own_log_caught_up);
        // 5. The peer lost later never clears the latch.
        sqlx::query(&format!(
            "ALTER DATABASE {} ALLOW_CONNECTIONS false",
            database_of(&pair.b_url)?
        ))
        .execute(&pair.a.pool)
        .await?;
        sqlx::query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1 AND pid<>pg_backend_pid()")
            .bind(database_of(&pair.b_url)?)
            .execute(&pair.a.pool)
            .await?;
        // A pooled connection the peer dropped fails one pass; the next finds
        // the peer unreachable. Neither clears the latch.
        let status = recovering.subscribe();
        let mut unreachable = false;
        for _ in 0..3 {
            if let Ok(report) = recovering.pass().await {
                ensure!(report.own_log_caught_up, "{report:?}");
                if !report.reached_peer {
                    unreachable = true;
                    break;
                }
            }
            ensure!(status.borrow().own_log_caught_up);
        }
        sqlx::query(&format!(
            "ALTER DATABASE {} ALLOW_CONNECTIONS true",
            database_of(&pair.b_url)?
        ))
        .execute(&pair.a.pool)
        .await?;
        ensure!(unreachable, "the peer never became unreachable");
        ensure!(status.borrow().own_log_caught_up && !status.borrow().peer_reachable);
        Ok(())
    })
    .await
}

fn database_of(url: &str) -> Result<String> {
    Ok(url::Url::parse(url)?
        .path()
        .trim_start_matches('/')
        .to_owned())
}

/// A URL on the same server whose database does not exist.
fn dead_url(url: &str) -> Result<String> {
    let mut url = url::Url::parse(url)?;
    url.set_path("/prism_no_such_database");
    Ok(url.to_string())
}

/// Rows held under an identity with other content are recorded as
/// conflicts and kept out, and the stream moves past them: a share whose
/// header this node credits to another share, a block held with other
/// landing facts. A share that breaks two rules is one conflict. A block
/// held with the same facts (an adoption, S8) is skipped whole, its
/// children never added twice (D-10).
#[tokio::test]
async fn conflicts_are_recorded_and_never_written_over() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        // B already credits A's next share's header to another share id, and
        // the share after it, under its own share_seq, to another header.
        let header = hex("contested");
        let doubled = share("doubled").share_id;
        let theirs = append(&pair.a, &["contested", "after", "doubled"]).await?;
        // And one share both nodes rejected, each at its own share_seq.
        let rejected_twice = format!("worker:{}", hex("rejected twice"));
        for pool in [&pair.a.pool, &pair.b.pool] {
            sqlx::query("INSERT INTO qbit_share_ledger(share_id,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,accepted,reject_reason,writer_id,writer_epoch) VALUES($1,'miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',to_timestamp(0.001),1,clock_timestamp(),false,'stale-job','writer',0)")
                .bind(&rejected_twice).execute(pool).await?;
        }
        let mut tx = pair.b.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(ORDER_LOCK).execute(&mut *tx).await?;
        for (share_id, header) in [(format!("other:{header}"), header.clone()), (doubled.clone(), hex("other doubled header"))] {
            sqlx::query("INSERT INTO qbit_share_ledger(share_id,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,writer_id,writer_epoch) VALUES($1,'miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',to_timestamp(0.001),1,clock_timestamp(),'node-b',0)")
                .bind(&share_id).execute(&mut *tx).await?;
            sqlx::query("INSERT INTO qbit_prism_share_hashes(header_hash,share_id) VALUES($1,$2)")
                .bind(&header).bind(&share_id).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        // B holds one of A's blocks with other facts, and another adopted with the same.
        let conflicting = land(&pair.a, "conflicting", 300).await?;
        let adopted = land(&pair.a, "adopted", 301).await?;
        let later = land(&pair.a, "later", 302).await?;
        let mut tx = pair.b.pool.begin().await?;
        land_in(&mut tx, "conflicting", 300, &conflicting, &hex("snapshot conflicting"), &hex("another coinbase")).await?;
        land_in(&mut tx, "adopted", 301, &adopted, &hex("snapshot adopted"), &hex("coinbase adopted")).await?;
        // And one of A's prepared jobs, under its id, built on another parent.
        let contested_job = prepare(&pair.a, "contested-job").await?;
        sqlx::query("INSERT INTO qbit_prism_templates(template_sha256,template_bytes) VALUES($1,$2)")
            .bind(hex("template contested-job")).bind("contested-job".as_bytes()).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO qbit_prism_balance_snapshots(prior_balances_digest,balances) VALUES($1,$2)")
            .bind(hex("balances contested-job")).bind("[contested-job]".as_bytes()).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO qbit_prism_jobs(job_id,instance_id,parent_hash,payout_revision,payload,expires_at,window_anchor_ms,window_prior_balances_sha256,template_sha256) VALUES($1,'node-a',$2,0,'{\"compact\":true}'::jsonb,clock_timestamp()+interval '1 hour',1000,$3,$4)")
            .bind(&contested_job).bind(hex("another parent")).bind(hex("balances contested-job")).bind(hex("template contested-job"))
            .execute(&mut *tx).await?;
        tx.commit().await?;
        let carries_before = count(&pair.b.pool, "SELECT count(*) FROM qbit_payout_carry_forward").await?;
        let (mut on_b, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_pool_blocks WHERE block_hash='{later}'")).await? == 1
                && count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_prism_jobs'").await? == 1)
        })
        .await?;
        // The contested share is refused whole; the one after it arrives.
        let held = shares_of(&pair.b.pool, 0).await?;
        ensure!(held == [(theirs[1], share("after").share_id)], "{held:?}");
        ensure!(
            count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_prism_share_hashes WHERE header_hash='{header}' AND share_id='other:{header}'")).await? == 1
        );
        // The conflicting block is B's own still, the adopted one was skipped
        // whole, the later one applied.
        let coinbase: String = sqlx::query_scalar("SELECT coinbase_txid FROM qbit_pool_blocks WHERE block_hash=$1")
            .bind(&conflicting).fetch_one(&pair.b.pool).await?;
        ensure!(coinbase == hex("another coinbase"));
        ensure!(
            count(&pair.b.pool, "SELECT count(*) FROM qbit_payout_carry_forward").await? == carries_before + 1,
            "only the later block's carry row may be added"
        );
        let conflicts: Vec<(String, String)> = sqlx::query_as(
            "SELECT source_table,row_key FROM qbit_prism_peer_sync_conflicts ORDER BY source_table,row_key",
        )
        .fetch_all(&pair.b.pool)
        .await?;
        let mut expected = vec![
            ("qbit_pool_blocks".to_owned(), conflicting.clone()),
            ("qbit_prism_jobs".to_owned(), contested_job.clone()),
            ("qbit_share_ledger".to_owned(), share("contested").share_id),
            ("qbit_share_ledger".to_owned(), doubled.clone()),
            ("qbit_share_ledger".to_owned(), rejected_twice.clone()),
        ];
        expected.sort();
        ensure!(conflicts == expected, "{conflicts:?}");
        let scrape = metrics.render();
        ensure!(scrape.contains("qbit_prism_peer_sync_conflicts_total{table=\"qbit_pool_blocks\"} 1"), "{scrape}");
        ensure!(scrape.contains("qbit_prism_peer_sync_conflicts_total{table=\"qbit_share_ledger\"} 3"), "{scrape}");
        // The doubled share broke two rules: one sighting, both reasons.
        let (seen, detail): (i64, String) = sqlx::query_as(
            "SELECT seen_count,detail FROM qbit_prism_peer_sync_conflicts WHERE row_key=$1",
        )
        .bind(&doubled)
        .fetch_one(&pair.b.pool)
        .await?;
        ensure!(seen == 1 && detail.contains("maps header") && detail.contains("another share_seq"), "{seen} {detail}");
        // The refused rows are quarantined for good. Each stream keeps its
        // highest refused key, and later clean pulls keep it. The safe peer
        // mark only rises, and no peer share is ever inserted at or below a
        // mark already passed: a window cut there stays whole.
        let mark = async || -> Result<i64> {
            let mark: Option<i64> = sqlx::query_scalar("SELECT qbit_prism_peer_share_mark()")
                .fetch_one(&pair.b.pool)
                .await?;
            mark.context("no safe peer mark")
        };
        let first_mark = mark().await?;
        let held_below = async || -> Result<Vec<String>> {
            Ok(sqlx::query_scalar(
                "SELECT share_id FROM qbit_share_ledger WHERE origin_node=0 AND share_seq<=$1 ORDER BY share_seq",
            )
            .bind(first_mark)
            .fetch_all(&pair.b.pool)
            .await?)
        };
        let below_first_mark = held_below().await?;
        let job_seq = count(&pair.a.pool, &format!("SELECT sync_seq FROM qbit_prism_jobs WHERE job_id='{contested_job}'")).await?;
        let later_job = prepare(&pair.a, "later-job").await?;
        let fresh = append(&pair.a, &["fresh"]).await?[0];
        let mut marks = vec![first_mark];
        pass_until(&mut on_b, async |_| {
            marks.push(mark().await?);
            Ok(count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{later_job}'")).await? == 1
                && shares_of(&pair.b.pool, 0).await?.iter().any(|(seq, _)| *seq == fresh))
        })
        .await?;
        for _ in 0..3 {
            on_b.pass().await?;
            marks.push(mark().await?);
        }
        ensure!(marks.windows(2).all(|pair| pair[0] <= pair[1]), "the safe peer mark stepped back: {marks:?}");
        let below_after = held_below().await?;
        ensure!(below_after == below_first_mark, "a peer share was inserted below a passed mark: {below_after:?}");
        let held = shares_of(&pair.b.pool, 0).await?;
        ensure!(held == [(theirs[1], share("after").share_id), (fresh, share("fresh").share_id)], "{held:?}");
        let later_seq = count(&pair.a.pool, &format!("SELECT sync_seq FROM qbit_prism_jobs WHERE job_id='{later_job}'")).await?;
        let refused: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT stream,ingested_through FROM qbit_prism_peer_sync_cursors ORDER BY stream",
        )
        .fetch_all(&pair.b.pool)
        .await?;
        ensure!(
            refused
                == [
                    ("blocks".to_owned(), None),
                    ("prepared".to_owned(), Some(job_seq)),
                    ("shares".to_owned(), Some(theirs[2])),
                ],
            "{refused:?}"
        );
        // A's found-block wait confirms only a window that starts above the
        // highest quarantined share, and a prepared record above the
        // quarantined one.
        {
            use qbit_prism_server::peer_sync::{AdoptionNeeds, PeerIngest, PeerIngestWait};
            let wait = PeerIngestWait::new(&config(NodeIndex::A, &pair.b_url, None))?
                .context("the wait is on by default")?;
            let needs = |first: Option<i64>, last: Option<i64>, prepared: Option<i64>| AdoptionNeeds {
                share_seq: last,
                first_share_seq: first,
                prepared_sync_seq: prepared,
            };
            for (case, confirmed) in [
                (needs(Some(fresh), Some(fresh), Some(later_seq)), true),
                (needs(Some(theirs[1]), Some(fresh), None), false),
                (needs(None, None, Some(job_seq)), false),
            ] {
                let (_, outcome, _) = wait.wait(std::future::ready(Ok(case))).await;
                ensure!(
                    (outcome == PeerIngest::Confirmed) == confirmed && (confirmed || outcome == PeerIngest::TimedOut),
                    "{case:?}: {outcome:?}"
                );
            }
        }
        // Seen again, each conflict is counted, not duplicated.
        on_b.pass().await?;
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_peer_sync_conflicts").await? == 5);
        Ok(())
    })
    .await
}

/// A peer row far above this node's attached partitions is inserted after
/// the sync raises this node's sequence above it and attaches the lead it
/// needs.
#[tokio::test]
async fn peer_rows_beyond_the_attached_partitions_get_partitions() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let (rows, covered): (i64, i64) = sqlx::query_as(
            "SELECT partition_rows,(SELECT max(upper_seq) FROM qbit_prism_share_partitions WHERE state='attached') FROM qbit_prism_share_partitioning",
        )
        .fetch_one(&pair.b.pool)
        .await?;
        // A's sequence jumps past B's coverage, keeping A's parity.
        let far = covered + 3 * rows;
        let far = far + far % 2;
        sqlx::query("SELECT setval('qbit_share_ledger_share_seq_seq',$1,true)").bind(far).execute(&pair.a.pool).await?;
        sqlx::query("SELECT qbit_prism_share_partition_ensure()").execute(&pair.a.pool).await?;
        let seqs = append(&pair.a, &["far"]).await?;
        ensure!(seqs[0] > covered + 2 * rows);
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| Ok(shares_of(&pair.b.pool, 0).await?.len() == 1)).await?;
        let holding: String = sqlx::query_scalar("SELECT tableoid::regclass::text FROM qbit_share_ledger WHERE share_seq=$1")
            .bind(seqs[0]).fetch_one(&pair.b.pool).await?;
        ensure!(holding.starts_with("qbit_share_ledger_p"), "{holding}");
        let b_last = last_share_seq(&pair.b.pool).await?;
        ensure!(b_last > seqs[0] && b_last % 2 == 1);
        let next = append(&pair.b, &["b-after-far"]).await?;
        ensure!(next[0] > seqs[0]);
        Ok(())
    })
    .await
}

/// A dead first path fails over to PRISM_PEER_DATABASE_URL_FALLBACK, which
/// then carries the pulls.
#[tokio::test]
async fn a_dead_first_path_falls_back() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["via-fallback"]).await?;
        let metrics = Arc::new(Metrics::default());
        let (mut on_b, _) = PeerSync::new(
            pair.b.clone(),
            &config(NodeIndex::B, &dead_url(&pair.a_url)?, Some(&pair.a_url)),
            Some(metrics.clone()),
        );
        let first = on_b.pass().await?;
        ensure!(!first.reached_peer, "{first:?}");
        let report = pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 1)
        })
        .await?;
        ensure!(report.path == Some(1), "{report:?}");
        let scrape = metrics.render();
        ensure!(
            scrape.contains("qbit_prism_peer_sync_path{path=\"fallback\"} 1"),
            "{scrape}"
        );
        ensure!(
            scrape.contains("qbit_prism_peer_sync_failures_total{path=\"primary\"} 1"),
            "{scrape}"
        );
        Ok(())
    })
    .await
}

/// The sync refuses to run on a database that is not this node's (D-9), and
/// refuses a peer that is not the other node or runs another cluster
/// fingerprint (D-6), and either database without a valid 031 index (D-14);
/// nothing is pulled.
#[tokio::test]
async fn the_sync_refuses_wrong_identities_and_fingerprints() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["refused"]).await?;
        // This frontend configured as A on B's database.
        let (mut wrong_local, _) = sync(&pair.b, NodeIndex::A, &pair.a_url);
        let report = wrong_local.pass().await?;
        ensure!(
            matches!(report.refused, Some(Refusal::LocalIdentity(_))),
            "{report:?}"
        );
        // B pointed at its own database as the peer.
        let (mut wrong_peer, _) = sync(&pair.b, NodeIndex::B, &pair.b_url);
        let report = wrong_peer.pass().await?;
        ensure!(
            matches!(report.refused, Some(Refusal::PeerIdentity(_))),
            "{report:?}"
        );
        // A peer on another cluster fingerprint.
        sqlx::query("UPDATE qbit_prism_cluster SET config_fingerprint='other' WHERE singleton")
            .execute(&pair.a.pool)
            .await?;
        let (mut other_cluster, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let report = other_cluster.pass().await?;
        ensure!(report.refused == Some(Refusal::Fingerprint), "{report:?}");
        ensure!(metrics
            .render()
            .contains("qbit_prism_peer_sync_refused{reason=\"fingerprint\"} 1"));
        ensure!(shares_of(&pair.b.pool, 0).await?.is_empty());
        // Without a valid 031 index, on the peer and then here (D-14).
        sqlx::query("UPDATE qbit_prism_cluster SET config_fingerprint=$1 WHERE singleton")
            .bind(
                sqlx::query_scalar::<_, Option<String>>(
                    "SELECT config_fingerprint FROM qbit_prism_cluster WHERE singleton",
                )
                .fetch_one(&pair.b.pool)
                .await?,
            )
            .execute(&pair.a.pool)
            .await?;
        sqlx::raw_sql("DROP INDEX qbit_share_ledger_origin_seq_idx")
            .execute(&pair.a.pool)
            .await?;
        let (mut no_peer_index, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let report = no_peer_index.pass().await?;
        ensure!(
            report.refused == Some(Refusal::OriginIndex { local: false }),
            "{report:?}"
        );
        ensure!(metrics
            .render()
            .contains("qbit_prism_peer_sync_refused{reason=\"schema\"} 1"));
        // An index of that name on other columns is not the origin index.
        sqlx::raw_sql(
            "DROP INDEX qbit_share_ledger_origin_seq_idx; \
             CREATE INDEX qbit_share_ledger_origin_seq_idx ON qbit_share_ledger (share_seq)",
        )
        .execute(&pair.b.pool)
        .await?;
        let (mut no_index, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let report = no_index.pass().await?;
        ensure!(
            report.refused == Some(Refusal::OriginIndex { local: true }),
            "{report:?}"
        );
        ensure!(shares_of(&pair.b.pool, 0).await?.is_empty());
        Ok(())
    })
    .await
}

/// CONTRACT D-19: the wait before a found block's offer confirms once the
/// peer's cursors cover this node's shares through the window and the
/// prepared record the block was built on, times out within its bound when
/// they do not, and reports an unreachable peer; it never holds the block.
/// The record is the one the block's issued job names, even when a newer one
/// was prepared over the same window.
#[tokio::test]
async fn the_offer_wait_reads_the_peers_cursors() -> Result<()> {
    use qbit_prism_server::peer_sync::{AdoptionNeeds, PeerIngest, PeerIngestWait};
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let seqs = append(&pair.a, &["w1", "w2"]).await?;
        let record = prepare(&pair.a, "w").await?;
        let issued = format!("{}-{}", pair.a.instance_id, hex("issued w"));
        sqlx::query("INSERT INTO qbit_prism_jobs(job_id,instance_id,parent_hash,payout_revision,payload,expires_at) VALUES($1,$2,$3,0,$4,clock_timestamp()+interval '1 hour')")
            .bind(&issued).bind(&pair.a.instance_id).bind(hex("parent w"))
            .bind(serde_json::json!({"compact": true, "prepared_key": record, "expires_at_ms": 0}))
            .execute(&pair.a.pool).await?;
        // A newer record over the same window: another template, the same
        // anchor and balances.
        let newer = format!("prepared:{}:{}", pair.a.instance_id, hex("w again"));
        sqlx::query("INSERT INTO qbit_prism_templates(template_sha256,template_bytes) VALUES($1,$2)")
            .bind(hex("template w again")).bind("w again".as_bytes()).execute(&pair.a.pool).await?;
        sqlx::query("INSERT INTO qbit_prism_jobs(job_id,instance_id,parent_hash,payout_revision,payload,expires_at,window_anchor_ms,window_prior_balances_sha256,template_sha256) VALUES($1,$2,$3,0,'{\"compact\":true}'::jsonb,clock_timestamp()+interval '1 hour',1000,$4,$5)")
            .bind(&newer).bind(&pair.a.instance_id).bind(hex("parent w"))
            .bind(hex("balances w")).bind(hex("template w again")).execute(&pair.a.pool).await?;
        let sync_seq_of = async |job: &str| -> Result<i64> {
            count(&pair.a.pool, &format!("SELECT sync_seq FROM qbit_prism_jobs WHERE job_id='{job}'")).await
        };
        ensure!(sync_seq_of(&newer).await? > sync_seq_of(&record).await?);
        let prepared = pair.a.own_prepared_sync_seq(NodeIndex::A, &issued).await?;
        ensure!(
            prepared == Some(sync_seq_of(&record).await?),
            "the block's record is the one its job names, not the newest over its window: {prepared:?}"
        );
        let gone = pair.a.own_prepared_sync_seq(NodeIndex::A, "no-such-job").await;
        ensure!(gone.is_err(), "{gone:?}");
        // A record the peer holds anyway is no need: the peer's own, or one
        // from before 027, which both nodes started from.
        let record_seq = sync_seq_of(&record).await?;
        for (change, undo) in [
            ("origin_node=1", "origin_node=0".to_owned()),
            ("sync_seq=NULL", format!("sync_seq={record_seq}")),
        ] {
            sqlx::query(&format!("UPDATE qbit_prism_jobs SET {change} WHERE job_id=$1"))
                .bind(&record).execute(&pair.a.pool).await?;
            let held = pair.a.own_prepared_sync_seq(NodeIndex::A, &issued).await?;
            ensure!(held.is_none(), "{change}: {held:?}");
            sqlx::query(&format!("UPDATE qbit_prism_jobs SET {undo} WHERE job_id=$1"))
                .bind(&record).execute(&pair.a.pool).await?;
        }
        ensure!(pair.a.own_prepared_sync_seq(NodeIndex::A, &issued).await? == Some(record_seq));
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 2
                && count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_jobs").await? == 2)
        })
        .await?;
        let on_a = config(NodeIndex::A, &pair.b_url, None);
        let wait = PeerIngestWait::new(&on_a)?.context("the wait is on by default")?;
        let bound = wait.bound();
        let held = AdoptionNeeds {
            share_seq: Some(seqs[1]),
            first_share_seq: Some(seqs[0]),
            prepared_sync_seq: prepared,
        };
        let (waited, outcome, _) = wait.wait(std::future::ready(Ok(held))).await;
        ensure!(
            outcome == PeerIngest::Confirmed && waited < bound,
            "{outcome:?} after {waited:?}"
        );
        let beyond = AdoptionNeeds {
            share_seq: Some(seqs[1] + 1000),
            first_share_seq: Some(seqs[0]),
            prepared_sync_seq: prepared,
        };
        let (waited, outcome, _) = wait.wait(std::future::ready(Ok(beyond))).await;
        ensure!(
            outcome == PeerIngest::TimedOut && waited >= bound.mul_f32(0.9),
            "{outcome:?} after {waited:?}"
        );
        ensure!(waited < bound * 4, "the wait overran its bound: {waited:?}");
        let dead = PeerIngestWait::new(&config(NodeIndex::A, &dead_url(&pair.b_url)?, None))?
            .context("the wait is on by default")?;
        let (_, outcome, _) = dead.wait(std::future::ready(Ok(held))).await;
        ensure!(matches!(outcome, PeerIngest::Unreachable(_)), "{outcome:?}");
        // A local read that fails leaves the offer unconfirmed at once.
        let started = std::time::Instant::now();
        let (_, outcome, needs) = wait
            .wait(std::future::ready(Err(anyhow::anyhow!(
                "the local read failed"
            ))))
            .await;
        ensure!(
            matches!(outcome, PeerIngest::Unreachable(_)) && needs.is_none(),
            "{outcome:?}"
        );
        ensure!(started.elapsed() < bound / 2, "it waited for nothing");
        // This node's own read of the needs is inside the bound too.
        let (waited, outcome, needs) = wait
            .wait(async {
                tokio::time::sleep(bound * 2).await;
                Ok(held)
            })
            .await;
        ensure!(
            outcome == PeerIngest::TimedOut && needs.is_none() && waited < bound * 2,
            "{outcome:?} after {waited:?}"
        );
        // A first path that accepts connections and never answers does not
        // use up the fallback's time.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let mut hung = url::Url::parse(&pair.b_url)?;
        hung.set_ip_host("127.0.0.1".parse()?)
            .ok()
            .context("the silent path's host")?;
        hung.set_port(Some(silent.local_addr()?.port()))
            .ok()
            .context("the silent path's port")?;
        let held_sockets = tokio::spawn(async move {
            let mut sockets = Vec::new();
            while let Ok((socket, _)) = silent.accept().await {
                sockets.push(socket);
            }
        });
        let fallback =
            PeerIngestWait::new(&config(NodeIndex::A, hung.as_str(), Some(&pair.b_url)))?
                .context("the wait is on by default")?;
        let (waited, outcome, _) = fallback.wait(std::future::ready(Ok(held))).await;
        held_sockets.abort();
        ensure!(
            outcome == PeerIngest::Confirmed && waited < bound,
            "{outcome:?} after {waited:?} with a silent first path"
        );
        let mut off = on_a.clone();
        off.peer_ingest_wait = Duration::ZERO;
        ensure!(PeerIngestWait::new(&off)?.is_none(), "0 turns the wait off");
        Ok(())
    })
    .await
}

/// Every column of each copied table, sorted, as this release's migrations
/// leave them (CONTRACT D-2's list). A new column on a copied table fails
/// here until someone decides what the sync does with it: carry it, or keep
/// it local (ledger/table_inventory.rs, and `carried()` in
/// ledger/peer_sync.rs), and then pins it here.
const COPIED_COLUMNS: [(&str, &str); 13] = [
    (
        "qbit_share_ledger",
        "accepted,accepted_at,credit_policy,job_id,job_issued_at,miner_id,\
         network_difficulty,ntime,origin_node,p2mr_program,payout_order_key,\
         reject_reason,share_difficulty,share_id,share_seq,template_height,\
         writer_epoch,writer_id",
    ),
    (
        "qbit_prism_share_hashes",
        "header_hash,origin_node,share_id",
    ),
    (
        "qbit_pool_blocks",
        "as_issued_audit_sha256,audit_publication_sequence,block_hash,\
         block_height,chain_state,coinbase_txid,disconnected_at,found_at,\
         inactive_since,matured_at,maturity_state,origin_node,parent_hash,\
         payout_manifest_sha256,solver_miner_id,solver_network_difficulty,\
         solver_share_difficulty,solver_share_id,sync_seq",
    ),
    (
        "qbit_prism_audit_snapshots",
        "anchor_ms,created_at,cut_seq_0,cut_seq_1,first_share_seq,inline_shares,\
         last_share_seq,origin_node,share_count,snapshot_sha256",
    ),
    (
        "qbit_pool_audit_bundles",
        "audit_body_byte_len,audit_bundle,audit_bundle_sha256,\
         audit_commitment_leaves_hex,block_hash,body_uri,canonical_audit_bytes,\
         coinbase_tx_hex,created_at,found_block_bits,\
         found_block_coinbase_value_sats,found_block_network_difficulty,\
         origin_node,schema_version,share_snapshot_sha256,\
         witness_merkle_leaves_hex",
    ),
    (
        "qbit_pool_payout_entries",
        "action,block_hash,block_height,carry_forward_balance_sats,created_at,\
         maturity_state,miner_id,onchain_amount_sats,origin_node,p2mr_program,\
         payout_entry_seq,payout_order_key",
    ),
    (
        "qbit_payout_carry_forward",
        "action,block_hash,block_height,candidate_balance_sats,\
         carry_forward_balance_sats,carry_forward_seq,created_at,\
         gross_amount_sats,maturity_state,miner_id,onchain_amount_sats,\
         origin_node,p2mr_program,payout_order_key,prior_balance_sats,\
         settlement_fee_sats",
    ),
    (
        "qbit_ctv_fanout_sets",
        "block_hash,covenant_output_value_sats,created_at,fanout_count,\
         fanout_output_sum_sats,manifest_set,manifest_set_json,\
         manifest_set_sha256,origin_node,parent_coinbase_tx_hex,\
         parent_coinbase_txid,settlement_mode",
    ),
    (
        "qbit_ctv_fanout_artifacts",
        "anchor_vout,block_hash,broadcast_attempt_count,\
         broadcast_attempt_detail_count,broadcast_attempt_status_counts,\
         broadcast_retry_backoff_seconds,chunk_count,chunk_index,\
         claim_expires_at,claim_instance_id,claim_lease_seconds,claim_renewals,\
         claim_token,commitment_witness_leaf_hex,confirmed_block_hash,\
         confirmed_block_height,confirmed_depth,covenant_output_value_sats,\
         ctv_hash,fanout_output_sum_sats,fanout_tx_hex,fanout_tx_template_hex,\
         fanout_txid,first_broadcast_attempt_at,last_broadcast_attempt_at,\
         last_broadcast_attempt_status,last_broadcast_error,\
         last_broadcast_package_tx_hexes,last_broadcast_package_txids,\
         last_broadcast_submit_result,manifest,manifest_json,\
         manifest_set_sha256,manifest_sha256,next_broadcast_attempt_at,\
         origin_node,parent_coinbase_txid,parent_coinbase_vout,\
         precommitment_sha256,settlement_status,spend_scan_anchor_hash,\
         spend_scan_anchor_height,spend_scan_next_height,updated_at",
    ),
    (
        "qbit_prism_templates",
        "origin_node,template_bytes,template_sha256",
    ),
    (
        "qbit_prism_balance_snapshots",
        "balances,origin_node,prior_balances_digest",
    ),
    (
        "qbit_prism_jobs",
        "created_at,expires_at,instance_id,job_id,origin_node,parent_hash,\
         payload,payout_revision,sync_seq,template_sha256,window_anchor_ms,\
         window_first_share_seq,window_last_share_seq,\
         window_prior_balances_sha256,window_share_count,\
         window_snapshot_sha256",
    ),
    (
        "qbit_prism_node_roles",
        "action,carry_owner,detail,epoch,origin_node,recorded_at,recorded_by",
    ),
];

/// The sync carries exactly the columns of each copied table that the table
/// inventory does not name as a node's own (ledger/table_inventory.rs), but
/// a prepared job's `expires_at`, which it copies as the peer held it, so
/// that a column a migration adds to a copied table is either carried or
/// named local, never both and never neither.
#[tokio::test]
async fn the_sync_carries_every_column_the_inventory_does_not_keep_local() -> Result<()> {
    use qbit_prism_server::{ledger::table_inventory, peer_sync::COPIED_TABLES};
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let db = FixtureDatabase::open(&raw, "sync_columns_").await?;
    let ledger = Ledger::connect(&db.url, "columns".into(), 4, true).await?;
    let result = async {
        let carried = ledger.carried_columns().await?;
        ensure!(COPIED_COLUMNS.len() == COPIED_TABLES.len());
        for table in COPIED_TABLES {
            let all: Vec<String> = sqlx::query_scalar(
                "SELECT attname::text FROM pg_attribute WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped ORDER BY attname",
            )
            .bind(table)
            .fetch_all(&ledger.pool)
            .await?;
            let pinned = COPIED_COLUMNS
                .iter()
                .find(|(pinned, _)| pinned == table)
                .map(|(_, columns)| columns.split(',').collect::<Vec<_>>())
                .with_context(|| format!("{table} has no pinned column list"))?;
            ensure!(
                all == pinned,
                "{table}'s columns changed: decide whether the sync carries each new one, then pin them; now {all:?}"
            );
            let local = table_inventory::local_columns(table);
            for column in &all {
                let is_carried = carried.of(table).contains(column);
                let is_local = local.contains(&column.as_str());
                let copied_as_held = *table == "qbit_prism_jobs" && column == "expires_at";
                ensure!(
                    is_carried != is_local || copied_as_held,
                    "{table}.{column} is carried {is_carried} and local {is_local}"
                );
            }
        }
        Ok(())
    }
    .await;
    ledger.pool.close().await;
    db.close(result).await
}

/// The sync barrier is one statement: a puller that called it and then
/// stalls, its connection open and idle, holds nothing a writer waits on,
/// and leaves no advisory lock behind. While a writer that drew a sync_seq
/// is still open the barrier is not taken, and the last mark stands.
#[tokio::test]
async fn a_stalled_puller_never_holds_the_sync_barrier() -> Result<()> {
    use qbit_prism_server::ledger::peer_sync::SYNC_BARRIER_LOCK;
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let puller = PgPool::connect(&pair.a_url).await?;
        let mut stalled = puller.acquire().await?;
        let (taken, position): (bool, Option<i64>) =
            sqlx::query_as("SELECT taken,sync_position FROM qbit_prism_sync_barrier()")
                .fetch_one(&mut *stalled)
                .await?;
        ensure!(taken && position.is_none(), "{taken} {position:?}");
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *stalled)
            .await?;
        let held: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks WHERE pid=$1 AND locktype='advisory'",
        )
        .bind(pid)
        .fetch_one(&pair.a.pool)
        .await?;
        ensure!(held == 0, "the puller still holds {held} advisory lock(s)");
        // The puller stalls with its session open; the writers go on at once.
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(5), async {
            land(&pair.a, "beside a stalled puller", 400).await?;
            prepare(&pair.a, "beside a stalled puller").await?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("a writer waited on a stalled puller")??;
        ensure!(started.elapsed() < Duration::from_secs(5));
        // A writer still open with its sync_seq: the barrier is not taken.
        let mut open = pair.a.pool.begin().await?;
        sqlx::query("SELECT qbit_prism_next_sync_seq()")
            .execute(&mut *open)
            .await?;
        let (taken, _): (bool, Option<i64>) =
            sqlx::query_as("SELECT taken,sync_position FROM qbit_prism_sync_barrier()")
                .fetch_one(&mut *stalled)
                .await?;
        ensure!(!taken, "the barrier was taken past an open sync_seq");
        open.rollback().await?;
        let (taken, position): (bool, Option<i64>) =
            sqlx::query_as("SELECT taken,sync_position FROM qbit_prism_sync_barrier()")
                .fetch_one(&mut *stalled)
                .await?;
        ensure!(taken && position.is_some(), "{taken} {position:?}");
        ensure!(SYNC_BARRIER_LOCK == 0x505249534d000008);
        drop(stalled);
        puller.close().await;
        Ok(())
    })
    .await
}

/// CONTRACT D-8: a peer that accepts the connection but whose reads fail is
/// as good as unreachable. The pass fails, and the latch follows the local
/// rollback evidence: set when the database is on the server its own log
/// was last verified on, unset when it is not.
#[tokio::test]
async fn a_peer_that_answers_but_cannot_be_read_leaves_the_latch_to_the_evidence() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        ensure!(on_a.pass().await?.own_log_caught_up);
        // A database that accepts the sync's connection and has no PRISM schema.
        let empty = FixtureDatabase::open(&raw, "sync_unreadable_").await?;
        let result = async {
            let (mut unreadable, _) = sync(&pair.a, NodeIndex::A, &empty.url);
            let status = unreadable.subscribe();
            ensure!(
                unreadable.pass().await.is_err(),
                "reading an empty database succeeded"
            );
            ensure!(
                status.borrow().own_log_caught_up,
                "the latch stayed down although the evidence matches"
            );
            sqlx::query("UPDATE qbit_prism_node_lineage SET verified_timeline=verified_timeline+1")
                .execute(&pair.a.pool)
                .await?;
            let (mut rolled_back, _) = sync(&pair.a, NodeIndex::A, &empty.url);
            let status = rolled_back.subscribe();
            ensure!(rolled_back.pass().await.is_err());
            ensure!(
                !status.borrow().own_log_caught_up,
                "the latch was set against rollback evidence"
            );
            Ok(())
        }
        .await;
        empty.close(result).await
    })
    .await
}

/// A block whose insert fails for a passing reason (here a lock wait on its
/// audit snapshot, which a local transaction is inserting) is never skipped:
/// only its stream fails, with the cursor where it was and nothing recorded
/// as a conflict, while the pass and the other streams go on; the block
/// lands once the wait clears.
#[tokio::test]
async fn a_block_that_fails_to_apply_for_a_passing_reason_is_retried() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        // Shares first: a block waits until the share mark covers its window.
        append(&pair.a, &["c1", "c2"]).await?;
        let block = land(&pair.a, "contended", 500).await?;
        let snapshot = hex("snapshot contended");
        // B is inserting the same snapshot row, and has not committed.
        let mut blocker = pair.b.pool.begin().await?;
        sqlx::query("INSERT INTO qbit_prism_audit_snapshots(snapshot_sha256,first_share_seq,last_share_seq,anchor_ms,share_count) VALUES($1,1,3,1000,3)")
            .bind(&snapshot)
            .execute(&mut *blocker)
            .await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let failed = pass_until(&mut on_b, async |report| {
            Ok(report.failed_streams.contains(&"blocks"))
        })
        .await?;
        ensure!(failed.reached_peer && failed.failed_streams == ["blocks"], "{failed:?}");
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 0);
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_peer_sync_conflicts").await? == 0);
        let cursor: Option<i64> = sqlx::query_scalar(
            "SELECT scanned_through FROM qbit_prism_peer_sync_cursors WHERE stream='blocks'",
        )
        .fetch_optional(&pair.b.pool)
        .await?;
        let sync_seq = count(&pair.a.pool, &format!("SELECT sync_seq FROM qbit_pool_blocks WHERE block_hash='{block}'")).await?;
        ensure!(cursor.is_none_or(|cursor| cursor < sync_seq), "the cursor passed the block: {cursor:?}");
        // The other streams go on while the block waits.
        append(&pair.a, &["c3"]).await?;
        let job = prepare(&pair.a, "while the block waits").await?;
        pass_until(&mut on_b, async |report| {
            ensure!(report.failed_streams == ["blocks"], "{report:?}");
            Ok(count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{job}'")).await? == 1
                && count(&pair.b.pool, "SELECT count(*) FROM qbit_share_ledger WHERE origin_node=0").await? == 3)
        })
        .await?;
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 0);
        blocker.rollback().await?;
        pass_until(&mut on_b, async |_| {
            Ok(count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_pool_blocks WHERE block_hash='{block}'")).await? == 1)
        })
        .await?;
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_payout_carry_forward").await? == 1);
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_peer_sync_conflicts").await? == 0);
        Ok(())
    })
    .await
}

/// #972: a pull never moves its cursor on a database that was promoted or
/// restored inside the pass. Own-log recovery counts every share appended
/// since the last pull as lying above that cursor, and the check that stops
/// a frontend whose database changed under it runs once, at the top of each
/// pass; so the pull's transaction makes it again, on the connection that
/// commits the cursor.
///
/// The promotion is a timeline that changes while the pull's transaction is
/// open: the frontend's sessions find `promoted.pg_walfile_name` before
/// PostgreSQL's own, and it names another timeline from the moment a peer
/// share is inserted.
#[tokio::test]
async fn a_pull_never_moves_its_cursor_on_a_database_promoted_inside_the_pass() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        sqlx::raw_sql(
            "CREATE SCHEMA promoted; \
             CREATE TABLE promoted.since(singleton boolean PRIMARY KEY DEFAULT true); \
             CREATE FUNCTION promoted.pg_walfile_name(pg_lsn) RETURNS text LANGUAGE sql AS $$ \
             SELECT CASE WHEN EXISTS (SELECT 1 FROM promoted.since) \
             THEN '7FFFFFFF'||substr(pg_catalog.pg_walfile_name($1),9) \
             ELSE pg_catalog.pg_walfile_name($1) END $$; \
             CREATE FUNCTION promoted.promote() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO promoted.since DEFAULT VALUES ON CONFLICT DO NOTHING; RETURN NEW; END $$; \
             CREATE TRIGGER promote BEFORE INSERT ON qbit_share_ledger FOR EACH ROW \
             WHEN (NEW.origin_node=1) EXECUTE FUNCTION promoted.promote();",
        )
        .execute(&pair.a.pool)
        .await?;
        let schema: String = sqlx::query_scalar("SELECT current_schema()::text")
            .fetch_one(&pair.a.pool)
            .await?;
        let mut url = url::Url::parse(&pair.a_url)?;
        let kept: Vec<(String, String)> = url
            .query_pairs()
            .filter(|(key, _)| key != "options")
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        url.query_pairs_mut()
            .clear()
            .extend_pairs(kept)
            .append_pair(
                "options",
                &format!("-csearch_path={schema},promoted,pg_catalog"),
            );
        let frontend = Ledger::connect(url.as_str(), "node-a".into(), 8, true).await?;
        let theirs = append(&pair.b, &["b1"]).await?[0];
        let (mut on_a, _) = sync(&frontend, NodeIndex::A, &pair.b_url);
        // The latch is set on the server the pass found; the pull that
        // follows in the same pass inserts B's share, and the timeline is
        // another before its transaction commits.
        let report = on_a.pass().await?;
        ensure!(
            report.own_log_caught_up && report.failed_streams == ["shares"],
            "{report:?}"
        );
        ensure!(shares_of(&pair.a.pool, 1).await?.is_empty());
        let cursor = frontend.peer_sync_cursor("shares").await?;
        ensure!(
            cursor.is_none_or(|(scanned, _)| scanned < theirs),
            "the pull moved the cursor to {cursor:?}, past {theirs}, on a promoted database"
        );
        ensure!(count(&pair.a.pool, "SELECT count(*) FROM promoted.since").await? == 0);
        // With no promotion the same pull commits.
        sqlx::raw_sql("DROP TRIGGER promote ON qbit_share_ledger")
            .execute(&pair.a.pool)
            .await?;
        pass_until(&mut on_a, async |report| {
            ensure!(report.failed_streams.is_empty(), "{report:?}");
            Ok(shares_of(&pair.a.pool, 1).await?.len() == 1)
        })
        .await?;
        ensure!(frontend
            .peer_sync_cursor("shares")
            .await?
            .is_some_and(|(scanned, _)| scanned >= theirs));
        frontend.pool.close().await;
        Ok(())
    })
    .await
}

/// The grants of the peer's sync role on one database, exactly as
/// docs/prism-ledger-ops.md lists them for the pair's provisioning.
async fn grant_peer_role(ledger: &Ledger, role: &str) -> Result<()> {
    let (database, schema): (String, String) =
        sqlx::query_as("SELECT current_database()::text,current_schema()::text")
            .fetch_one(&ledger.pool)
            .await?;
    sqlx::raw_sql(&format!(
        "GRANT CONNECT ON DATABASE \"{database}\" TO {role}; \
         GRANT USAGE ON SCHEMA \"{schema}\" TO {role}; \
         GRANT SELECT ON qbit_share_ledger, qbit_prism_share_hashes, qbit_pool_blocks, \
             qbit_prism_audit_snapshots, qbit_pool_audit_bundles, qbit_pool_payout_entries, \
             qbit_payout_carry_forward, qbit_ctv_fanout_sets, qbit_ctv_fanout_artifacts, \
             qbit_prism_templates, qbit_prism_balance_snapshots, qbit_prism_jobs, \
             qbit_prism_node_roles TO {role}; \
         GRANT SELECT ON qbit_prism_node_identity, qbit_prism_node_lineage, \
             qbit_prism_peer_sync_cursors TO {role}; \
         GRANT SELECT (config_fingerprint) ON qbit_prism_cluster TO {role}; \
         GRANT SELECT ON SEQUENCE qbit_prism_sync_seq, qbit_share_ledger_share_seq_seq TO {role}"
    ))
    .execute(&ledger.pool)
    .await?;
    Ok(())
}

/// Every read the peer sync makes on the peer runs as the peer's sync role,
/// which holds the documented grants and nothing more (D5 provisions it):
/// here each node pulls the other's rows, recovers its own log and waits for
/// the peer's ingest as such a role, so a read that needs any other right
/// fails this test rather than a pair's first start.
#[tokio::test]
async fn the_sync_needs_only_the_peer_roles_documented_grants() -> Result<()> {
    use qbit_prism_server::peer_sync::{AdoptionNeeds, PeerIngest, PeerIngestWait};
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let role = format!("peer_sync_{}", uuid::Uuid::new_v4().simple());
    let result = pair(&raw, async |pair| {
        sqlx::raw_sql(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'peer-sync' NOSUPERUSER NOCREATEDB NOCREATEROLE \
             NOREPLICATION NOBYPASSRLS NOINHERIT"
        ))
        .execute(&pair.a.pool)
        .await?;
        grant_peer_role(&pair.a, &role).await?;
        grant_peer_role(&pair.b, &role).await?;
        {
            let as_role = |url: &str| -> Result<String> {
                let mut url = url::Url::parse(url)?;
                url.set_username(&role)
                    .ok()
                    .context("the role as the URL's user")?;
                url.set_password(Some("peer-sync"))
                    .ok()
                    .context("the role's password in the URL")?;
                Ok(url.to_string())
            };
            let (a_as_role, b_as_role) = (as_role(&pair.a_url)?, as_role(&pair.b_url)?);
            append(&pair.a, &["granted-a1", "granted-a2"]).await?;
            let block = land(&pair.a, "granted", 300).await?;
            let job = prepare(&pair.a, "granted").await?;
            sqlx::query("INSERT INTO qbit_prism_node_roles(epoch,carry_owner,action,recorded_by) VALUES(0,true,'seed','test')")
                .execute(&pair.a.pool)
                .await?;
            // B pulls A's rows, its own-log check reading A first.
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &a_as_role);
            let report = pass_until(&mut on_b, async |report| {
                ensure!(report.refused.is_none() && report.failed_streams.is_empty(), "{report:?}");
                Ok(count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_pool_blocks WHERE block_hash='{block}'")).await? == 1
                    && count(&pair.b.pool, &format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{job}'")).await? == 1
                    && count(&pair.b.pool, "SELECT count(*) FROM qbit_prism_node_roles WHERE origin_node=0").await? == 1)
            })
            .await?;
            ensure!(report.own_log_caught_up && report.reached_peer, "{report:?}");
            ensure!(shares_of(&pair.b.pool, 0).await?.len() == 2);
            // The read own-log recovery makes of the rows the peer holds and
            // of the ranges its ledger has a partition attached for, as the
            // role: one transaction that takes the parent table in ACCESS
            // SHARE mode and reads the catalog. A's two shares, and at least
            // the partition they lie in.
            let as_peer = one_connection(&b_as_role).await?;
            let mut session = as_peer.acquire().await?;
            let (attached, held) =
                peer::shares_of_attached(&mut session, 0, 5000, NodeIndex::A).await?;
            ensure!(
                !attached.is_empty() && held.row_count == 2,
                "{attached:?} {}",
                held.row_count
            );
            drop(session);
            as_peer.close().await;
            // A pulls B's rows the same way.
            append(&pair.b, &["granted-b1"]).await?;
            let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &b_as_role);
            pass_until(&mut on_a, async |report| {
                ensure!(report.refused.is_none() && report.failed_streams.is_empty(), "{report:?}");
                Ok(report.own_log_caught_up && shares_of(&pair.a.pool, 1).await?.len() == 1)
            })
            .await?;
            // The offer wait reads B's cursors over A's streams as the role.
            let wait = PeerIngestWait::new(&config(NodeIndex::A, &b_as_role, None))?
                .context("the offer wait is configured")?;
            let a_last = shares_of(&pair.a.pool, 0).await?.last().map(|(seq, _)| *seq);
            let (_, ingest, _) = wait
                .wait(std::future::ready(Ok(AdoptionNeeds {
                    share_seq: a_last,
                    first_share_seq: a_last,
                    prepared_sync_seq: None,
                })))
                .await;
            ensure!(ingest == PeerIngest::Confirmed, "{ingest:?}");
            Ok(())
        }
    })
    .await;
    // The role's grants went with the two databases, so it holds nothing.
    let admin = sqlx::PgPool::connect(&raw).await?;
    let dropped = sqlx::raw_sql(&format!("DROP ROLE IF EXISTS {role}"))
        .execute(&admin)
        .await;
    admin.close().await;
    result?;
    dropped?;
    Ok(())
}

/// Shares the hashrate rollups have folded, over every 5-minute bucket.
async fn rolled_up(pool: &PgPool) -> Result<i64> {
    count(
        pool,
        "SELECT COALESCE(sum(accepted_share_count),0)::bigint FROM qbit_hashrate_rollup_pool WHERE grain_seconds=300",
    )
    .await
}

async fn rollup_watermark(pool: &PgPool) -> Result<i64> {
    count(
        pool,
        "SELECT COALESCE((SELECT last_share_seq FROM qbit_hashrate_rollup_progress WHERE singleton),0)",
    )
    .await
}

/// A dual writer's hashrate rollups sweep as a single writer's do, and a
/// peer share pulled after this node's own newer ones, with a share_seq
/// below the sweep's watermark, is folded once, by the pull that inserts it.
/// A peer share above the watermark is the sweep's.
#[tokio::test]
async fn a_late_peer_share_below_the_local_max_is_still_rolled_up() -> Result<()> {
    use qbit_prism_server::rollups::advance_dual_writer;
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let b_seqs = append(&pair.b, &["late-b"]).await?;
        let a_seqs = append(&pair.a, &["late-a1", "late-a2", "late-a3"]).await?;
        ensure!(
            b_seqs[0] < a_seqs[2],
            "B's share {b_seqs:?} is not below A's {a_seqs:?}"
        );
        // A's own shares fold as a single writer's do, peer or no peer.
        advance_dual_writer(&pair.a.pool, 1000).await?;
        ensure!(rollup_watermark(&pair.a.pool).await? == a_seqs[2]);
        ensure!(rolled_up(&pair.a.pool).await? == 3);
        // B's share arrives below that watermark: the pull folds it.
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |_| {
            Ok(shares_of(&pair.a.pool, 1).await?.len() == 1)
        })
        .await?;
        ensure!(
            rolled_up(&pair.a.pool).await? == 4,
            "{} folded",
            rolled_up(&pair.a.pool).await?
        );
        // The sweep never counts it again.
        advance_dual_writer(&pair.a.pool, 1000).await?;
        ensure!(rolled_up(&pair.a.pool).await? == 4);
        // A share of B's above A's watermark is left to the sweep.
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 3)
        })
        .await?;
        let high = append(&pair.b, &["late-b2"]).await?;
        ensure!(high[0] > a_seqs[2], "{high:?}");
        pass_until(&mut on_a, async |_| {
            Ok(shares_of(&pair.a.pool, 1).await?.len() == 2)
        })
        .await?;
        ensure!(rolled_up(&pair.a.pool).await? == 4);
        advance_dual_writer(&pair.a.pool, 1000).await?;
        ensure!(rolled_up(&pair.a.pool).await? == 5);
        Ok(())
    })
    .await
}

/// A share-ledger partition of a dual writer leaves only once the safe peer
/// mark has passed it: the peer's rows can still land in it until then, even
/// with every row it holds folded and this node's sequence past its bound.
/// An operator's declaration that the peer's unpulled rows are lost lifts
/// the condition.
#[tokio::test]
async fn a_partition_the_peer_mark_has_not_passed_never_leaves() -> Result<()> {
    use qbit_prism_server::{ledger::archive, rollups::advance_dual_writer};
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let options = archive::PlanOptions {
        network_difficulty: "1".into(),
        retention_days: 30,
        window_multiple: 4,
        check_duplicates: false,
    };
    // The first partition's rollup condition on A.
    let condition = async |ledger: &Ledger| -> Result<(String, String)> {
        let report = archive::plan(ledger, &options).await?;
        let first = report
            .partitions
            .iter()
            .min_by_key(|plan| plan.record.upper_seq)
            .context("no partition")?;
        let rollup = first
            .conditions
            .iter()
            .find(|condition| condition.name == "rollup_watermark")
            .context("no rollup condition")?;
        Ok((rollup.status.to_owned(), rollup.detail.clone()))
    };
    pair(&raw, async |pair| {
        let a_seqs = append(&pair.a, &["leave-a1", "leave-a2"]).await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 2)
        })
        .await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |_| {
            let mark: Option<i64> = sqlx::query_scalar("SELECT qbit_prism_peer_share_mark()")
                .fetch_one(&pair.a.pool)
                .await?;
            Ok(mark >= Some(a_seqs[1]))
        })
        .await?;
        advance_dual_writer(&pair.a.pool, 1000).await?;
        ensure!(rollup_watermark(&pair.a.pool).await? == a_seqs[1]);
        // A's sequence past the first partition's bound: on a single writer
        // its rollup condition would now clear.
        let upper = count(
            &pair.a.pool,
            "SELECT min(upper_seq) FROM qbit_prism_share_partitions",
        )
        .await?;
        let past = upper + 10 - (upper + 10) % 2;
        sqlx::query("SELECT setval(pg_get_serial_sequence('qbit_share_ledger','share_seq'),$1)")
            .bind(past)
            .execute(&pair.a.pool)
            .await?;
        sqlx::raw_sql("SELECT qbit_prism_share_partition_ensure()")
            .execute(&pair.a.pool)
            .await?;
        let (status, detail) = condition(&pair.a).await?;
        ensure!(
            status == "blocked" && detail.contains("safe peer mark"),
            "{status}: {detail}"
        );
        // Declared lost, the peer's rows no longer hold it.
        sqlx::query("UPDATE qbit_prism_node_lineage SET peer_tail_lost_at=clock_timestamp()")
            .execute(&pair.a.pool)
            .await?;
        let (status, detail) = condition(&pair.a).await?;
        ensure!(status == "clear", "{status}: {detail}");
        sqlx::query("UPDATE qbit_prism_node_lineage SET peer_tail_lost_at=NULL")
            .execute(&pair.a.pool)
            .await?;
        // A peer share above the bound moves A's mark past it.
        let past_b = past + 1;
        sqlx::query("SELECT setval(pg_get_serial_sequence('qbit_share_ledger','share_seq'),$1)")
            .bind(past_b)
            .execute(&pair.b.pool)
            .await?;
        let b_seqs = append(&pair.b, &["leave-b"]).await?;
        ensure!(b_seqs[0] >= upper, "{b_seqs:?}");
        pass_until(&mut on_a, async |_| {
            Ok(shares_of(&pair.a.pool, 1).await?.len() == 1)
        })
        .await?;
        advance_dual_writer(&pair.a.pool, 1000).await?;
        let (status, detail) = condition(&pair.a).await?;
        ensure!(status == "clear", "{status}: {detail}");
        Ok(())
    })
    .await
}

/// The rows a found block whose solving share was deferred leaves on the
/// node that found it once the share is credited: its candidate, submitted,
/// and the deferred share, with the digest the credit checks.
async fn record_deferred_solver(
    ledger: &Ledger,
    block: &str,
    solver: &qbit_prism::AcceptedShare,
) -> Result<()> {
    use sha2::{Digest, Sha256};
    sqlx::query(
        "INSERT INTO qbit_block_candidate_outbox(block_hash,candidate_sha256,state,completed_at) \
         VALUES($1,$2,'submitted',clock_timestamp())",
    )
    .bind(block)
    .bind(hex(&format!("candidate {block}")))
    .execute(&ledger.pool)
    .await?;
    sqlx::query(
        "INSERT INTO qbit_prism_deferred_shares(block_hash,share,share_sha256) VALUES($1,$2,$3)",
    )
    .bind(block)
    .bind(serde_json::to_value(solver)?)
    .bind(hex::encode(Sha256::digest(serde_json::to_vec(solver)?)))
    .execute(&ledger.pool)
    .await?;
    Ok(())
}

/// A block confirmed and mature in this node's own chain view.
async fn mature_deferred_solver_block(ledger: &Ledger, block: &str) -> Result<()> {
    sqlx::query("UPDATE qbit_pool_blocks SET chain_state='confirmed' WHERE block_hash=$1")
        .bind(block)
        .execute(&ledger.pool)
        .await?;
    sqlx::query("SELECT qbit_mark_mature_pool_payouts(block_height+1000) FROM qbit_pool_blocks WHERE block_hash=$1")
        .bind(block)
        .execute(&ledger.pool)
        .await?;
    Ok(())
}

/// `share-archive`'s deferred-share rule is each node's own: the deferred
/// shares and the outbox are local tables, and a block's chain and maturity
/// states are this node's reconciler's. After the sync each node holds the
/// other's credited deferred share in its first partition, and the other's
/// block row, but not the other's deferred row. A's block, immature on A,
/// pins A's partition by name; nothing of it pins B, whose own deferred
/// share belongs to a block mature on B; and A's clears once its own block
/// matures on A.
///
/// The stored solver is each node's own too. Each block landed before its
/// deferred share was credited, so neither node stored its own block's
/// solver. The sync carries the peer's solver columns as the peer had them,
/// NULL, and never updates the row; the receiving node's landing trigger
/// filled them because the share had arrived first. So each node pins its
/// partition until it stores its own blocks' solvers, and only its own.
#[tokio::test]
async fn each_node_pins_a_partition_by_its_own_deferred_shares() -> Result<()> {
    use qbit_prism_server::ledger::archive;
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let options = archive::PlanOptions {
        network_difficulty: "1".into(),
        retention_days: 30,
        window_multiple: 4,
        check_duplicates: false,
    };
    // The first partition's pending_references condition.
    let references = async |ledger: &Ledger| -> Result<(String, String)> {
        let report = archive::plan(ledger, &options).await?;
        let first = report
            .partitions
            .iter()
            .min_by_key(|plan| plan.record.upper_seq)
            .context("no partition")?;
        let condition = first
            .conditions
            .iter()
            .find(|condition| condition.name == "pending_references")
            .context("no pending_references condition")?;
        Ok((condition.status.to_owned(), condition.detail.clone()))
    };
    pair(&raw, async |pair| {
        let mut blocks = Vec::new();
        for (ledger, seed) in [(&pair.a, "deferred a"), (&pair.b, "deferred b")] {
            // Landed first, credited at confirmation: its share's ID ends in
            // the block's hash, as a solving share's does.
            let block = land(ledger, seed, 100).await?;
            let solver = share(&format!("block {seed}"));
            ensure!(solver.share_id.ends_with(&block), "{seed}");
            ensure!(
                ledger.append(solver.clone(), None).await?.inserted,
                "{seed}"
            );
            record_deferred_solver(ledger, &block, &solver).await?;
            blocks.push(block);
        }
        let (a_block, b_block) = (blocks[0].clone(), blocks[1].clone());
        mature_deferred_solver_block(&pair.b, &b_block).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |_| {
            Ok(shares_of(&pair.a.pool, 1).await?.len() == 1
                && count(&pair.a.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 2)
        })
        .await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 1
                && count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 2)
        })
        .await?;
        for ledger in [&pair.a, &pair.b] {
            ensure!(
                count(
                    &ledger.pool,
                    "SELECT count(*) FROM qbit_prism_deferred_shares"
                )
                .await?
                    == 1,
                "{} holds another node's deferred share",
                ledger.instance_id
            );
        }

        let stored = async |ledger: &Ledger, block: &str| -> Result<Option<String>> {
            Ok(sqlx::query_scalar(
                "SELECT solver_share_id FROM qbit_pool_blocks WHERE block_hash=$1",
            )
            .bind(block)
            .fetch_one(&ledger.pool)
            .await?)
        };
        for (ledger, own, peers) in [
            (&pair.a, &a_block, &b_block),
            (&pair.b, &b_block, &a_block),
        ] {
            ensure!(
                stored(ledger, own).await?.is_none() && stored(ledger, peers).await?.is_some(),
                "{}: its own block's solver should be unstored and the peer's filled on arrival",
                ledger.instance_id
            );
        }

        let (status, detail) = references(&pair.a).await?;
        ensure!(
            status == "blocked"
                && detail.contains("1 deferred share(s) belong to blocks that are not yet mature")
                && detail.contains(&format!(
                    "1 pool block(s) have no solver stored, and their solving share is in this partition ({a_block})"
                ))
                && !detail.contains(&b_block),
            "A: {status}: {detail}"
        );
        // B holds A's share and A's immature block row, but not its deferred
        // row: only B's own deferred share counts, and its block is mature.
        // Only B's own block lacks a stored solver, and storing it clears B.
        let (status, detail) = references(&pair.b).await?;
        ensure!(
            status == "blocked"
                && detail.contains(&format!(
                    "1 pool block(s) have no solver stored, and their solving share is in this partition ({b_block})"
                ))
                && !detail.contains(&a_block)
                && !detail.contains("deferred share(s) belong to"),
            "B: {status}: {detail}"
        );
        ensure!(archive::attribute_block_solvers(&pair.b).await? == 1);
        let (status, detail) = references(&pair.b).await?;
        ensure!(
            status == "clear"
                && detail.contains(
                    "1 deferred share(s) in it belong to mature blocks whose candidates are settled"
                ),
            "B: {status}: {detail}"
        );
        mature_deferred_solver_block(&pair.a, &a_block).await?;
        ensure!(archive::attribute_block_solvers(&pair.a).await? == 1);
        let (status, detail) = references(&pair.a).await?;
        ensure!(
            status == "clear"
                && detail.contains(
                    "1 deferred share(s) in it belong to mature blocks whose candidates are settled"
                ),
            "A after its block matured: {status}: {detail}"
        );
        Ok(())
    })
    .await
}

/// Every plan node, depth first, init plans and CTEs included.
fn plan_nodes<'a>(node: &'a Value, all: &mut Vec<&'a Value>) {
    all.push(node);
    for child in node["Plans"].as_array().into_iter().flatten() {
        plan_nodes(child, all);
    }
}

/// D-14, with D2: the peer sync's share reads by origin take the shape only
/// the (origin_node, share_seq) index of 031 can serve, so none walks the
/// ledger through the other node's rows. Here node A's rows lie under a long
/// run of node B's, where a plain `origin_node = $1` read walks the primary
/// key backward even with the index present (D2 measured it). Each read runs
/// prepared, as sqlx runs it, under PostgreSQL's default random_page_cost
/// and under 1.1, the SSD value, through custom and generic plans. What is
/// asserted is the shape: no sequential scan that reads a ledger row or a
/// header mapping (the empty lead partitions may be scanned, as they read
/// nothing), the origin reads through the index, and the ledger rows and
/// mappings each read visits bounded by the rows it returns or scans by
/// design, plus a probe per partition, whatever the other node's run holds.
#[tokio::test]
async fn the_origin_share_reads_never_walk_the_other_nodes_rows() -> Result<()> {
    use qbit_prism_server::ledger::peer_sync::{peer, HIGHEST_SHARE, OWN_SHARES_ABSENT};
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    /// A's rows, and B's run above them.
    const OWN: i64 = 2_000;
    const RUN: i64 = 18_000;
    let db = FixtureDatabase::open(&raw, "sync_plan_").await?;
    let result = async {
        let a = Ledger::connect(&db.url, "node-a".into(), 4, true).await?;
        a.set_node_identity(NodeIndex::A, "test").await?;
        let pool = &a.pool;
        let base: i64 = sqlx::query_scalar("SELECT last_value FROM qbit_share_ledger_share_seq_seq")
            .fetch_one(pool)
            .await?;
        sqlx::query(
            "INSERT INTO qbit_share_ledger(share_seq,origin_node,share_id,miner_id,payout_order_key,p2mr_program,\
             share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,writer_id,writer_epoch) \
             SELECT $1+g,CASE WHEN g<=$2 THEN 0 ELSE 1 END,'plan-'||g,'miner','miner',decode(repeat('11',32),'hex'),\
             1,100,100,'job',clock_timestamp(),0,'test',1 FROM generate_series(1,$2+$3) g",
        )
        .bind(base)
        .bind(OWN)
        .bind(RUN)
        .execute(pool)
        .await?;
        // Their header mappings, which the share reads return beside them.
        sqlx::query(
            "INSERT INTO qbit_prism_share_hashes(header_hash,share_id,origin_node) \
             SELECT md5('plan-h'||g)||md5('plan-x'||g),'plan-'||g,CASE WHEN g<=$1 THEN 0 ELSE 1 END \
             FROM generate_series(1,$1+$2) g",
        )
        .bind(OWN)
        .bind(RUN)
        .execute(pool)
        .await?;
        for table in ["qbit_share_ledger", "qbit_prism_share_hashes"] {
            // One statement each: VACUUM refuses a transaction block.
            sqlx::raw_sql(&format!("VACUUM ANALYZE {table}"))
                .execute(pool)
                .await?;
        }
        let partitions = count(
            pool,
            "SELECT count(*) FROM pg_inherits WHERE inhparent='qbit_share_ledger'::regclass",
        )
        .await?;
        let last_own = base + OWN;
        // Its own connection, never returned to the pool, so the plan mode
        // and costs set below reach no other query.
        let mut conn = pool.acquire().await?.detach();
        sqlx::raw_sql(&format!(
            "PREPARE highest(smallint) AS {HIGHEST_SHARE}; \
             PREPARE scanned(bigint,bigint,smallint) AS {}; \
             PREPARE shares_of(smallint,bigint,bigint) AS {}; \
             PREPARE beyond(smallint,bigint,bigint) AS {}; \
             PREPARE at_or_below(smallint,bigint) AS {}; \
             PREPARE with_ids(smallint,text[]) AS {}; \
             PREPARE held(smallint,bigint[]) AS {}; \
             PREPARE absent(smallint,bigint,bigint,bigint[],bigint) AS {OWN_SHARES_ABSENT}",
            peer::shares_scanned_sql(),
            peer::shares_of_sql(),
            peer::SHARES_BEYOND,
            peer::share_at_or_below_sql(),
            peer::shares_with_ids_sql(),
            peer::SHARES_HELD,
        ))
        .execute(&mut conn)
        .await?;
        // Each read, whether it reads by origin, and the ledger rows it
        // visits by design.
        let reads = [
            // A's newest, under B's whole run; B's newest.
            ("highest(0::smallint)".to_owned(), true, 1),
            ("highest(1::smallint)".to_owned(), true, 1),
            // A's last ten rows, then B's run: the read must stop there.
            (format!("shares_of(0::smallint,{},5000)", last_own - 10), true, 10),
            (format!("shares_of(0::smallint,{base},500)"), true, 500),
            (format!("beyond(0::smallint,{},1000000)", last_own - 10), true, 10),
            // 5000 rows of any origin by the primary key, and A's ten among
            // them, which the pick may read again by either index.
            (format!("scanned({},5000,0::smallint)", last_own - 10), false, 2 * 5000 + 10),
            // Own-log recovery's comparisons (#972). A's row at or below a
            // position: its newest under B's whole run, and one in its middle.
            (format!("at_or_below(0::smallint,{})", base + OWN + RUN), true, 1),
            (format!("at_or_below(0::smallint,{})", base + OWN / 2), true, 1),
            // Three shares by their IDs, and three by their positions, one
            // of each B's: found by those keys, the origin a filter.
            (
                format!("with_ids(0::smallint,ARRAY['plan-5','plan-{OWN}','plan-{}'])", OWN + 5),
                false,
                3,
            ),
            (
                format!("held(0::smallint,ARRAY[{},{},{}]::bigint[])", base + 1, last_own, last_own + 5),
                false,
                3,
            ),
            // A's last ten rows, eight of them not among the peer's, read
            // up to a position far into B's run: the read stops at A's last.
            (
                format!(
                    "absent(0::smallint,{},{},ARRAY[{},{}]::bigint[],1000)",
                    last_own - 10,
                    last_own + RUN / 2,
                    last_own - 3,
                    last_own
                ),
                true,
                10,
            ),
        ];
        let mut walks = Vec::new();
        for cost in ["4", "1.1"] {
            for mode in ["force_custom_plan", "force_generic_plan"] {
                sqlx::raw_sql(&format!(
                    "SET random_page_cost={cost}; SET plan_cache_mode={mode}"
                ))
                .execute(&mut conn)
                .await?;
                for (execute, by_origin, rows) in &reads {
                    let plan: Value = sqlx::query_scalar(&format!(
                        "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE {execute}"
                    ))
                    .fetch_one(&mut conn)
                    .await?;
                    let mut all = Vec::new();
                    plan_nodes(&plan[0]["Plan"], &mut all);
                    // Rows per loop: a lookup loops once per row it serves.
                    let read = |node: &&Value| {
                        let rows = |key: &str| node[key].as_f64().unwrap_or(0.0);
                        (rows("Actual Rows")
                            + rows("Rows Removed by Filter")
                            + rows("Rows Removed by Index Recheck"))
                            * node["Actual Loops"].as_f64().unwrap_or(1.0)
                    };
                    let of = |table: &'static str| {
                        all.iter()
                            .filter(move |node| {
                                node["Relation Name"]
                                    .as_str()
                                    .is_some_and(|name| name.starts_with(table))
                            })
                            .copied()
                            .collect::<Vec<&Value>>()
                    };
                    let (ledger, mappings) = (of("qbit_share_ledger"), of("qbit_prism_share_hashes"));
                    let at = format!("random_page_cost {cost}, {mode}, {execute}");
                    if ledger
                        .iter()
                        .chain(&mappings)
                        .any(|node| node["Node Type"] == "Seq Scan" && read(node) > 0.0)
                    {
                        walks.push(format!("{at}: a sequential scan that reads rows: {plan}"));
                    }
                    if *by_origin
                        && !all.iter().any(|node| {
                            node["Index Name"]
                                .as_str()
                                .is_some_and(|name| name.ends_with("_origin_seq_idx"))
                        })
                    {
                        walks.push(format!("{at}: not through the origin index: {plan}"));
                    }
                    let bound = (rows + 2 * partitions) as f64;
                    for (what, nodes) in [("ledger rows", &ledger), ("header mappings", &mappings)] {
                        let visited: f64 = nodes.iter().map(read).sum();
                        if visited > bound {
                            walks.push(format!(
                                "{at}: visited {visited} {what}, at most {bound}: {plan}"
                            ));
                        }
                    }
                }
            }
        }
        drop(conn);
        a.pool.close().await;
        ensure!(
            walks.is_empty(),
            "the origin share reads walk the ledger:\n{}",
            walks.join("\n")
        );
        Ok(())
    }
    .await;
    db.close(result).await
}

/// D-9: a database whose identity changes under the running frontend stops
/// it, reporting it not ready and refusing every share until it has exited:
/// an origin default that drifts, and an identity row rewritten as the other
/// node's, each after the sync saw the database ready.
#[tokio::test]
async fn a_frontend_whose_identity_changes_while_it_runs_stops() -> Result<()> {
    use qbit_prism_server::{ledger::OwnLogLost, peer_sync::FrontendStop};
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        // A drifted origin default on A.
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let status = on_a.subscribe();
        ensure!(on_a.pass().await?.own_log_caught_up);
        sqlx::raw_sql("ALTER TABLE qbit_pool_blocks ALTER COLUMN origin_node SET DEFAULT 1")
            .execute(&pair.a.pool)
            .await?;
        on_a.recheck_identity();
        let stopped = on_a.pass().await;
        ensure!(
            stopped.as_ref().is_err_and(|error| matches!(
                error.downcast_ref::<FrontendStop>(),
                Some(FrontendStop::IdentityChanged(_))
            )),
            "{stopped:?}"
        );
        ensure!(
            !status.borrow().own_log_caught_up,
            "a stopping node still reports ready"
        );
        let refused = append(&pair.a, &["drifted"]).await;
        ensure!(
            refused
                .as_ref()
                .is_err_and(|error| error.downcast_ref::<OwnLogLost>().is_some()),
            "{refused:?}"
        );
        // B's identity row rewritten as the other node's.
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let status = on_b.subscribe();
        ensure!(on_b.pass().await?.own_log_caught_up);
        sqlx::raw_sql("UPDATE qbit_prism_node_identity SET node_index=0")
            .execute(&pair.b.pool)
            .await?;
        on_b.recheck_identity();
        let stopped = on_b.pass().await;
        ensure!(
            stopped.as_ref().is_err_and(|error| matches!(
                error.downcast_ref::<FrontendStop>(),
                Some(FrontendStop::IdentityChanged(_))
            )),
            "{stopped:?}"
        );
        ensure!(!status.borrow().own_log_caught_up);
        ensure!(pair.b.own_log_lost());
        Ok(())
    })
    .await
}

/// Landed blocks commit out of sync_seq order, so a backup can hold a block
/// whose earlier-numbered sibling was still open. Own-log recovery reads
/// every own block the peer holds, not only those above the highest held
/// here, and the restored node gets the earlier one back.
#[tokio::test]
async fn recovery_finds_an_own_block_committed_after_a_later_numbered_one() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["o1", "o2", "o3"]).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        // The first block draws its sync_seq and stays open while the second
        // lands and commits.
        let first = hex("block out-of-order-1");
        let mut open = pair.a.pool.begin().await?;
        land_in(
            &mut open,
            "out-of-order-1",
            400,
            &first,
            &hex("snapshot out-of-order-1"),
            &hex("coinbase out-of-order-1"),
        )
        .await?;
        let second = land(&pair.a, "out-of-order-2", 401).await?;
        let (first_seq, second_seq): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT sync_seq FROM qbit_pool_blocks WHERE block_hash=$1),\
             (SELECT sync_seq FROM qbit_pool_blocks WHERE block_hash=$2)",
        )
        .bind(&first)
        .bind(&second)
        .fetch_one(&mut *open)
        .await?;
        ensure!(first_seq < second_seq, "{first_seq} {second_seq}");
        let backup = FixtureDatabase::open(&raw, "sync_backup_").await?;
        let result = async {
            pg_copy(&pair.a.pool, &backup).await?;
            open.commit().await?;
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
            pass_until(&mut on_b, async |_| {
                Ok(count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 2)
            })
            .await?;
            // A is restored: it holds the second block, not the first.
            let restored = Ledger::connect(&backup.url, "node-a".into(), 8, true).await?;
            let held = |hash: String| {
                let pool = restored.pool.clone();
                async move {
                    count(
                        &pool,
                        &format!("SELECT count(*) FROM qbit_pool_blocks WHERE block_hash='{hash}'"),
                    )
                    .await
                }
            };
            ensure!(held(second.clone()).await? == 1 && held(first.clone()).await? == 0);
            let (mut on_restored, _) = sync(&restored, NodeIndex::A, &pair.b_url);
            pass_until(
                &mut on_restored,
                async |report| Ok(report.own_log_caught_up),
            )
            .await?;
            ensure!(
                held(first.clone()).await? == 1,
                "recovery skipped the earlier-numbered block"
            );
            ensure!(
                count(
                    &restored.pool,
                    "SELECT count(*) FROM qbit_prism_peer_sync_conflicts"
                )
                .await?
                    == 0
            );
            restored.pool.close().await;
            Ok(())
        }
        .await;
        backup.close(result).await
    })
    .await
}

/// A node prunes its own prepared jobs at expiry, while the peer may keep
/// its copy longer. Own-log recovery reads only the unexpired ones, so a job
/// pruned here is neither missing, which would forget the verification, nor
/// put back.
#[tokio::test]
async fn recovery_leaves_own_prepared_jobs_pruned_at_expiry() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let job = prepare(&pair.a, "pruned").await?;
        let held = |pool: PgPool| {
            let job = job.clone();
            async move {
                count(
                    &pool,
                    &format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{job}'"),
                )
                .await
            }
        };
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| Ok(held(pair.b.pool.clone()).await? == 1)).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        // The job expires on both nodes; A prunes it, B keeps its copy.
        for pool in [&pair.a.pool, &pair.b.pool] {
            sqlx::query(
                "UPDATE qbit_prism_jobs SET expires_at=clock_timestamp()-interval '1 minute' WHERE job_id=$1",
            )
            .bind(&job)
            .execute(pool)
            .await?;
        }
        ensure!(pair.a.prune_expired_jobs().await? == 1);
        ensure!(held(pair.b.pool.clone()).await? == 1);
        // A restarts while B's journal is locked: recovery reads A's rows the
        // peer holds, finds none missing, and stops at the journal, leaving
        // the verification in place.
        let mut lock = pair.b.pool.begin().await?;
        sqlx::raw_sql("LOCK TABLE qbit_prism_node_roles IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await?;
        let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let cut_short = restarted.pass().await;
        lock.rollback().await?;
        ensure!(cut_short.is_err(), "recovery read a locked journal: {cut_short:?}");
        ensure!(
            pair.a.node_lineage().await?.and_then(|lineage| lineage.verified).is_some(),
            "a job pruned here at expiry counted as a missing own row"
        );
        // A full recovery leaves it pruned.
        let (mut recovered, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut recovered, async |report| Ok(report.own_log_caught_up)).await?;
        ensure!(
            held(pair.a.pool.clone()).await? == 0,
            "recovery put back a job pruned at expiry"
        );
        Ok(())
    })
    .await
}

/// Own-log recovery takes back this node's rows however far above its own
/// sequence they lie, up to the peer's cursor over its shares, which every
/// own row the peer holds came through. An own row beyond that and the pull
/// headroom (a damaged peer) is a conflict: the own log has diverged, the
/// latch stays down, and nothing is raised or attached for it.
#[tokio::test]
async fn recovery_refuses_an_own_row_beyond_the_peers_cursor() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["near"]).await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| Ok(shares_of(&pair.b.pool, 0).await?.len() == 1)).await?;
        // B holds a row of A's 200 partitions beyond either node's reach.
        let (rows, covered): (i64, i64) = sqlx::query_as(
            "SELECT partition_rows,(SELECT max(upper_seq) FROM qbit_prism_share_partitions WHERE state='attached') FROM qbit_prism_share_partitioning",
        )
        .fetch_one(&pair.a.pool)
        .await?;
        let b_covered = count(
            &pair.b.pool,
            "SELECT max(upper_seq) FROM qbit_prism_share_partitions WHERE state='attached'",
        )
        .await?;
        let lower = (covered.max(b_covered) / rows + 200) * rows;
        let far = lower + 2;
        let far_id = format!("worker:{}", hex("far beyond"));
        let mut tx = pair.b.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(ORDER_LOCK).execute(&mut *tx).await?;
        sqlx::query("SELECT qbit_prism_share_partition_create('qbit_share_ledger_far',$1,$2)")
            .bind(lower).bind(lower + rows).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO qbit_share_ledger(share_seq,share_id,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,writer_id,writer_epoch,origin_node) VALUES($1,$2,'miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',to_timestamp(0.001),1,clock_timestamp(),'node-a',0,0)")
            .bind(far).bind(&far_id).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO qbit_prism_share_hashes(header_hash,share_id,origin_node) VALUES($1,$2,0)")
            .bind(hex("far beyond")).bind(&far_id).execute(&mut *tx).await?;
        tx.commit().await?;
        sqlx::query("SELECT qbit_prism_share_partition_ensure()").execute(&pair.a.pool).await?;
        let partitions = "SELECT count(*) FROM qbit_prism_share_partitions";
        let partitions_before = count(&pair.a.pool, partitions).await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let refused = on_a.pass().await;
        ensure!(
            refused.as_ref().is_err_and(|error| format!("{error:#}").contains("diverged")),
            "{refused:?}"
        );
        ensure!(!on_a.subscribe().borrow().own_log_caught_up);
        let detail: String = sqlx::query_scalar(
            "SELECT detail FROM qbit_prism_peer_sync_conflicts WHERE row_key=$1",
        )
        .bind(&far_id)
        .fetch_one(&pair.a.pool)
        .await?;
        ensure!(detail.contains("beyond any key"), "{detail}");
        ensure!(last_share_seq(&pair.a.pool).await? < lower);
        ensure!(count(&pair.a.pool, partitions).await? == partitions_before);
        Ok(())
    })
    .await
}

/// Own-log recovery compares each own landed block the peer holds and this
/// database holds too by a digest of its immutable facts: one held here
/// with other facts is read whole and recorded as a conflict, the own log
/// has diverged, and the latch stays down. The verification goes in the
/// transaction that records the conflict, so a restart without the peer
/// stays down as well, even after a crash right after it.
#[tokio::test]
async fn recovery_finds_an_own_block_held_with_other_facts() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["d1", "d2", "d3"]).await?;
        let block = land(&pair.a, "diverged", 500).await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(count(&pair.b.pool, "SELECT count(*) FROM qbit_pool_blocks").await? == 1)
        })
        .await?;
        let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
        // A's own row of the block now names another coinbase.
        sqlx::query("UPDATE qbit_pool_blocks SET coinbase_txid=$2 WHERE block_hash=$1")
            .bind(&block)
            .bind(hex("another coinbase"))
            .execute(&pair.a.pool)
            .await?;
        // Recording the conflict clears the verification in the same
        // transaction, so a crash right after it cannot leave A trusting it.
        {
            use sqlx::Connection;
            let mut on_b_database = sqlx::PgConnection::connect(&pair.b_url).await?;
            let bundles = qbit_prism_server::ledger::peer_sync::peer::blocks_with_hashes(
                &mut on_b_database,
                NodeIndex::A,
                std::slice::from_ref(&block),
            )
            .await?;
            on_b_database.close().await?;
            ensure!(bundles.len() == 1, "{}", bundles.len());
            let applied = pair.a.apply_block(&bundles[0], None).await?;
            ensure!(applied.total_conflicts() == 1, "{applied:?}");
            ensure!(
                pair.a.node_lineage().await?.and_then(|lineage| lineage.verified).is_none(),
                "the conflict was recorded without clearing the verification"
            );
        }
        let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let refused = restarted.pass().await;
        ensure!(
            refused.as_ref().is_err_and(|error| format!("{error:#}").contains("diverged")),
            "{refused:?}"
        );
        ensure!(!restarted.subscribe().borrow().own_log_caught_up);
        ensure!(
            count(
                &pair.a.pool,
                &format!("SELECT count(*) FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_pool_blocks' AND row_key='{block}'"),
            )
            .await?
                == 1
        );
        ensure!(
            pair.a.node_lineage().await?.and_then(|lineage| lineage.verified).is_none(),
            "the verification outlived a diverged own log"
        );
        let (mut cut_off, _) = sync(&pair.a, NodeIndex::A, &dead_url(&pair.b_url)?);
        ensure!(!cut_off.pass().await?.own_log_caught_up);
        Ok(())
    })
    .await
}

/// Before the first sweep there is no rollup progress row to lock. A pull
/// that finds none locks the table until it commits, and the sweep on a
/// dual-writer database creates the row first, so the first sweep waits for
/// a pull still open with a late peer share and then counts it.
#[tokio::test]
async fn the_first_sweep_waits_for_a_pull_that_found_no_progress_row() -> Result<()> {
    use qbit_prism_server::rollups::advance_dual_writer;
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let own = append(&pair.b, &["first-b1", "first-b2"]).await?;
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_hashrate_rollup_progress").await? == 0);
        // A pull, still open: it found no progress row and locked the table,
        // as a pull does, and inserted a share of A's below B's newest.
        let late = own[0] + 1;
        ensure!(late < own[1] && late % 2 == 0, "{own:?}");
        let mut pull = pair.b.pool.begin().await?;
        sqlx::query("LOCK TABLE qbit_hashrate_rollup_progress IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *pull).await?;
        sqlx::query("INSERT INTO qbit_share_ledger(share_seq,share_id,miner_id,payout_order_key,p2mr_program,share_difficulty,network_difficulty,template_height,job_id,job_issued_at,ntime,accepted_at,writer_id,writer_epoch,origin_node) VALUES($1,$2,'miner','miner',decode(repeat('11',32),'hex'),1,100,100,'job',to_timestamp(0.001),1,clock_timestamp(),'node-a',0,0)")
            .bind(late).bind(format!("worker:{}", hex("first late"))).execute(&mut *pull).await?;
        let sweep = tokio::spawn({
            let pool = pair.b.pool.clone();
            async move { advance_dual_writer(&pool, 1000).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        ensure!(!sweep.is_finished(), "the first sweep did not wait for the open pull");
        pull.commit().await?;
        sweep.await??;
        let counted = rolled_up(&pair.b.pool).await?;
        ensure!(counted == 3, "the first sweep counted {counted} of 3 shares");
        Ok(())
    })
    .await
}

/// The other order: the first sweep has created the progress row and
/// advanced it past a share of the peer's it could not see, and is still
/// open, when the pull inserting that share finds no row. The pull waits for
/// that sweep, folds the share against its watermark, and never writes the
/// row itself.
#[tokio::test]
async fn a_pull_that_found_no_progress_row_folds_against_the_first_sweep() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let theirs = append(&pair.a, &["sweep-race-a"]).await?;
        ensure!(count(&pair.b.pool, "SELECT count(*) FROM qbit_hashrate_rollup_progress").await? == 0);
        // The first sweep on B, still open, has passed A's share.
        let mut sweep = pair.b.pool.begin().await?;
        sqlx::query("INSERT INTO qbit_hashrate_rollup_progress (singleton, last_share_seq) VALUES (true, $1)")
            .bind(theirs[0] + 100)
            .execute(&mut *sweep)
            .await?;
        let pull = tokio::spawn({
            let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
            async move { on_b.pass().await }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        ensure!(!pull.is_finished(), "the pull did not wait for the open first sweep");
        sweep.commit().await?;
        let report = pull.await??;
        ensure!(report.own_log_caught_up, "{report:?}");
        ensure!(shares_of(&pair.b.pool, 0).await?.len() == 1);
        let counted = rolled_up(&pair.b.pool).await?;
        ensure!(counted == 1, "the pull folded {counted} of A's 1 share");
        ensure!(rollup_watermark(&pair.b.pool).await? == theirs[0] + 100);
        Ok(())
    })
    .await
}

/// The advisory lock [`gate_on`]'s trigger takes, while a test holds it.
const BLOB_GATE: i64 = 0x0785_0001;

/// Make every row `trigger` (its timing, event, table and `FOR EACH ROW`,
/// with any `WHEN`) fires for wait for [`BLOB_GATE`].
async fn gate_on(pool: &PgPool, trigger: &str) -> Result<()> {
    sqlx::raw_sql(&format!(
        "CREATE OR REPLACE FUNCTION blob_gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         PERFORM pg_advisory_xact_lock({BLOB_GATE}); IF TG_OP='DELETE' THEN RETURN OLD; END IF; \
         RETURN NEW; END $$; CREATE TRIGGER blob_gate {trigger} EXECUTE FUNCTION blob_gate();"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

/// The backend `blocker` holds up in a statement starting with `prefix`.
async fn blocked_by(pool: &PgPool, blocker: i32, prefix: &str) -> Result<i32> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pid: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE datname=current_database() \
                 AND $1=ANY(pg_blocking_pids(pid)) AND query LIKE $2 ORDER BY pid LIMIT 1",
            )
            .bind(blocker)
            .bind(format!("{prefix}%"))
            .fetch_optional(pool)
            .await?;
            if let Some(pid) = pid {
                return Ok::<_, anyhow::Error>(pid);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .with_context(|| format!("nothing waited for {blocker} in {prefix}"))?
}

/// Wait until `task` has gone as far as it can while `blocker` is held:
/// it has ended, or `blocker` holds it up in a statement starting with
/// `prefix`.
async fn ran_against<T>(
    pool: &PgPool,
    task: &tokio::task::JoinHandle<T>,
    blocker: i32,
    prefix: &str,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !task.is_finished() {
            let waits: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() \
                 AND $1=ANY(pg_blocking_pids(pid)) AND query LIKE $2)",
            )
            .bind(blocker)
            .bind(format!("{prefix}%"))
            .fetch_one(pool)
            .await?;
            if waits {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("the task neither ended nor waited")?
}

/// Leave `ledger` holding `seed`'s template and balance blobs and no job
/// that names them, as a job of its own that expired and was pruned does.
async fn hold_unreferenced_blobs(ledger: &Ledger, seed: &str) -> Result<()> {
    let job = prepare(ledger, seed).await?;
    sqlx::query("UPDATE qbit_prism_jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id=$1")
        .bind(&job)
        .execute(&ledger.pool)
        .await?;
    ensure!(ledger.prune_expired_jobs().await? == 1);
    Ok(())
}

/// At most `limit` of A's prepared jobs above `after`, as B's pull reads
/// them.
async fn prepared_of_a(pair: &Pair, after: i64, limit: i64) -> Result<PreparedBatch> {
    let mut connection = pair.a.pool.acquire().await?;
    peer::prepared(&mut connection, NodeIndex::A, after, None, limit, false).await
}

/// Whether `pool` holds the job `job_id` with both blobs it names (D-19).
async fn held_whole(pool: &PgPool, job_id: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM qbit_prism_jobs j JOIN qbit_prism_templates t USING (template_sha256) \
         JOIN qbit_prism_balance_snapshots b ON b.prior_balances_digest=j.window_prior_balances_sha256 \
         WHERE j.job_id=$1)",
    )
    .bind(job_id)
    .fetch_one(pool)
    .await?)
}

fn sweep_blobs(ledger: &Ledger) -> tokio::task::JoinHandle<Result<BlobPruneResult>> {
    let ledger = ledger.clone();
    tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        ledger
            .prune_unreferenced_blobs(&mut BlobPruneCursor::default(), deadline)
            .await
    })
}

fn apply(ledger: &Ledger, batch: &PreparedBatch) -> tokio::task::JoinHandle<Result<Applied>> {
    let (ledger, batch) = (ledger.clone(), batch.clone());
    tokio::spawn(async move {
        Ok(ledger
            .apply_prepared(&batch, NodeIndex::A, Some(PREPARED))
            .await?)
    })
}

/// #785, D-19: a pulled prepared job may name blobs B already holds that no
/// job of B's names any more. The pull's blob inserts then change nothing,
/// so the blob collector must wait for the pull's commit at the cluster row,
/// not delete those blobs while the job is still invisible to it. The fence
/// is `FOR KEY SHARE`, so a share append's clock UPDATE meanwhile does not
/// wait for the pull. Applying the batch again changes nothing.
#[tokio::test]
async fn a_pulled_prepared_job_keeps_the_held_blobs_it_names_from_the_collector() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let job = prepare(&pair.a, "reused").await?;
        hold_unreferenced_blobs(&pair.b, "reused").await?;
        let batch = prepared_of_a(pair, 0, 100).await?;
        ensure!(batch.count == 1, "{batch:?}");
        // The pull has done all but its commit: it waits at its cursor.
        gate_on(
            &pair.b.pool,
            "BEFORE INSERT ON qbit_prism_peer_sync_cursors FOR EACH ROW",
        )
        .await?;
        let mut gate = pair.b.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(BLOB_GATE)
            .execute(&mut *gate)
            .await?;
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate)
            .await?;
        let pull = apply(&pair.b, &batch);
        let pull_pid = blocked_by(
            &pair.b.pool,
            gate_pid,
            "INSERT INTO qbit_prism_peer_sync_cursors",
        )
        .await?;
        // Before the collector, which waits holding ORDER: the append needs it.
        tokio::time::timeout(
            Duration::from_secs(2),
            append(&pair.b, &["beside a held pull"]),
        )
        .await
        .context("a share append waited for a held pull's blob fence")??;
        let collector = sweep_blobs(&pair.b);
        ran_against(
            &pair.b.pool,
            &collector,
            pull_pid,
            "SELECT singleton FROM qbit_prism_cluster",
        )
        .await?;
        gate.rollback().await?;
        let applied = pull.await??;
        let collected = collector.await??;
        ensure!(
            held_whole(&pair.b.pool, &job).await?,
            "B holds the pulled job without its blobs"
        );
        ensure!(
            collected == BlobPruneResult::default(),
            "the collector deleted blobs a pulled job names: {collected:?}"
        );
        ensure!(
            applied.inserted == BTreeMap::from([("qbit_prism_jobs", 1)])
                && applied.conflicts.is_empty(),
            "{applied:?}"
        );
        sqlx::raw_sql("DROP TRIGGER blob_gate ON qbit_prism_peer_sync_cursors")
            .execute(&pair.b.pool)
            .await?;
        let again = pair
            .b
            .apply_prepared(&batch, NodeIndex::A, Some(PREPARED))
            .await?;
        ensure!(again == Applied::default(), "{again:?}");
        ensure!(sweep_blobs(&pair.b).await?? == BlobPruneResult::default());
        ensure!(held_whole(&pair.b.pool, &job).await?);
        Ok(())
    })
    .await
}

/// #785, the other order: the collector holds the cluster row and is
/// deleting blobs B holds unreferenced when a pull naming them starts. The
/// pull waits for it and puts the blobs back. A pull whose wait for the
/// cluster row fails (an authority writer holds it; the wait is cancelled,
/// as a lock timeout would end it) applies nothing, leaves its cursor where
/// it was, and applies whole when retried.
#[tokio::test]
async fn a_pulled_prepared_job_puts_back_the_blobs_the_collector_took_first() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let job = prepare(&pair.a, "collected").await?;
        hold_unreferenced_blobs(&pair.b, "collected").await?;
        let batch = prepared_of_a(pair, 0, 100).await?;
        ensure!(batch.count == 1, "{batch:?}");
        // The collector holds the cluster row and waits in its first DELETE.
        gate_on(
            &pair.b.pool,
            "BEFORE DELETE ON qbit_prism_templates FOR EACH ROW",
        )
        .await?;
        let mut gate = pair.b.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(BLOB_GATE)
            .execute(&mut *gate)
            .await?;
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *gate)
            .await?;
        let collector = sweep_blobs(&pair.b);
        let collector_pid =
            blocked_by(&pair.b.pool, gate_pid, "DELETE FROM qbit_prism_templates").await?;
        let pull = apply(&pair.b, &batch);
        ran_against(
            &pair.b.pool,
            &pull,
            collector_pid,
            "SELECT singleton FROM qbit_prism_cluster",
        )
        .await?;
        gate.rollback().await?;
        let collected = collector.await??;
        let applied = pull.await??;
        ensure!(
            held_whole(&pair.b.pool, &job).await?,
            "B holds the pulled job without its blobs"
        );
        ensure!(
            collected
                == BlobPruneResult {
                    templates: 1,
                    balances: 1
                },
            "{collected:?}"
        );
        ensure!(
            applied.inserted
                == BTreeMap::from([
                    ("qbit_prism_balance_snapshots", 1),
                    ("qbit_prism_jobs", 1),
                    ("qbit_prism_templates", 1),
                ]),
            "the pull did not put back the blobs the collector took: {applied:?}"
        );
        sqlx::raw_sql("DROP TRIGGER blob_gate ON qbit_prism_templates")
            .execute(&pair.b.pool)
            .await?;

        // A failed wait at the cluster row leaves the pull retryable.
        let cursor = pair.b.peer_sync_cursor(PREPARED).await?;
        ensure!(
            cursor == batch.highest.map(|highest| (highest, None)),
            "{cursor:?}"
        );
        let next = prepare(&pair.a, "cancelled").await?;
        let retried = prepared_of_a(pair, batch.highest.unwrap_or_default(), 100).await?;
        ensure!(retried.count == 1, "{retried:?}");
        let mut authority = pair.b.pool.begin().await?;
        sqlx::query("SELECT singleton FROM qbit_prism_cluster WHERE singleton FOR UPDATE")
            .execute(&mut *authority)
            .await?;
        let authority_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *authority)
            .await?;
        let pull = apply(&pair.b, &retried);
        let pull_pid = blocked_by(
            &pair.b.pool,
            authority_pid,
            "SELECT singleton FROM qbit_prism_cluster",
        )
        .await?;
        sqlx::query("SELECT pg_cancel_backend($1)")
            .bind(pull_pid)
            .execute(&pair.b.pool)
            .await?;
        ensure!(pull.await?.is_err(), "the cancelled pull succeeded");
        authority.rollback().await?;
        ensure!(pair.b.peer_sync_cursor(PREPARED).await? == cursor);
        ensure!(
            count(
                &pair.b.pool,
                &format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{next}'")
            )
            .await?
                == 0
        );
        let applied = pair
            .b
            .apply_prepared(&retried, NodeIndex::A, Some(PREPARED))
            .await?;
        ensure!(
            applied.inserted.get("qbit_prism_jobs") == Some(&1),
            "{applied:?}"
        );
        ensure!(held_whole(&pair.b.pool, &next).await?);
        ensure!(
            pair.b.peer_sync_cursor(PREPARED).await?
                == retried.highest.map(|highest| (highest, None))
        );
        Ok(())
    })
    .await
}

/// Save `count` prepared jobs on one template and one balance snapshot, in
/// one transaction, as `count` publications of the same work would.
async fn prepare_many(ledger: &Ledger, seed: &str, count: usize) -> Result<()> {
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
    sqlx::query("INSERT INTO qbit_prism_jobs(job_id,instance_id,parent_hash,payout_revision,payload,expires_at,window_anchor_ms,window_prior_balances_sha256,template_sha256) \
                 SELECT format('prepared:%s:%s:%s',$1,$2,i),$1,$3,0,'{\"compact\":true}'::jsonb,clock_timestamp()+interval '1 hour',1000,$4,$5 FROM generate_series(1,$6) i")
        .bind(&ledger.instance_id).bind(hex(seed)).bind(hex(&format!("parent {seed}")))
        .bind(&balances).bind(&template).bind(i32::try_from(count)?).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

/// How many of A's prepared jobs B holds, and how many of those with both
/// their blobs (D-19).
async fn held_of_a(pool: &PgPool) -> Result<(i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT count(*),count(*) FILTER (WHERE EXISTS(SELECT 1 FROM qbit_prism_templates t WHERE t.template_sha256=j.template_sha256) \
         AND EXISTS(SELECT 1 FROM qbit_prism_balance_snapshots b WHERE b.prior_balances_digest=j.window_prior_balances_sha256)) \
         FROM qbit_prism_jobs j WHERE j.origin_node=0 AND j.job_id LIKE 'prepared:%'",
    )
    .fetch_one(pool)
    .await?)
}

/// #785: a pull larger than one chunk applies in fenced transactions of at
/// most `PREPARED_CHUNK_ROWS` jobs, each committed with the blobs its jobs
/// name and the cursor through its last job, so the fence is let go between
/// them. A chunk that fails, cancelled here at its cursor advance with its
/// rows written, applies nothing and leaves the chunks before it and the
/// cursor past them; a cancelled wait for the fence leaves them too. Read
/// again from the cursor, the pull applies whole, and applying the first
/// read again changes nothing. A blob held here with other bytes is one
/// conflict however many chunks name it, and refuses every one of them.
#[tokio::test]
async fn a_large_pull_applies_in_fenced_chunks_and_resumes_after_a_failed_one() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let total = 2 * PREPARED_CHUNK_ROWS + PREPARED_CHUNK_ROWS / 2;
        prepare_many(&pair.a, "chunked", total).await?;
        let batch = prepared_of_a(pair, 0, 5000).await?;
        ensure!(batch.count == total, "{}", batch.count);
        let seqs = batch
            .jobs
            .as_array()
            .context("jobs")?
            .iter()
            .map(|job| job["sync_seq"].as_i64())
            .collect::<Option<Vec<i64>>>()
            .context("a job without sync_seq")?;
        let (first, second) = (seqs[PREPARED_CHUNK_ROWS - 1], seqs[2 * PREPARED_CHUNK_ROWS - 1]);
        let chunk = PREPARED_CHUNK_ROWS as i64;
        // The second chunk waits at its cursor advance, its rows written.
        gate_on(
            &pair.b.pool,
            &format!("BEFORE INSERT ON qbit_prism_peer_sync_cursors FOR EACH ROW WHEN (NEW.scanned_through={second})"),
        )
        .await?;
        let mut gate = pair.b.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(BLOB_GATE).execute(&mut *gate).await?;
        let gate_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *gate).await?;
        let pull = apply(&pair.b, &batch);
        let pull_pid = blocked_by(&pair.b.pool, gate_pid, "INSERT INTO qbit_prism_peer_sync_cursors").await?;
        ensure!(held_of_a(&pair.b.pool).await? == (chunk, chunk), "the first chunk is not committed whole");
        ensure!(pair.b.peer_sync_cursor(PREPARED).await? == Some((first, None)));
        sqlx::query("SELECT pg_cancel_backend($1)").bind(pull_pid).execute(&pair.b.pool).await?;
        ensure!(pull.await?.is_err(), "the cancelled pull succeeded");
        gate.rollback().await?;
        sqlx::raw_sql("DROP TRIGGER blob_gate ON qbit_prism_peer_sync_cursors").execute(&pair.b.pool).await?;
        ensure!(held_of_a(&pair.b.pool).await? == (chunk, chunk), "the failed chunk left rows");
        ensure!(pair.b.peer_sync_cursor(PREPARED).await? == Some((first, None)));

        // A cancelled wait for the fence, behind an authority writer.
        let rest = prepared_of_a(pair, first, 5000).await?;
        ensure!(rest.count == total - PREPARED_CHUNK_ROWS, "{}", rest.count);
        let mut authority = pair.b.pool.begin().await?;
        sqlx::query("SELECT singleton FROM qbit_prism_cluster WHERE singleton FOR UPDATE").execute(&mut *authority).await?;
        let authority_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *authority).await?;
        let pull = apply(&pair.b, &rest);
        let pull_pid = blocked_by(&pair.b.pool, authority_pid, "SELECT singleton FROM qbit_prism_cluster").await?;
        sqlx::query("SELECT pg_cancel_backend($1)").bind(pull_pid).execute(&pair.b.pool).await?;
        ensure!(pull.await?.is_err(), "the cancelled pull succeeded");
        authority.rollback().await?;
        ensure!(held_of_a(&pair.b.pool).await? == (chunk, chunk));
        ensure!(pair.b.peer_sync_cursor(PREPARED).await? == Some((first, None)));

        // Whole from the cursor, and the first read again changes nothing.
        let applied = pair.b.apply_prepared(&rest, NodeIndex::A, Some(PREPARED)).await?;
        ensure!(
            applied.inserted == BTreeMap::from([("qbit_prism_jobs", rest.count as u64)]) && applied.conflicts.is_empty(),
            "{applied:?}"
        );
        let all = total as i64;
        ensure!(held_of_a(&pair.b.pool).await? == (all, all));
        ensure!(pair.b.peer_sync_cursor(PREPARED).await? == batch.highest.map(|highest| (highest, None)));
        let again = pair.b.apply_prepared(&batch, NodeIndex::A, Some(PREPARED)).await?;
        ensure!(again == Applied::default(), "{again:?}");

        // One blob conflict over two chunks: recorded once, both refused.
        prepare_many(&pair.a, "conflicted", PREPARED_CHUNK_ROWS + 1).await?;
        sqlx::query("INSERT INTO qbit_prism_templates(template_sha256,template_bytes) VALUES($1,'other bytes')")
            .bind(hex("template conflicted")).execute(&pair.b.pool).await?;
        let conflicted = prepared_of_a(pair, batch.highest.unwrap_or_default(), 5000).await?;
        ensure!(conflicted.count == PREPARED_CHUNK_ROWS + 1, "{}", conflicted.count);
        let applied = pair.b.apply_prepared(&conflicted, NodeIndex::A, Some(PREPARED)).await?;
        ensure!(
            applied.conflicts == BTreeMap::from([("qbit_prism_templates", 1)])
                && applied.inserted.get("qbit_prism_jobs") == Some(&(conflicted.count as u64)),
            "{applied:?}"
        );
        let seen: i64 = sqlx::query_scalar("SELECT seen_count FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_prism_templates'")
            .fetch_one(&pair.b.pool).await?;
        ensure!(seen == 1, "the conflict was recorded {seen} times");
        ensure!(
            pair.b.peer_sync_cursor(PREPARED).await? == conflicted.highest.map(|highest| (highest, Some(highest))),
            "{:?}",
            pair.b.peer_sync_cursor(PREPARED).await?
        );
        Ok(())
    })
    .await
}

/// #785: own-log recovery applies, and so fences, only a batch of its own
/// prepared jobs that is missing here or held otherwise. One held here as the
/// peer holds it, blobs too, is not applied at all. A blob lost here is put
/// back, and a blob or job held with other content is still a conflict that
/// stops recovery (D-17).
#[tokio::test]
async fn recovery_applies_only_own_prepared_jobs_missing_or_held_otherwise() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let job = prepare(&pair.a, "recovered alike").await?;
        let held = format!("SELECT count(*) FROM qbit_prism_jobs WHERE job_id='{job}'");
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| Ok(count(&pair.b.pool, &held).await? == 1)).await?;
        // Any apply of A's own batch would insert into A's jobs.
        sqlx::raw_sql(
            "CREATE FUNCTION refuse_job_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'recovery applied own prepared jobs held alike'; END $$; \
             CREATE TRIGGER refuse_job_insert BEFORE INSERT ON qbit_prism_jobs FOR EACH ROW \
             EXECUTE FUNCTION refuse_job_insert();",
        )
        .execute(&pair.a.pool)
        .await?;
        let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut restarted, async |report| Ok(report.own_log_caught_up)).await?;
        sqlx::raw_sql("DROP TRIGGER refuse_job_insert ON qbit_prism_jobs")
            .execute(&pair.a.pool)
            .await?;
        // A lost its own template: recovery puts it back from the peer.
        let template = hex("template recovered alike");
        let templates =
            format!("SELECT count(*) FROM qbit_prism_templates WHERE template_sha256='{template}'");
        sqlx::query("DELETE FROM qbit_prism_templates WHERE template_sha256=$1")
            .bind(&template)
            .execute(&pair.a.pool)
            .await?;
        let (mut repaired, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        pass_until(&mut repaired, async |report| Ok(report.own_log_caught_up)).await?;
        ensure!(count(&pair.a.pool, &templates).await? == 1, "recovery left a lost own blob lost");
        // A holds its own balances with other bytes: a conflict that stops
        // recovery. Without them, recovery then puts them back.
        let balances = hex("balances recovered alike");
        sqlx::query("DELETE FROM qbit_prism_balance_snapshots WHERE prior_balances_digest=$1")
            .bind(&balances)
            .execute(&pair.a.pool)
            .await?;
        sqlx::query("INSERT INTO qbit_prism_balance_snapshots(prior_balances_digest,balances) VALUES($1,'other bytes')")
            .bind(&balances)
            .execute(&pair.a.pool)
            .await?;
        let (mut unlike, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let error = unlike
            .pass()
            .await
            .err()
            .context("recovery passed over own balances held with other bytes")?;
        ensure!(format!("{error:#}").contains("has diverged"), "{error:#}");
        ensure!(
            count(&pair.a.pool, &format!("SELECT count(*) FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_prism_balance_snapshots' AND row_key='{balances}'")).await? == 1
        );
        sqlx::query("DELETE FROM qbit_prism_balance_snapshots WHERE prior_balances_digest=$1")
            .bind(&balances)
            .execute(&pair.a.pool)
            .await?;
        // A's own job now differs from the peer's copy of it.
        sqlx::query("UPDATE qbit_prism_jobs SET parent_hash=$2 WHERE job_id=$1")
            .bind(&job)
            .bind(hex("another parent"))
            .execute(&pair.a.pool)
            .await?;
        let (mut diverged, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let error = diverged
            .pass()
            .await
            .err()
            .context("recovery passed over a diverged own prepared job")?;
        ensure!(format!("{error:#}").contains("has diverged"), "{error:#}");
        ensure!(
            count(&pair.a.pool, &format!("SELECT count(*) FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_prism_jobs' AND row_key='{job}'")).await? == 1
        );
        Ok(())
    })
    .await
}

/// The first and last of `ledger`'s own prepared jobs, in `sync_seq` order.
async fn first_and_last_prepared(ledger: &Ledger) -> Result<(String, String)> {
    let first = "SELECT job_id FROM qbit_prism_jobs WHERE job_id LIKE 'prepared:%' ORDER BY sync_seq LIMIT 1";
    Ok((
        sqlx::query_scalar(first).fetch_one(&ledger.pool).await?,
        sqlx::query_scalar(&first.replace("sync_seq", "sync_seq DESC"))
            .fetch_one(&ledger.pool)
            .await?,
    ))
}

/// #785: a pull that stops at a failed chunk counts and keeps what it
/// committed before it. The first chunk records a conflict, the second is
/// clean, the third fails: the pass counts the first two chunks' rows and
/// the conflict, in its report and the metrics, the stream lags by the
/// third chunk alone, and the cursor stands past the second, refused only
/// through the first. The next pass applies the rest.
#[tokio::test]
async fn a_pull_that_fails_partway_counts_and_keeps_the_chunks_before_it() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let total = 2 * PREPARED_CHUNK_ROWS + PREPARED_CHUNK_ROWS / 2;
        prepare_many(&pair.a, "partway", total).await?;
        let batch = prepared_of_a(pair, 0, 5000).await?;
        ensure!(batch.count == total, "{}", batch.count);
        let jobs = batch.jobs.as_array().context("jobs")?;
        let seq = |index: usize| jobs[index]["sync_seq"].as_i64().context("sync_seq");
        let (first, second, last) = (
            seq(PREPARED_CHUNK_ROWS - 1)?,
            seq(2 * PREPARED_CHUNK_ROWS - 1)?,
            seq(total - 1)?,
        );
        // B holds the first chunk's first job with other content.
        let (instance, parent): (String, String) = sqlx::query_as(
            "SELECT instance_id,parent_hash FROM qbit_prism_jobs WHERE job_id=$1",
        )
        .bind(jobs[0]["job_id"].as_str().context("job_id")?)
        .fetch_one(&pair.a.pool)
        .await?;
        sqlx::query("INSERT INTO qbit_prism_jobs(job_id,instance_id,parent_hash,payout_revision,payload,expires_at) VALUES($1,$2,$3,0,'{}'::jsonb,clock_timestamp()+interval '1 hour')")
            .bind(jobs[0]["job_id"].as_str().context("job_id")?)
            .bind(&instance)
            .bind(&parent)
            .execute(&pair.b.pool)
            .await?;
        // The third chunk fails at its cursor advance.
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION fail_last_chunk() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'the last chunk fails'; END $$; \
             CREATE TRIGGER fail_last_chunk BEFORE INSERT ON qbit_prism_peer_sync_cursors FOR EACH ROW \
             WHEN (NEW.stream='prepared' AND NEW.scanned_through={last}) EXECUTE FUNCTION fail_last_chunk();"
        ))
        .execute(&pair.b.pool)
        .await?;
        let (mut on_b, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let report = pass_until(&mut on_b, async |report| {
            Ok(report.failed_streams.contains(&PREPARED))
        })
        .await?;
        let committed = (2 * PREPARED_CHUNK_ROWS - 1) as u64;
        ensure!(
            report.applied.inserted.get("qbit_prism_jobs") == Some(&committed)
                && report.applied.conflicts == BTreeMap::from([("qbit_prism_jobs", 1)]),
            "the pass did not count the chunks it committed: {:?}",
            report.applied
        );
        let scrape = metrics.render();
        for line in [
            format!("qbit_prism_peer_sync_rows_total{{table=\"qbit_prism_jobs\"}} {committed}"),
            "qbit_prism_peer_sync_conflicts_total{table=\"qbit_prism_jobs\"} 1".to_owned(),
            format!(
                "qbit_prism_peer_sync_lag_rows{{stream=\"prepared\"}} {}",
                total - 2 * PREPARED_CHUNK_ROWS
            ),
        ] {
            ensure!(scrape.contains(&line), "{line} missing from {scrape}");
        }
        // Past the second chunk, refused through the first alone.
        ensure!(
            pair.b.peer_sync_cursor(PREPARED).await? == Some((second, Some(first))),
            "{:?}",
            pair.b.peer_sync_cursor(PREPARED).await?
        );
        sqlx::raw_sql("DROP TRIGGER fail_last_chunk ON qbit_prism_peer_sync_cursors")
            .execute(&pair.b.pool)
            .await?;
        let rest = pass_until(&mut on_b, async |report| {
            Ok(report.applied.inserted.contains_key("qbit_prism_jobs"))
        })
        .await?;
        ensure!(
            rest.applied.inserted.get("qbit_prism_jobs")
                == Some(&((total - 2 * PREPARED_CHUNK_ROWS) as u64))
                && rest.failed_streams.is_empty(),
            "{rest:?}"
        );
        // All of A's jobs but the refused one, which stays B's own row.
        let held = total as i64 - 1;
        ensure!(held_of_a(&pair.b.pool).await? == (held, held));
        Ok(())
    })
    .await
}

/// #785: own-log recovery that stops at a failed chunk still meets a
/// conflict a chunk before it committed: the own log has diverged, and the
/// pass says so rather than reporting the later failure alone (D-17).
#[tokio::test]
async fn recovery_stopped_partway_still_meets_a_conflict_it_committed() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        let total = PREPARED_CHUNK_ROWS + PREPARED_CHUNK_ROWS / 2;
        prepare_many(&pair.a, "own partway", total).await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| Ok(held_of_a(&pair.b.pool).await?.0 == total as i64))
            .await?;
        // On A: the first chunk's first job diverges, the second chunk's last
        // is missing, and putting it back fails.
        let (first, last) = first_and_last_prepared(&pair.a).await?;
        sqlx::query("UPDATE qbit_prism_jobs SET parent_hash=$2 WHERE job_id=$1")
            .bind(&first)
            .bind(hex("another parent"))
            .execute(&pair.a.pool)
            .await?;
        sqlx::query("DELETE FROM qbit_prism_jobs WHERE job_id=$1")
            .bind(&last)
            .execute(&pair.a.pool)
            .await?;
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION fail_put_back() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'putting the missing job back fails'; END $$; \
             CREATE TRIGGER fail_put_back BEFORE INSERT ON qbit_prism_jobs FOR EACH ROW \
             WHEN (NEW.job_id='{last}') EXECUTE FUNCTION fail_put_back();"
        ))
        .execute(&pair.a.pool)
        .await?;
        let (mut restarted, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
        let error = restarted
            .pass()
            .await
            .err()
            .context("recovery passed with a failed chunk")?;
        ensure!(format!("{error:#}").contains("has diverged"), "{error:#}");
        ensure!(
            count(&pair.a.pool, &format!("SELECT count(*) FROM qbit_prism_peer_sync_conflicts WHERE source_table='qbit_prism_jobs' AND row_key='{first}'")).await? == 1
        );
        Ok(())
    })
    .await
}

/// The streams of the lag gauges.
const LAG_STREAMS: [&str; 4] = ["shares", "blocks", "prepared", "roles"];

/// The sample line of `series` in a scrape; a scrape without it is an error,
/// never a zero.
fn sample_line<'a>(scrape: &'a str, series: &str) -> Result<&'a str> {
    scrape
        .lines()
        .find(|line| {
            line.strip_prefix(series)
                .is_some_and(|rest| rest.starts_with(' '))
        })
        .with_context(|| format!("no sample of {series} in {scrape}"))
}

fn sample_value(scrape: &str, series: &str) -> Result<f64> {
    let line = sample_line(scrape, series)?;
    line.rsplit(' ')
        .next()
        .and_then(|value| value.parse().ok())
        .with_context(|| format!("no value in {line}"))
}

/// What a scrape says of the peer sync's lag: each stream's
/// `(lag_rows, lag_seconds)` in [`LAG_STREAMS`]' order, and whether the peer
/// was reachable. `when` labels the sample lines it prints, which a run with
/// `--nocapture` shows.
fn lag_reading(scrape: &str, when: &str) -> Result<(Vec<(f64, f64)>, bool)> {
    let mut streams = Vec::new();
    for stream in LAG_STREAMS {
        let rows = format!("qbit_prism_peer_sync_lag_rows{{stream=\"{stream}\"}}");
        let seconds = format!("qbit_prism_peer_sync_lag_seconds{{stream=\"{stream}\"}}");
        println!(
            "[peer-sync lag] {when}: {} | {}",
            sample_line(scrape, &seconds)?,
            sample_line(scrape, &rows)?
        );
        streams.push((
            sample_value(scrape, &rows)?,
            sample_value(scrape, &seconds)?,
        ));
    }
    let reachable = "qbit_prism_peer_sync_peer_reachable";
    println!(
        "[peer-sync lag] {when}: {}",
        sample_line(scrape, reachable)?
    );
    Ok((streams, sample_value(scrape, reachable)? == 1.0))
}

/// Close `url`'s database to new connections and end every session on it,
/// waiting until none is left: a sync's pooled connection to it is dead by
/// then, so no pass can still read it.
async fn cut_database_off(admin: &PgPool, url: &str) -> Result<()> {
    let database = database_of(url)?;
    sqlx::query(&format!(
        "ALTER DATABASE {database} ALLOW_CONNECTIONS false"
    ))
    .execute(admin)
    .await?;
    for _ in 0..200 {
        let left: i64 = sqlx::query_scalar(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
             WHERE datname=$1 AND pid<>pg_backend_pid()",
        )
        .bind(&database)
        .fetch_one(admin)
        .await?;
        if left == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    anyhow::bail!("sessions on {database} outlived pg_terminate_backend")
}

/// #975: the lag of a stream that was caught up when the peer went away
/// keeps growing for as long as the peer cannot be reached. Its `lag_rows`
/// stays the last reading, 0, beside `peer_reachable` 0, and its
/// `lag_seconds` is the time since the pass that last found it caught up,
/// not zero and not the time since start; when the peer answers again and
/// the stream is still caught up, it reads 0 again.
#[tokio::test]
async fn the_lag_grows_while_the_peer_is_unreachable() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["lag-1", "lag-2"]).await?;
        let (mut on_b, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 2)
        })
        .await?;
        // The sync has run for a while when its streams are last found
        // caught up, so the time since start lies above the bounds below.
        tokio::time::sleep(Duration::from_millis(400)).await;
        let before_last_pass = std::time::Instant::now();
        let report = on_b.pass().await?;
        let after_last_pass = std::time::Instant::now();
        ensure!(
            report.reached_peer && report.refused.is_none() && report.failed_streams.is_empty(),
            "{report:?}"
        );
        let (before, reachable) = lag_reading(&metrics.render(), "before the outage")?;
        ensure!(
            reachable && before.iter().all(|lag| *lag == (0.0, 0.0)),
            "{before:?}"
        );

        cut_database_off(&pair.b.pool, &pair.a_url).await?;
        let outage = async {
            let mut readings: Vec<Vec<(f64, f64)>> = Vec::new();
            while readings.len() < 2 {
                // Every stream was last caught up inside the last pass that
                // read the peer, so its lag lies between these two.
                let at_least = after_last_pass.elapsed().as_secs_f64();
                if let Ok(report) = on_b.pass().await {
                    ensure!(!report.reached_peer, "the peer answered: {report:?}");
                }
                let at_most = before_last_pass.elapsed().as_secs_f64();
                let when = format!("during the outage, reading {}", readings.len() + 1);
                let (streams, reachable) = lag_reading(&metrics.render(), &when)?;
                ensure!(!reachable, "the peer reads reachable during the outage");
                for (stream, (rows, seconds)) in LAG_STREAMS.iter().zip(&streams) {
                    ensure!(
                        *rows == 0.0,
                        "{stream}: the last reading was 0 rows, not {rows}"
                    );
                    ensure!(
                        (at_least..=at_most).contains(seconds),
                        "{stream}: {seconds} s is not the time since it was last caught up \
                         ({at_least} to {at_most} s)"
                    );
                }
                readings.push(streams);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // The second pass published at least that 50 ms after the first.
            for (stream, (first, second)) in
                LAG_STREAMS.iter().zip(readings[0].iter().zip(&readings[1]))
            {
                ensure!(
                    second.1 >= first.1 + 0.04,
                    "{stream}: the lag did not grow with the outage: {} s then {} s",
                    first.1,
                    second.1
                );
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        sqlx::query(&format!(
            "ALTER DATABASE {} ALLOW_CONNECTIONS true",
            database_of(&pair.a_url)?
        ))
        .execute(&pair.b.pool)
        .await?;
        outage?;
        // The peer is back and nothing was written meanwhile: caught up, a
        // real zero again.
        let report = on_b.pass().await?;
        ensure!(
            report.reached_peer && report.refused.is_none() && report.failed_streams.is_empty(),
            "{report:?}"
        );
        let (after, reachable) = lag_reading(&metrics.render(), "after the peer returned")?;
        ensure!(
            reachable && after.iter().all(|lag| *lag == (0.0, 0.0)),
            "{after:?}"
        );
        Ok(())
    })
    .await
}

/// A zero lag is a measurement, and stays one: a stream that is behind on a
/// pass that read the peer reports the rows left and a lag above zero, and
/// once a pass has read it to its end with nothing left, it reports exactly
/// 0 seconds, on that pass and on every later pass that reads the peer and
/// finds it so, however long the sync has run.
#[tokio::test]
async fn a_caught_up_stream_reports_no_lag() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["zero-1", "zero-2", "zero-3"]).await?;
        // One share a pass: the first pass leaves two on the peer.
        let (mut on_b, metrics) = sync_in_batches(&pair.b, NodeIndex::B, &pair.a_url, 1);
        let report = on_b.pass().await?;
        ensure!(report.reached_peer && report.more, "{report:?}");
        let (behind, reachable) = lag_reading(&metrics.render(), "behind")?;
        ensure!(
            reachable && behind[0].0 == 2.0 && behind[0].1 > 0.0,
            "{behind:?}"
        );
        pass_until(&mut on_b, async |report| {
            Ok(!report.more && shares_of(&pair.b.pool, 0).await?.len() == 3)
        })
        .await?;
        for pass in 1..=3 {
            let (streams, reachable) =
                lag_reading(&metrics.render(), &format!("caught up, pass {pass}"))?;
            ensure!(
                reachable && streams.iter().all(|lag| *lag == (0.0, 0.0)),
                "pass {pass}: {streams:?}"
            );
            tokio::time::sleep(Duration::from_millis(40)).await;
            let report = on_b.pass().await?;
            ensure!(
                report.reached_peer && report.refused.is_none() && report.failed_streams.is_empty(),
                "{report:?}"
            );
        }
        Ok(())
    })
    .await
}

/// A pass that reaches the peer and refuses it reads no stream, so a stream
/// that was caught up before does not report a zero lag from it: the lag
/// grows for as long as the refusal lasts, beside `peer_reachable` 1 and the
/// refusal's reason, and is 0 again on the pass that syncs.
#[tokio::test]
async fn the_lag_grows_while_the_peer_is_refused() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["refused-lag"]).await?;
        let (mut on_b, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 1)
        })
        .await?;
        let report = on_b.pass().await?;
        ensure!(
            report.reached_peer && report.refused.is_none(),
            "{report:?}"
        );
        let (before, _) = lag_reading(&metrics.render(), "before the refusal")?;
        ensure!(before.iter().all(|lag| *lag == (0.0, 0.0)), "{before:?}");
        // The peer turns up on another cluster fingerprint.
        let fingerprint: Option<String> =
            sqlx::query_scalar("SELECT config_fingerprint FROM qbit_prism_cluster WHERE singleton")
                .fetch_one(&pair.a.pool)
                .await?;
        sqlx::query("UPDATE qbit_prism_cluster SET config_fingerprint='other' WHERE singleton")
            .execute(&pair.a.pool)
            .await?;
        // Each refused pass publishes at least 50 ms after the pass before
        // it: the lag is at least 40 ms above the last one read.
        let mut last = 0.0;
        for pass in 1..=2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let report = on_b.pass().await?;
            ensure!(
                report.reached_peer && report.refused == Some(Refusal::Fingerprint),
                "{report:?}"
            );
            let scrape = metrics.render();
            let (streams, reachable) = lag_reading(&scrape, &format!("refused, pass {pass}"))?;
            ensure!(
                reachable
                    && sample_value(
                        &scrape,
                        "qbit_prism_peer_sync_refused{reason=\"fingerprint\"}"
                    )? == 1.0,
                "{scrape}"
            );
            for (stream, (rows, seconds)) in LAG_STREAMS.iter().zip(&streams) {
                ensure!(
                    *rows == 0.0 && *seconds >= last + 0.04,
                    "{stream}: {rows} rows, {seconds} s after {last} s"
                );
            }
            last = streams.iter().map(|lag| lag.1).fold(f64::MAX, f64::min);
        }
        sqlx::query("UPDATE qbit_prism_cluster SET config_fingerprint=$1 WHERE singleton")
            .bind(fingerprint)
            .execute(&pair.a.pool)
            .await?;
        let report = on_b.pass().await?;
        ensure!(
            report.reached_peer && report.refused.is_none(),
            "{report:?}"
        );
        let (after, _) = lag_reading(&metrics.render(), "after the refusal")?;
        ensure!(after.iter().all(|lag| *lag == (0.0, 0.0)), "{after:?}");
        Ok(())
    })
    .await
}

/// Node A's landed blocks and prepared jobs in `pool`'s database.
async fn blocks_and_prepared_of_a(pool: &PgPool) -> Result<(i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT (SELECT count(*) FROM qbit_pool_blocks WHERE origin_node=0),\
         (SELECT count(*) FROM qbit_prism_jobs WHERE origin_node=0 AND job_id LIKE 'prepared:%')",
    )
    .fetch_one(pool)
    .await?)
}

/// Landed blocks and prepared jobs are read only up to a mark taken at the
/// peer's sync barrier. Node B is caught up with node A; then node A lands a
/// block and prepares a job node B lacks, and one of its writers holds the
/// barrier mid-transaction. Passes reach the peer and read its shares, yet
/// cannot read the two streams whole, and node B goes on lacking both rows.
/// Their lag is not a zero then, and is not reset: it keeps growing from
/// when the two were last caught up, beside a shares lag of 0. A sync that
/// starts under the held barrier reports them behind since its start. Once
/// the barrier is free both are pulled and read 0 again.
///
/// With `outage`, node B loses the peer first, and so the mark: its passes
/// under the held barrier read neither stream. Without, they read both up
/// to the mark of the last pass that took the barrier, which the new rows
/// lie above.
async fn lag_behind_a_held_sync_barrier(pair: &Pair, outage: bool) -> Result<()> {
    append(&pair.a, &["barrier-1", "barrier-2", "barrier-3"]).await?;
    land(&pair.a, "before", 100).await?;
    prepare(&pair.a, "before").await?;
    let (mut on_b, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
    pass_until(&mut on_b, async |_| {
        Ok(blocks_and_prepared_of_a(&pair.b.pool).await? == (1, 1))
    })
    .await?;
    // The sync has run for a while when its streams are last found caught
    // up, so the time since start lies above the bounds below.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let before_last_pass = std::time::Instant::now();
    let report = on_b.pass().await?;
    let after_last_pass = std::time::Instant::now();
    ensure!(
        report.reached_peer && report.refused.is_none() && report.failed_streams.is_empty(),
        "{report:?}"
    );
    let (before, _) = lag_reading(&metrics.render(), "before the barrier is held")?;
    ensure!(before.iter().all(|lag| *lag == (0.0, 0.0)), "{before:?}");

    if outage {
        // The pass that finds the peer gone closes the path, and the mark
        // read on it goes with it.
        cut_database_off(&pair.b.pool, &pair.a_url).await?;
        let gone = on_b.pass().await;
        sqlx::query(&format!(
            "ALTER DATABASE {} ALLOW_CONNECTIONS true",
            database_of(&pair.a_url)?
        ))
        .execute(&pair.b.pool)
        .await?;
        ensure!(
            gone.as_ref().is_ok_and(|report| !report.reached_peer),
            "{gone:?}"
        );
    }
    // The peer has landed a block and prepared a job this node lacks, and
    // one of its writers is mid-transaction, a sync_seq drawn: the barrier
    // is held.
    land(&pair.a, "during", 101).await?;
    prepare(&pair.a, "during").await?;
    let mut writer = pair.a.pool.begin().await?;
    sqlx::query("SELECT qbit_prism_next_sync_seq()")
        .execute(&mut *writer)
        .await?;
    let held = async {
        let mut readings: Vec<Vec<(f64, f64)>> = Vec::new();
        while readings.len() < 2 {
            // Both streams were last caught up inside the last pass before
            // the barrier was held, so their lag lies between these two.
            let at_least = after_last_pass.elapsed().as_secs_f64();
            let report = on_b.pass().await?;
            let at_most = before_last_pass.elapsed().as_secs_f64();
            ensure!(
                report.reached_peer && report.refused.is_none() && report.failed_streams.is_empty(),
                "{report:?}"
            );
            ensure!(
                blocks_and_prepared_of_a(&pair.b.pool).await? == (1, 1),
                "a row above the last mark was read past a held barrier"
            );
            let when = format!("barrier held, pass {}", readings.len() + 1);
            let (streams, reachable) = lag_reading(&metrics.render(), &when)?;
            ensure!(reachable, "the peer answered and reads unreachable");
            // Shares and the journal need no barrier: read, caught up.
            ensure!(
                streams[0] == (0.0, 0.0) && streams[3] == (0.0, 0.0),
                "{streams:?}"
            );
            for stream in [1, 2] {
                let (rows, seconds) = streams[stream];
                ensure!(
                    rows == 0.0 && (at_least..=at_most).contains(&seconds),
                    "{}: {rows} rows, and {seconds} s is not the time since it was last caught \
                     up ({at_least} to {at_most} s)",
                    LAG_STREAMS[stream]
                );
            }
            readings.push(streams);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The second pass published at least that 50 ms after the first.
        for stream in [1, 2] {
            ensure!(
                readings[1][stream].1 >= readings[0][stream].1 + 0.04,
                "{}: the lag did not grow behind the barrier: {readings:?}",
                LAG_STREAMS[stream]
            );
        }
        // A sync that starts now has never read either stream: behind since
        // its start, not caught up.
        let (mut started, metrics) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        let report = started.pass().await?;
        ensure!(
            report.reached_peer && report.refused.is_none(),
            "{report:?}"
        );
        let (streams, _) = lag_reading(&metrics.render(), "barrier held, a new sync")?;
        ensure!(
            streams[0] == (0.0, 0.0) && streams[1].1 > 0.0 && streams[2].1 > 0.0,
            "{streams:?}"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    writer.rollback().await?;
    held?;
    // The barrier is free: both streams are read whole, pulled, caught up.
    pass_until(&mut on_b, async |_| {
        Ok(blocks_and_prepared_of_a(&pair.b.pool).await? == (2, 2))
    })
    .await?;
    let report = on_b.pass().await?;
    ensure!(
        report.reached_peer && report.refused.is_none() && report.failed_streams.is_empty(),
        "{report:?}"
    );
    let (after, _) = lag_reading(&metrics.render(), "barrier free")?;
    ensure!(after.iter().all(|lag| *lag == (0.0, 0.0)), "{after:?}");
    Ok(())
}

/// After an outage, a pass that meets the sync barrier held has no mark and
/// reads neither landed blocks nor prepared jobs: their lag keeps growing,
/// unreset ([`lag_behind_a_held_sync_barrier`]).
#[tokio::test]
async fn a_held_sync_barrier_with_no_mark_leaves_the_block_and_prepared_lag_growing() -> Result<()>
{
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        lag_behind_a_held_sync_barrier(pair, true).await
    })
    .await
}

/// A pass that meets the sync barrier held reads landed blocks and prepared
/// jobs only up to the mark of an earlier pass, and the rows the peer has
/// committed since lie above it: finding nothing left below that mark is no
/// zero lag ([`lag_behind_a_held_sync_barrier`]).
#[tokio::test]
async fn a_held_sync_barrier_with_an_old_mark_leaves_the_block_and_prepared_lag_growing(
) -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        lag_behind_a_held_sync_barrier(pair, false).await
    })
    .await
}

/// The cursor rows of the two `sync_seq` streams in `pool`'s database,
/// whole, their write time included.
async fn sync_seq_cursor_rows(pool: &PgPool) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(c) FROM qbit_prism_peer_sync_cursors c \
         WHERE stream IN ('blocks','prepared') ORDER BY stream",
    )
    .fetch_all(pool)
    .await?)
}

/// A sync mark is one server's answer, and the pool replaces a connection
/// that died with no error for the pass to see: the new one may have
/// reached a peer restored or failed over behind the same URL, whose
/// sequence can stand below the old mark. So a mark does not outlive the
/// session that read it. Under a held barrier, a pass the session that read
/// the mark answers reads both streams up to it and settles their cursors
/// there; once that session is ended and another answers, the pass reads
/// neither and writes neither cursor.
#[tokio::test]
async fn a_sync_mark_never_outlives_the_connection_it_was_read_on() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["mark-1", "mark-2", "mark-3"]).await?;
        land(&pair.a, "marked", 100).await?;
        prepare(&pair.a, "marked").await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(blocks_and_prepared_of_a(&pair.b.pool).await? == (1, 1))
        })
        .await?;
        // A writer holds the barrier from here on.
        let mut writer = pair.a.pool.begin().await?;
        sqlx::query("SELECT qbit_prism_next_sync_seq()")
            .execute(&mut *writer)
            .await?;
        let held = async {
            // The control: answered by the session that read the mark, a
            // pass reads up to it, which settles both cursors again.
            let cursors = sync_seq_cursor_rows(&pair.b.pool).await?;
            ensure!(cursors.len() == 2, "{cursors:?}");
            let report = on_b.pass().await?;
            ensure!(
                report.reached_peer && report.refused.is_none(),
                "{report:?}"
            );
            let settled = sync_seq_cursor_rows(&pair.b.pool).await?;
            ensure!(
                settled != cursors,
                "a pass that holds a mark did not read up to it"
            );
            // The sync's session is ended on the peer, whose database stays
            // open: the pool finds its connection dead at the next pass and
            // opens another without a word.
            let database = database_of(&pair.a_url)?;
            for attempt in 0.. {
                let left: i64 = sqlx::query_scalar(
                    "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                     WHERE datname=$1 AND application_name='qbit-prism-peer-sync'",
                )
                .bind(&database)
                .fetch_one(&pair.b.pool)
                .await?;
                if left == 0 {
                    break;
                }
                ensure!(
                    attempt < 200,
                    "the sync's session outlived pg_terminate_backend"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            for pass in 1..=2 {
                let report = on_b.pass().await?;
                ensure!(
                    report.reached_peer
                        && report.refused.is_none()
                        && report.failed_streams.is_empty(),
                    "pass {pass} on the new session: {report:?}"
                );
                ensure!(
                    sync_seq_cursor_rows(&pair.b.pool).await? == settled,
                    "pass {pass} read up to a mark another session had read"
                );
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        writer.rollback().await?;
        held?;
        // The barrier is free: the new session reads its own mark.
        land(&pair.a, "after", 101).await?;
        pass_until(&mut on_b, async |_| {
            Ok(blocks_and_prepared_of_a(&pair.b.pool).await? == (2, 1))
        })
        .await?;
        Ok(())
    })
    .await
}

/// The log lines this thread writes while a capture of it is held, for a
/// test that counts the sync's alerts.
#[derive(Clone, Default)]
struct SyncLog(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for SyncLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A capture of one thread's log lines, held until it is dropped.
struct SyncLogCapture {
    _default: tracing::subscriber::DefaultGuard,
    /// A subscriber that listens to nothing; see [`SyncLog::capture`].
    _second: tracing::Dispatch,
}

impl SyncLog {
    /// Capture this thread's log lines until the guard is dropped.
    ///
    /// `tracing` decides once per log line, the first time any thread
    /// reaches it, whether anything listens to it. While exactly one
    /// subscriber is registered in the process it asks only the thread that
    /// got there first, which in another test of this binary is a thread
    /// with no subscriber: the line is then dropped on this thread as well,
    /// for good, and a test that counts it counts none. With two registered
    /// it asks each of them. So the capture registers a second one, which
    /// listens to nothing, and then has every line met so far decided
    /// again.
    fn capture(&self) -> SyncLogCapture {
        let log = self.clone();
        let default = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(move || log.clone())
                .with_ansi(false)
                .finish(),
        );
        let second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        tracing::callsite::rebuild_interest_cache();
        SyncLogCapture {
            _default: default,
            _second: second,
        }
    }

    /// How many of the lines captured so far hold `text`.
    fn lines_with(&self, text: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains(text))
            .count()
    }
}

/// The log line of the alert the rollback gauge stands for.
const ROLLBACK_ALERT: &str = "ALERT: rollback evidence";

/// What a scrape says of a node's wait for the peer: the rollback gauge and
/// the own-log latch. `when` labels the sample lines it prints, which a run
/// with `--nocapture` shows.
fn own_log_wait_reading(scrape: &str, when: &str) -> Result<(f64, f64)> {
    let rollback = "qbit_prism_peer_sync_rollback_evidence";
    let latch = "qbit_prism_peer_sync_own_log_caught_up";
    println!(
        "[rollback gauge] {when}: {} | {}",
        sample_line(scrape, rollback)?,
        sample_line(scrape, latch)?
    );
    Ok((
        sample_value(scrape, rollback)?,
        sample_value(scrape, latch)?,
    ))
}

/// #972: a frontend whose own-log recovery found own rows missing and then
/// lost the peer says so on the rollback gauge, for as long as it waits.
///
/// A is restored from a backup taken on the server and timeline its own log
/// was last verified on (a restore that kept the timeline), and its frontend
/// starts with B reachable. Recovery finds the shares A appended after the
/// backup missing and takes them back; then its read of B's journal loses
/// its connection, and B stays away. With `cleared_by_hand` the operator ran
/// the restore's documented statement first, so recovery has no verification
/// left to forget and logs no alert of its own for the missing rows.
///
/// On the pass whose peer read fails and on every pass while B is away:
/// `qbit_prism_peer_sync_rollback_evidence` reads 1, the latch gauge reads
/// 0, and the status the frontend publishes for readiness, its one input
/// from the sync, never says the own log is caught up. The alert is logged
/// once, not once a pass. When B answers again recovery completes, the
/// latch is set and the gauge reads 0, where it always went back to 0. A
/// restart without the peer after that, on a database with no rollback
/// evidence, sets the latch at once and alerts nothing.
async fn rollback_gauge_once_recovery_found_own_rows_missing(
    raw: &str,
    pair: &Pair,
    cleared_by_hand: bool,
) -> Result<()> {
    append(&pair.a, &["e1", "e2"]).await?;
    let (mut on_a, _) = sync(&pair.a, NodeIndex::A, &pair.b_url);
    pass_until(&mut on_a, async |report| Ok(report.own_log_caught_up)).await?;
    // The backup: A as it is now, its verification included.
    let backup = FixtureDatabase::open(raw, "sync_backup_").await?;
    let result = async {
        pg_copy(&pair.a.pool, &backup).await?;
        // A goes on, and B pulls what it appends.
        append(&pair.a, &["l1", "l2"]).await?;
        let (mut on_b, _) = sync(&pair.b, NodeIndex::B, &pair.a_url);
        pass_until(&mut on_b, async |_| {
            Ok(shares_of(&pair.b.pool, 0).await?.len() == 4)
        })
        .await?;
        // A is restored from the backup: the later shares are gone, and the
        // database shows the evidence of its last verification.
        let restored = Ledger::connect(&backup.url, "node-a".into(), 8, true).await?;
        let evidence = restored.lineage_evidence().await?;
        let verified = async || {
            Ok::<_, anyhow::Error>(
                restored
                    .node_lineage()
                    .await?
                    .and_then(|lineage| lineage.verified)
                    .map(|(evidence, _)| evidence),
            )
        };
        ensure!(shares_of(&restored.pool, 0).await?.len() == 2);
        ensure!(
            verified().await? == Some(evidence),
            "the backup does not show the evidence it was verified on"
        );
        if cleared_by_hand {
            // The statement of "Restoring a node from its own backup", as
            // the ledger operations guide gives it.
            sqlx::raw_sql(
                "UPDATE qbit_prism_node_lineage \
                 SET verified_system_identifier = NULL, verified_timeline = NULL, verified_at = NULL;",
            )
            .execute(&restored.pool)
            .await?;
        }
        let log = SyncLog::default();
        let _capture = log.capture();
        let (mut frontend, metrics) = sync(&restored, NodeIndex::A, &pair.b_url);
        let status = frontend.subscribe();
        // The node waits for the peer, and says so.
        let waits = |when: &str| {
            let (rollback, latch) = own_log_wait_reading(&metrics.render(), when)?;
            ensure!(
                rollback == 1.0,
                "{when}: the rollback gauge reads {rollback} while the node waits for the peer"
            );
            ensure!(
                latch == 0.0 && !status.borrow().own_log_caught_up,
                "{when}: the latch is set (gauge {latch}, status {:?})",
                status.borrow()
            );
            Ok::<_, anyhow::Error>(())
        };

        // B answers, and the session that reads its journal for A's recovery
        // is ended inside that read, which comes after the shares.
        let mut lock = pair.b.pool.begin().await?;
        sqlx::raw_sql("LOCK TABLE qbit_prism_node_roles IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await?;
        let locker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *lock)
            .await?;
        let (cut_short, ended) = tokio::join!(frontend.pass(), async {
            let reader = blocked_by(
                &pair.b.pool,
                locker,
                "SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY r.epoch)",
            )
            .await?;
            sqlx::query("SELECT pg_terminate_backend($1)")
                .bind(reader)
                .execute(&pair.b.pool)
                .await?;
            Ok::<_, anyhow::Error>(())
        });
        lock.rollback().await?;
        ended?;
        ensure!(
            cut_short.is_err(),
            "the recovery read a journal whose session was ended: {cut_short:?}"
        );
        // Recovery had found the own rows missing by then: it took the lost
        // shares back, and no verification is left.
        ensure!(shares_of(&restored.pool, 0).await?.len() == 4);
        ensure!(verified().await?.is_none());
        let missing_alerts = log.lines_with("ALERT: own rows the peer holds are missing here");
        ensure!(
            missing_alerts == usize::from(!cleared_by_hand),
            "{missing_alerts} alerts for the missing own rows"
        );
        waits("the pass whose peer read failed")?;

        // B goes away.
        cut_database_off(&pair.a.pool, &pair.b_url).await?;
        let outage = async {
            for pass in 1..=3 {
                let report = frontend.pass().await?;
                ensure!(
                    !report.reached_peer && !report.own_log_caught_up,
                    "pass {pass} without the peer: {report:?}"
                );
                waits(&format!("pass {pass} without the peer"))?;
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        sqlx::query(&format!(
            "ALTER DATABASE {} ALLOW_CONNECTIONS true",
            database_of(&pair.b_url)?
        ))
        .execute(&pair.a.pool)
        .await?;
        outage?;
        let alerts = log.lines_with(ROLLBACK_ALERT);
        ensure!(alerts == 1, "{alerts} rollback alerts for one wait");

        // B is back: recovery completes, and the gauge goes back to 0 with
        // the latch.
        let report = frontend.pass().await?;
        ensure!(report.reached_peer && report.own_log_caught_up, "{report:?}");
        let confirmed = own_log_wait_reading(&metrics.render(), "the peer confirmed the own log")?;
        ensure!(
            confirmed == (0.0, 1.0) && status.borrow().own_log_caught_up,
            "{confirmed:?} {:?}",
            status.borrow()
        );
        ensure!(verified().await? == Some(evidence));

        // No rollback evidence now: a restart without the peer sets the
        // latch from the database's own evidence and alerts nothing.
        let (mut restarted, metrics) = sync(&restored, NodeIndex::A, &dead_url(&pair.b_url)?);
        let report = restarted.pass().await?;
        ensure!(!report.reached_peer && report.own_log_caught_up, "{report:?}");
        let restart = own_log_wait_reading(&metrics.render(), "a restart without the peer")?;
        ensure!(restart == (0.0, 1.0), "{restart:?}");
        let alerts = log.lines_with(ROLLBACK_ALERT);
        ensure!(
            alerts == 1,
            "{alerts} rollback alerts, one of them with no rollback evidence"
        );
        restored.pool.close().await;
        Ok(())
    }
    .await;
    backup.close(result).await
}

/// The wait after a restore that kept the timeline, which only recovery
/// catches: see [`rollback_gauge_once_recovery_found_own_rows_missing`].
#[tokio::test]
async fn the_rollback_gauge_reads_1_once_recovery_found_own_rows_missing_and_lost_the_peer(
) -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        rollback_gauge_once_recovery_found_own_rows_missing(&raw, pair, false).await
    })
    .await
}

/// The same wait after the documented restore, whose verification the
/// operator cleared by hand before the frontend started.
#[tokio::test]
async fn the_rollback_gauge_reads_1_after_a_restore_cleared_by_hand_once_recovery_lost_the_peer(
) -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        rollback_gauge_once_recovery_found_own_rows_missing(&raw, pair, true).await
    })
    .await
}

/// A start that reaches the peer logs no rollback alert, whatever the
/// database records of its last verification: `ALERT: rollback evidence` is
/// for a node that waits for the peer, and one the peer answers does not
/// wait. Twice, each with rows of the peer's to pull and passes after the
/// latch is set: a node's first start, which has no verification recorded,
/// and a restart on the server its own log was verified on. Every pass
/// leaves the latch set and the rollback gauge at 0, and the alert is never
/// logged; the line recovery logs when it completes shows the capture saw
/// each start.
#[tokio::test]
async fn a_start_that_reaches_the_peer_logs_no_rollback_alert() -> Result<()> {
    let Some(raw) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    pair(&raw, async |pair| {
        append(&pair.a, &["h1", "h2"]).await?;
        append(&pair.b, &["p1"]).await?;
        let verified = async || {
            Ok::<_, anyhow::Error>(
                pair.a
                    .node_lineage()
                    .await?
                    .and_then(|lineage| lineage.verified)
                    .is_some(),
            )
        };
        ensure!(
            !verified().await?,
            "a node that has never started holds a verification"
        );
        let log = SyncLog::default();
        let _capture = log.capture();
        for (starts, start) in ["the first start", "a restart"].into_iter().enumerate() {
            let (mut frontend, metrics) = sync(&pair.a, NodeIndex::A, &pair.b_url);
            let status = frontend.subscribe();
            for pass in 1..=3 {
                let when = format!("{start}, pass {pass}");
                let report = frontend.pass().await?;
                ensure!(
                    report.reached_peer && report.refused.is_none() && report.own_log_caught_up,
                    "{when}: {report:?}"
                );
                let reading = own_log_wait_reading(&metrics.render(), &when)?;
                ensure!(
                    reading == (0.0, 1.0) && status.borrow().own_log_caught_up,
                    "{when}: {reading:?} {:?}",
                    status.borrow()
                );
            }
            let completed = log.lines_with("own log caught up: every row");
            ensure!(
                completed == starts + 1,
                "{start}: {completed} recoveries completed in the captured log"
            );
            let alerts = log.lines_with(ROLLBACK_ALERT);
            ensure!(
                alerts == 0,
                "{start}: {alerts} rollback alerts on a start that reached the peer"
            );
            ensure!(verified().await?, "{start} recorded no verification");
        }
        ensure!(shares_of(&pair.a.pool, 1).await?.len() == 1);
        Ok(())
    })
    .await
}
