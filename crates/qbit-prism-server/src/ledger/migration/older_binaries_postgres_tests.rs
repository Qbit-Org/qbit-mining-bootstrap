//! The runtime rule the declarations of `older_binaries.rs` must never
//! change, against a real PostgreSQL: a database that records a migration
//! this binary does not know, as a later release's `migrate` leaves it, is
//! one this binary starts on and migrates, with a warning that names the
//! migration. The documented pre-migration under serving frontends, every
//! binary rollback and a dual-writer pair's migrate-first order rest on it.
//!
//! Every test schema of this binary lives in one database, and `migrate`
//! takes `MIGRATION_LOCK`, an advisory lock whose key is database-wide,
//! under the ledger sessions' 5 s `lock_timeout`. A fresh schema's migrate
//! holds it for the whole migration, so a migrate here can wait for other
//! tests' migrations longer than that and end with SQLSTATE 55P03, having
//! changed nothing (as `tests/api_database.rs` records, #532). That says
//! nothing about the migration this binary does not know, so the migrates
//! here are run again until the lock is theirs (`migrate_once_unblocked`).
use super::super::database_error;
use crate::coordinator::miner_tests::SharedLog;
use crate::ledger::{Ledger, ShareHashBackfill, REQUIRED_SCHEMA_VERSIONS};
use anyhow::{ensure, Context, Result};
use qbit_prism_test_gate as gate;
use sqlx::PgPool;
use std::time::Duration;
use tracing::instrument::WithSubscriber;

/// A migration number above every one this binary knows.
const LATER_MIGRATION: i32 = 999;

/// `require_schema_version`'s warning, and the migration it names.
const WARNING: &str =
    "database has schema migrations this server does not know; a later release applied them";
const NAMED: &str = "unknown_migrations=999";

/// How long a migrate here waits for other tests' migrations in all.
const UNBLOCKED_WITHIN: Duration = Duration::from_secs(120);

/// `migrate` at `url`, run again while it ends with the lock timeout's
/// SQLSTATE, 55P03 `lock_not_available`, told by its code and never by its
/// message. Its first lock is `MIGRATION_LOCK`, so an attempt that gave up
/// on it changed nothing; each attempt waits the sessions' own
/// `lock_timeout` in the queue. Any other failure is returned as it was.
async fn migrate_once_unblocked(url: &str) -> Result<Ledger> {
    let started = tokio::time::Instant::now();
    loop {
        let error = match Ledger::connect_migrate(url, ShareHashBackfill::Finish).await {
            Ok(ledger) => return Ok(ledger),
            Err(error) => error,
        };
        let lock_timeout = database_error(&error)
            .and_then(|cause| cause.code())
            .is_some_and(|code| code == "55P03");
        if !lock_timeout || started.elapsed() >= UNBLOCKED_WITHIN {
            return Err(error);
        }
    }
}

/// A native ledger in a schema of its own that a later release migrated.
struct LaterReleaseDatabase {
    admin: PgPool,
    schema: String,
    url: String,
}

impl LaterReleaseDatabase {
    /// Every migration of this binary applied by `migrate`, then
    /// `LATER_MIGRATION` recorded the way each migration records itself.
    async fn open() -> Result<Option<Self>> {
        let Some(raw) = gate::database_url(gate::site!())? else {
            return Ok(None);
        };
        let admin = PgPool::connect(&raw).await?;
        let schema = format!("prism_later_release_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await?;
        let mut url = url::Url::parse(&raw)?;
        url.query_pairs_mut()
            .append_pair("options", &format!("-csearch_path={schema}"));
        let db = Self {
            admin,
            schema,
            url: url.into(),
        };
        let prepared = async {
            let ledger = migrate_once_unblocked(&db.url).await?;
            ledger.pool.close().await;
            sqlx::query(&format!(
                "INSERT INTO {}.qbit_prism_schema_migrations(version) VALUES($1)",
                db.schema
            ))
            .bind(LATER_MIGRATION)
            .execute(&db.admin)
            .await?;
            Ok(())
        }
        .await;
        match prepared {
            Ok(()) => Ok(Some(db)),
            Err(error) => db.close_after(Err(error)).await.map(|()| None),
        }
    }

    /// The recorded migrations, in order.
    async fn recorded_versions(&self) -> Result<Vec<i32>> {
        Ok(sqlx::query_scalar(&format!(
            "SELECT version FROM {}.qbit_prism_schema_migrations ORDER BY version",
            self.schema
        ))
        .fetch_all(&self.admin)
        .await?)
    }

    /// Whether the record is still this binary's migrations and the later
    /// one: accepting the database removed and rewrote nothing.
    async fn require_record_kept(&self) -> Result<()> {
        let recorded = self.recorded_versions().await?;
        let mut expected = REQUIRED_SCHEMA_VERSIONS.to_vec();
        expected.push(LATER_MIGRATION);
        ensure!(
            recorded == expected,
            "the migration record changed: {recorded:?}"
        );
        Ok(())
    }

    /// Drop the schema after a test's `result`, keeping both errors.
    async fn close_after(self, result: Result<()>) -> Result<()> {
        let dropped = sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&self.admin)
            .await;
        self.admin.close().await;
        match (result, dropped) {
            (Ok(()), dropped) => dropped.map(drop).map_err(Into::into),
            (Err(error), Ok(_)) => Err(error),
            (Err(error), Err(dropped)) => {
                Err(error.context(format!("schema cleanup also failed: {dropped:#}")))
            }
        }
    }
}

/// What a connect logged must warn of the later migration by number.
fn require_later_migration_warning(logs: &str) -> Result<()> {
    ensure!(
        logs.contains(WARNING) && logs.contains(NAMED),
        "no warning named the migration this binary does not know: {logs}"
    );
    Ok(())
}

/// A frontend of this release starts on a database a later release
/// migrated: it is the previous release serving through a pre-migration,
/// and the binary a rollback starts. A `require_schema_version` that
/// refused the unknown migration would fail here.
#[tokio::test]
async fn a_start_accepts_a_migration_it_does_not_know() -> Result<()> {
    let Some(db) = LaterReleaseDatabase::open().await? else {
        return Ok(());
    };
    let result = async {
        let log = SharedLog::default();
        let started = Ledger::connect(&db.url, "previous-release".into(), 2, false)
            .with_subscriber(log.dispatch())
            .await;
        let logs = log.text();
        let ledger = started.with_context(|| {
            format!("a start refused a database with a migration it does not know: {logs}")
        })?;
        ledger.pool.close().await;
        require_later_migration_warning(&logs)?;
        db.require_record_kept().await
    }
    .await;
    db.close_after(result).await
}

/// `migrate` of this release on the same database: it has nothing to apply,
/// refuses nothing, and leaves the later migration recorded.
#[tokio::test]
async fn migrate_accepts_a_migration_it_does_not_know() -> Result<()> {
    let Some(db) = LaterReleaseDatabase::open().await? else {
        return Ok(());
    };
    let result = async {
        let log = SharedLog::default();
        let migrated = migrate_once_unblocked(&db.url)
            .with_subscriber(log.dispatch())
            .await;
        let logs = log.text();
        let ledger = migrated.with_context(|| {
            format!("migrate refused a database with a migration it does not know: {logs}")
        })?;
        ledger.pool.close().await;
        require_later_migration_warning(&logs)?;
        db.require_record_kept().await
    }
    .await;
    db.close_after(result).await
}
